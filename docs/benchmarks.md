# Benchmarks

[`bench/`](../bench/README.md) contains a reproducible benchmark harness for Redis-compatible
servers. One command runs every target with the same payload, connection count and core
pinning, and prints a table with throughput, latency percentiles and memory:

```sh
make baseline
```

Published results, with the raw CSV behind every number, are in
[`bench/baselines/`](../bench/baselines/).

Sixteen sets of results are published. All come from one laptop, not from real Linux hardware:

| Results | Section |
|---|---|
| Version 0.1.0: what atomic commands across shards cost, throughput without pipelining against Valkey on 1, 2 and 4 cores, memory per key, a snapshot under load, and latency with a hot key | [Version 0.1.0, 2027-01-02](#version-010-2027-01-02) |
| Throughput and latency against Valkey on 1, 2 and 4 server cores | [Local results, 2026-12-23](#local-results-2026-12-23) |
| Storage microbenchmarks at 10,000,000 keys, and the cost of a snapshot under load against Valkey's `BGSAVE` | [Storage microbenchmarks and snapshot cost, 2026-12-24](#storage-microbenchmarks-and-snapshot-cost-2026-12-24) |
| Skewed and hot keys, 1 to 4 KB values, multi-key commands, up to 10,000 connections, mass expiry, restart from a snapshot, the snapshot under load after its fix, and the cells missing from 2026-12-23 | [Other workloads, 2026-12-28](#other-workloads-2026-12-28) |
| Multi-key commands before and after one operation per shard, with `MSET` and hash tags | [Multi-key commands: one operation per shard, 2026-12-28](#multi-key-commands-one-operation-per-shard-2026-12-28) |
| Where the server's time goes on `get`, and the io_uring network path before and after deferred task running, on 1, 2 and 4 cores and with 1,002 connections | [The io_uring network path, 2026-12-29](#the-io_uring-network-path-2026-12-29) |
| Faster index lookups: the lookup path profiled, prefetch hints for batches, before and after at 10,000,000 keys and against Valkey on 2 and 4 cores | [Faster index lookups, 2026-12-28](#faster-index-lookups-2026-12-28) |
| Hot keys: reads of the most read keys answered from copies on every thread, against the same server without them | [Hot keys, 2026-12-29](#hot-keys-2026-12-29) |
| Three replicated nodes against one replicated node and against replication off, snapshots during the run, and the time until writes are accepted again after the leader is stopped | [Three replicated nodes, 2026-12-30](#three-replicated-nodes-2026-12-30) |
| The replicated write path: where a leader and a follower spend their time on a write, and one node and three nodes before and after a write is copied and parsed less often | [The replicated write path, 2026-12-30](#the-replicated-write-path-2026-12-30) |
| `main` after four performance changes against `main` before them and against Valkey: 1, 2 and 4 cores, pipeline 1 and 16, eight tests, memory, churn and a store after mass deletes | [The four performance changes together, 2026-12-30](#the-four-performance-changes-together-2026-12-30) |
| Two hours of overwrites and expiry against Valkey on 2 cores, one run per server: 5-minute medians, memory over time, drift and dips | [A two-hour run with overwrites and expiry, 2026-12-31](#a-two-hour-run-with-overwrites-and-expiry-2026-12-31) |
| A plain server before and after the output-buffer check of replicated nodes, with replication compiled in, and before and after the bound on spare batches | [A plain server before and after three changes, 2026-12-31](#a-plain-server-before-and-after-three-changes-2026-12-31) |
| A plain server before and after the hard output limit is looked at after every reply | [The hard output limit looked at after every reply, 2026-12-31](#the-hard-output-limit-looked-at-after-every-reply-2026-12-31) |
| Both of the two rows above at 4 cores again, with 5 runs per build, and the bound on spare batches with 32-byte values | [Two of these measurements repeated, 2026-12-31](#two-of-these-measurements-repeated-2026-12-31) |
| Why the bound on spare batches cost a plain server throughput with 4096-byte values, and the repair: the old limit, 4, 8 and 16 MiB, and surplus batches handed back | [The bound on spare batches: cause and repair, 2027-01-01](#the-bound-on-spare-batches-cause-and-repair-2027-01-01) |
| Memory per key and after deletes, against Valkey and Dragonfly | [Memory](#memory) |

**Date and commit.** A table holds for the commit it was measured on. Where a section below
compares builds, its "before" and "after" are these:

| Section | Measured | ShardcoreDB at |
|---|---|---|
| Version 0.1.0 | 2027-01-02 | `558477c`; before: `e782384` |
| Local results | 2026-12-23 | `6a1ebfd` |
| Storage microbenchmarks; the cost of a snapshot under load | 2026-12-24, one run on 2026-12-27 | `3b92edf` |
| Other workloads | 2026-12-28 | `1c7d3ee` for skew, values, multi-key commands and connections; `b3ee5f0` for the rest |
| Multi-key commands: one operation per shard | 2026-12-28 | before: `c56622c`; after: `427dc61` and `8ee5fb7`, commits of the change |
| Faster index lookups | 2026-12-28 and 2026-12-29 | before: `9a944f8` in the microbenchmarks, `c56622c` in the throughput table; after: `b84eb72`, a commit of the change |
| The io_uring network path | 2026-12-29 | before: `c56622c` or `c471d1c`, as each table says; after: commits of the change, listed in its [README](../bench/baselines/2026-12-29-docker-desktop-io/README.md#builds) |
| Hot keys | 2026-12-29 | pipeline 1: `de1f891` over `c471d1c`; pipeline 16: `7c06ab6` over `1ef6674` |
| Three replicated nodes | 2026-12-30 | `e626112` |
| The replicated write path | 2026-12-30 | before: `1cdaaa1`; after: the change merged in `157888b` (recorded by the sha256 of the binary) |
| The four performance changes together | 2026-12-30 | `77b89fe` over `83d3e5b` |
| A two-hour run with overwrites and expiry | 2026-12-31 | `77b89fe` |
| A plain server before and after three changes | 2026-12-31 | `1993490` over `e86c67d`; `ea5c8c3` over `9e2a975` |
| The hard output limit looked at after every reply | 2026-12-31 | `62d026b`, a commit of the change, over `84fa363` |
| Two of these measurements repeated | 2026-12-31 | `ea5c8c3` over `9e2a975`; `7bc82f0` over `84fa363` |
| The bound on spare batches: cause and repair | 2027-01-01 | before: `63641ef`; the others are that commit with the one change named |
| Memory | 2026-12-21 | `09ef185c`; the earlier engine in "Storage engine change": `970aa877` |

"Commits of the change" are those of a branch, before it was merged.

Earlier throughput runs (2026-12-20 to 2026-12-22, on 2 cores, with an older harness and an
older build of the server) are replaced by the results below. Their files stay in
[`bench/baselines/`](../bench/baselines/README.md).

## Version 0.1.0, 2027-01-02

**What this is:** the measurement of the release, taken with one command
([`bench/release.py`](../bench/README.md#the-measurement-of-a-release)) on `main` at
`558477c`: what 0.1.0 costs against the last commit before commands on several keys became
atomic across shards (`e782384`), ShardcoreDB against Valkey 9.2.2 without pipelining, the
memory per key next to Valkey and Dragonfly v2.2.1, a snapshot under load, and latency with
a hot key next to Valkey. **These are laptop VM figures**, from
the same laptop and VM as every other section; nothing here says anything about more than 4
cores or about real Linux hardware. A Valkey cluster was not part of the comparison. The raw
files, the conditions and the paging of the Mac are in
[`bench/baselines/2027-01-02-docker-desktop-release/`](../bench/baselines/2027-01-02-docker-desktop-release/README.md).

| | |
|---|---|
| Server | 1 core (vCPU `0`), 2 cores (`0-1`) and 4 cores (`0-3`); ShardcoreDB with one thread per core, default build; Valkey as one process with `io-threads` 1, 2 and 3; persistence off |
| Load generator | memtier 2.6.2 on the other vCPUs, 6 threads × 25 connections = 150, loopback |
| Keys | 1,000,000 of 16 bytes with values of 32 bytes and a TTL; `mget16` and `mset16` are `MGET` and `MSET` of 16 random keys, so nearly every command has keys on every shard |
| Runs | before and after: 4 per build, 20 s per test; against Valkey: 3 per server, 30 s per test; the order of the servers changes from run to run, and each run is a fresh server with its own load |
| Machine | 2027-01-02, 04:48 to 06:31 for the first three parts below, with no other container running and the preflight without warnings. The Mac was not idle (load average 3.5 to 12.5), and its swap was nearly full but hardly used during the cells |

Medians with the lowest and the highest run in brackets. **†** marks a side with a run in
which memtier used 70% or more of its vCPUs: a lower bound. A difference is reported only if
the runs do not overlap and it is larger than the spread of the runs; "overlap" does not
mean that two figures are equal.

### What atomic commands across shards cost

Operations per second. "Before" is `e782384`, where these commands were split by shard;
`atomic` is the default of 0.1.0, and `split` is 0.1.0 with `--multi-key split`:

| cores | pipeline | test | runs | before | `atomic` | `split` | `atomic` / before | `split` / before | `atomic` / `split` |
|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 2 | 1 | get | 4 | 348,766 [344,583..350,353] † | 336,299 [332,590..348,802] † | 344,325 [341,124..349,344] † | 0.96 overlap | 0.99 overlap | 0.98 overlap |
| 2 | 1 | set | 4 | 341,682 [332,168..344,671] † | 345,413 [334,299..345,948] † | 345,084 [342,220..345,629] † | 1.01 overlap | 1.01 overlap | 1.00 overlap |
| 2 | 1 | mixed | 4 | 348,081 [340,932..352,062] † | 345,072 [336,056..347,711] † | 349,722 [330,990..350,581] † | 0.99 overlap | 1.00 overlap | 0.99 overlap |
| 2 | 1 | mget16 | 4 | 147,796 [141,790..149,218] | 124,130 [120,964..125,556] | 152,921 [143,017..154,856] | **0.84 slower** | 1.03 overlap | **0.81 slower** |
| 2 | 1 | mset16 | 4 | 135,667 [132,118..136,038] | 97,520 [96,228..100,649] | 122,040 [120,078..123,795] | **0.72 slower** | **0.90 slower** | **0.80 slower** |
| 4 | 1 | get | 4 | 350,688 [339,792..356,528] † | 341,891 [335,800..348,940] † | 350,912 [340,964..366,510] † | 0.97 overlap | 1.00 overlap | 0.97 overlap |
| 4 | 1 | set | 4 | 344,388 [339,464..354,349] † | 345,064 [338,681..350,571] † | 346,978 [345,573..350,889] † | 1.00 overlap | 1.01 overlap | 0.99 overlap |
| 4 | 1 | mixed | 4 | 344,245 [333,250..348,178] † | 345,810 [343,467..350,699] † | 353,837 [340,484..360,521] † | 1.00 overlap | 1.03 overlap | 0.98 overlap |
| 4 | 1 | mget16 | 4 | 175,228 [173,137..181,111] † | 168,032 [163,268..171,436] † | 195,067 [178,225..198,893] † | 0.96 overlap | 1.11 overlap | **0.86 slower** |
| 4 | 1 | mset16 | 4 | 179,183 [178,126..182,157] † | 157,619 [154,330..158,663] † | 179,891 [175,468..183,970] † | **0.88 slower** | 1.00 overlap | **0.88 slower** |
| 2 | 16 | get | 4 | 2,590,325 [2,545,489..2,629,638] | 2,540,859 [2,481,563..2,591,559] | 2,575,264 [2,547,632..2,586,773] | 0.98 overlap | 0.99 overlap | 0.99 overlap |
| 2 | 16 | set | 4 | 2,362,449 [2,348,411..2,419,237] | 2,357,668 [2,300,159..2,376,426] | 2,293,019 [2,268,958..2,304,797] | 1.00 overlap | 0.97 overlap | 1.03 overlap |

- **The default is slower in `MSET` and `MGET` of 16 keys on several shards.** `MSET` reaches
  0.72 of the throughput before at 2 cores and 0.88 at 4, `MGET` 0.84 at 2 cores. At 4 cores
  `MGET` is at 0.96, less than the spread of the runs.
- **Against `split` of the same build `atomic` is slower in all four cells**: `MSET` 0.80 at 2
  cores and 0.88 at 4, `MGET` 0.81 and 0.86. The p99 of `MSET` at 2 cores is 2.62 ms
  [2.40..2.72] with `atomic`, 2.29 [2.24..2.38] with `split` and 2.00 [1.98..2.11] before. What
  the difference pays for is under
  [Atomic across shards](architecture.md#atomic-across-shards).
- **`MSET` at 2 cores is slower with `split` too, at 0.90 of the throughput before. This is not
  explained**: `split` carries these commands out as before. At 4 cores it is at 1.00.
- Commands on one key show no difference beyond the spread. At pipeline 1 every one of these
  cells is client-bound, so a smaller cost of the server could be hidden. At pipeline 16, where
  none is, `get` and `set` are at 0.97 to 1.00. The `mget16` and `mset16` cells at 4 cores are
  client-bound as well, those at 2 cores are not.
- **Not measured**: commands on several keys at pipeline 16 or on 1 core, where there is one
  shard; `DEL`, `EXISTS`, `MSETNX` and transactions; many clients on the same few keys; the
  time a shard needs for the largest share of a transaction; hashes, lists, sets and sorted
  sets.
- **The comparison of `MGET` and `MSET` with Valkey was not repeated.** The tables of
  [2026-12-28](#multi-key-commands-one-operation-per-shard-2026-12-28) and
  [2026-12-30](#the-four-performance-changes-together-2026-12-30) are of builds without atomic
  commands across shards.

### Against Valkey, pipeline 1

| cores | test | `shardcoredb` | `valkey` | `shardcoredb` / `valkey` | ranked | p99 ms `shardcoredb` | p99 ms `valkey` |
|---:|---|---:|---:|---:|---|---:|---:|
| 1 | get | 197,741 [181,948..199,482] | 130,564 [130,551..134,550] | 1.51 | `shardcoredb` | 1.45 [1.38..1.58] | 2.22 [2.14..2.22] |
| 1 | set | 194,147 [187,792..196,324] | 123,132 [119,749..123,435] | 1.58 | `shardcoredb` | 1.48 [1.38..1.50] | 2.35 [2.33..2.43] |
| 1 | mixed | 194,482 [189,892..195,302] | 136,221 [130,984..136,454] | 1.43 | `shardcoredb` | 1.45 [1.45..1.47] | 2.13 [2.10..2.21] |
| 2 | get | 344,474 [343,556..347,811] † | 154,134 [153,580..154,823] | 2.23 | `shardcoredb` (one †) | 0.97 [0.91..0.97] | 1.33 [1.26..1.33] |
| 2 | set | 346,872 [342,547..347,000] † | 148,402 [148,102..149,664] | 2.34 | `shardcoredb` (one †) | 0.97 [0.95..0.97] | 1.34 [1.33..1.42] |
| 2 | mixed | 346,540 [341,999..352,773] † | 155,178 [152,635..157,419] | 2.23 | `shardcoredb` (one †) | 0.92 [0.91..0.94] | 1.27 [1.27..1.53] |
| 4 | get | 349,217 [348,920..351,765] † | 271,737 [269,353..275,357] † | 1.29 | `shardcoredb` (both †) | 1.72 [1.66..1.77] | 1.06 [1.06..1.19] |
| 4 | set | 346,572 [342,222..356,464] † | 268,424 [257,708..269,371] † | 1.29 | `shardcoredb` (both †) | 1.77 [1.74..1.87] | 1.33 [1.14..1.81] |
| 4 | mixed | 352,110 [348,405..358,232] † | 271,390 [265,602..277,170] † | 1.30 | `shardcoredb` (both †) | 1.66 [1.62..1.67] | 1.08 [0.95..1.25] |

- **On 4 cores Valkey has the lower p99**: 1.06 and 1.08 ms against 1.72 and 1.66 ms in `get`
  and `mixed`, each server at its own peak, without overlap. In `set` it is 1.33 against 1.77
  ms, and the runs overlap. In `get` and `mixed` the distance is larger than on
  [2026-12-30](#latency); whether that is the server or the day was not looked into. At 1 and 2
  cores ShardcoreDB has the lower p99.
- **ShardcoreDB is ahead in throughput in every cell**: 1.43 to 1.58 times on 1 core, where
  neither server is limited by memtier; 2.23 to 2.34 times on 2 cores, where ShardcoreDB is, so
  the ratio may be larger; 1.29 to 1.30 times on 4 cores, where both are, so that these are
  ratios of two lower bounds.
- The ratios are close to those of 2026-12-30: 1.47 to 1.60, 2.26 to 2.30 and 1.32 to 1.33.
- Pipeline 16 was not measured against Valkey again.

### Memory per key

1,000,000 keys, 2 cores, loaded over 100 connections at pipeline 1; RSS after the load minus
RSS when empty, medians of 3 runs, which differ by 0.6% at most:

| value size | `shardcoredb` B/key | `valkey` B/key | `dragonfly` B/key | `shardcoredb` efficiency | `valkey` efficiency | `dragonfly` efficiency |
|---|---:|---:|---:|---:|---:|---:|
| 8 B | 62.5 | 92.1 | 100.0 | 38.4% | 26.1% | 24.0% |
| 32 B | 86.9 | 124.0 | 132.0 | 55.2% | 38.7% | 36.4% |
| 128 B | 182.8 | 253.0 | 228.4 | 78.8% | 56.9% | 63.0% |
| 1024 B | 1,081.0 | 1,375.9 | 1,125.9 | 96.2% | 75.6% | 92.4% |
| mixed, 20–430 B | 167.6 | 210.5 | 217.2 | 76.7% | 61.0% | 59.2% |

- With values of 1024 bytes Dragonfly needs only 4% more than ShardcoreDB.
- Every figure is within 0.6% of the earlier ones ([Memory](#memory)).
- In the throughput runs the memory per key of ShardcoreDB grew with the threads, as before:
  82 bytes on 1 core, 87 on 2 and 96 on 4, against 124 to 125 for Valkey.

### A machine that was slower from about 06:32 on

The two parts below ran after the others, from 06:32 to 08:13, and six of their cells ran on a
machine that was slower. Every server is warmed up before its tests. Until then ShardcoreDB
reached 345,000 to 371,000 requests/s in the warm-up on 2 cores without pipelining, and 316,000
once; in these cells it reached 205,000 to 280,000:

| cell | warm-up of ShardcoreDB, requests/s |
|---|---:|
| `hotkey-50/2c-run3` | 279,845 |
| `snapshot/mixed-run1` | 224,311 |
| `snapshot/set-run1` | 230,081 |
| `snapshot/mixed-run2` | 222,819 |
| `hotkey-80/2c-run2` | 230,027 |
| `hotkey-80/2c-run3` | 204,651 |

Valkey was slower in the warm-up of every hot-key cell than in the part against Valkey, by 7 to
18% on 2 cores and by 9 to 25% on 4. **The cause is not known**: the load average, the paging, sleep and the
thermal log of macOS do not show it. No cell was left out of the tables for it. The warm-up of
every cell is in the [README of the results](../bench/baselines/2027-01-02-docker-desktop-release/README.md).

### A snapshot under load

The [snapshot test](#the-cost-of-a-snapshot-under-load-after-the-fix) again, for ShardcoreDB
only: 10,000,000 keys, 2 cores, 150 connections, pipeline 1, one `BGSAVE` 35 s in, 3 runs with
each load. The shares compare the seconds of the snapshot with the 30 s before it:

| | `mixed` | `set` | `mixed`, 2026-12-28 |
|---|---:|---:|---:|
| ops/s in the 30 s before | 201,901 [195,513..321,934] | 314,617 [207,727..325,637] | 314,326 [311,647..315,748] |
| ops change over the snapshot | **−10.2%** [−14.9..−7.6] | **−11.9%** [−15.5..−9.6] | −8.8% [−9.8..−8.1] |
| worst second | −30.0% [−61.2..−26.2] | −47.3% [−64.8..−29.7] | −24.6% [−26.6..−24.5] |
| requests lost in total | 533,781 [388,151..1,295,297] | 752,897 [643,978..1,258,700] | 774,996 [684,776..852,717] |
| p99 ms, 30 s before | 1.73 [1.10..1.78] | 1.07 [1.07..1.73] | 0.90 [0.83..0.97] |
| highest per-second p99 during, ms | 8.06 [5.54..12.73] | 4.22 [3.36..38.66] | 2.65 [1.81..2.72] |
| p99 ms, 30 s after | 1.61 [1.03..1.70] | 1.03 [0.99..1.77] | 0.94 [0.84..0.97] |
| snapshot, s | 25.9 [25.6..26.5] | 24.7 [24.7..25.7] | 27.4 [26.5..27.5] |
| size, MB | 650 | 650 | 650 |
| RSS change | +0.4% | +0.3% | +0.2% |

- **Throughput drop under 10% while the snapshot runs: missed**, with 10.2% in `mixed` and 11.9%
  in `set`. On 2026-12-28 the drop was 8.8%.
- **The slow machine does not explain it.** The three runs that were not slow lost 14.9%
  (`mixed`), 15.5% and 9.6% (`set`); the three slow ones lost 10.2% and 7.6% (`mixed`) and 11.9%
  (`set`).
- The worst second and the highest p99 are worse than on 2026-12-28 as well, in `mixed` without
  overlap in the p99. Why was not looked into, and the builds were not run side by side.
- **RSS increase under 5%: met**, with 0.4% at most. No write was held back and no thread waited
  for the disk.
- Valkey was not measured again.

### Latency with a hot key

The [hot-key test](../bench/README.md#latency-with-a-hot-key) sends requests at a fixed rate, 50%
and 80% of the lowest peak of the two servers in the part before, and a share of them goes to one
key that is only read or only written. 3 runs per server, 15 s per step. p99 in ms, median with
the lowest and the highest run; bold where the runs of the two servers do not overlap:

| cores | requests/s | hot key | share | hot key: `shardcoredb` | hot key: `valkey` | other keys: `shardcoredb` | other keys: `valkey` |
|---:|---:|---|---:|---:|---:|---:|---:|
| 2 | 74,000 | none | 0% | – | – | 0.69 [0.66..3.76] | 9.94 [2.34..220] |
| 2 | 74,000 | read | 25% | 0.55 [0.27..52] | 1.12 [1.01..184] | 0.94 [0.34..69] | 1.12 [1.02..177] |
| 2 | 74,000 | read | 50% | 0.58 [0.28..4.01] | 2.35 [1.74..4.23] | 0.70 [0.28..3.97] | 2.42 [1.75..4.67] |
| 2 | 74,000 | read | 75% | 0.28 [0.25..27] | 94 [4.35..177] | 0.32 [0.30..36] | 105 [3.92..175] |
| 2 | 74,000 | read | 90% | 2.53 [0.65..4.41] | 0.92 [0.51..4.62] | 2.58 [0.63..4.43] | 0.88 [0.52..4.84] |
| 2 | 74,000 | written | 25% | 0.58 [0.31..44] | 1.70 [0.77..2.22] | 0.59 [0.32..46] | 1.66 [0.78..2.31] |
| 2 | 74,000 | written | 50% | **0.39 [0.38..0.54]** | 1.52 [1.43..4.52] | **0.40 [0.40..0.55]** | 1.49 [1.45..4.63] |
| 2 | 74,000 | written | 75% | 5.32 [1.81..6.17] | 1.77 [1.20..81] | 5.90 [1.86..7.22] | 1.88 [1.21..83] |
| 2 | 74,000 | written | 90% | 1.20 [0.51..61] | 3.71 [0.59..116] | 0.99 [0.56..59] | 3.79 [0.61..116] |
| 4 | 134,000 | none | 0% | – | – | 3.22 [1.04..158] | 7.92 [0.74..216] |
| 4 | 134,000 | read | 25% | 2.40 [2.16..6.13] | 1.86 [0.49..2.16] | 3.28 [2.93..8.34] | **2.05 [0.49..2.25]** |
| 4 | 134,000 | read | 50% | 7.04 [3.24..9.21] | 2.68 [2.59..4.81] | 7.80 [3.22..9.25] | 2.68 [2.64..4.82] |
| 4 | 134,000 | read | 75% | 1.24 [0.56..135] | 5.16 [2.94..262] | 2.08 [0.84..174] | 5.41 [2.94..258] |
| 4 | 134,000 | read | 90% | 4.49 [1.70..218] | 1.82 [1.47..220] | 4.79 [1.48..227] | 1.71 [1.42..222] |
| 4 | 134,000 | written | 25% | 3.14 [1.38..247] | 2.04 [1.05..247] | 4.01 [1.81..271] | 1.84 [1.12..249] |
| 4 | 134,000 | written | 50% | 4.53 [3.09..343] | 3.84 [3.76..158] | 5.50 [3.56..379] | 3.87 [3.78..165] |
| 4 | 134,000 | written | 75% | 4.32 [2.28..6.29] | 3.10 [0.55..9.60] | 4.16 [2.42..5.96] | 3.25 [0.55..9.41] |
| 4 | 134,000 | written | 90% | 3.77 [2.09..11] | 1.01 [0.75..2.45] | 3.10 [2.15..7.22] | 0.99 [0.75..2.42] |
| 2 | 118,500 | none | 0% | – | – | 1.13 [0.59..222] | 8.75 [1.26..235] |
| 2 | 118,500 | read | 25% | 55 [23..136] | 4.70 [2.42..219] | 34 [27..162] | 4.96 [2.47..226] |
| 2 | 118,500 | read | 50% | 2.68 [0.79..328] | 3.78 [3.62..308] | 3.01 [0.89..315] | 3.79 [3.76..313] |
| 2 | 118,500 | read | 75% | 1.34 [0.48..80] | 4.38 [1.58..226] | 1.43 [0.49..92] | 4.38 [1.58..227] |
| 2 | 118,500 | read | 90% | 0.54 [0.31..1.55] | 1.91 [1.40..2.73] | 0.56 [0.32..1.57] | 1.93 [1.41..2.71] |
| 2 | 118,500 | written | 25% | 3.59 [0.48..16] | 3.37 [2.36..33] | 3.66 [0.50..18] | 3.42 [2.31..32] |
| 2 | 118,500 | written | 50% | 1.05 [0.67..11] | 1.64 [1.38..2.86] | 1.08 [0.68..11] | 1.65 [1.38..2.91] |
| 2 | 118,500 | written | 75% | 5.42 [2.25..229] | 2.72 [1.81..273] | 5.21 [2.43..212] | 2.71 [1.80..283] |
| 2 | 118,500 | written | 90% | 21 [1.92..99] | 2.41 [1.74..157] | 27 [1.93..99] | 2.41 [1.74..158] |
| 4 | 214,500 | none | 0% | – | – | 10 [1.27..284] | 6.70 [2.20..226] |
| 4 | 214,500 | read | 25% | 6.45 [3.03..8.87] | 3.17 [2.08..4.30] | 7.73 [4.42..13] | 3.21 [2.11..4.42] |
| 4 | 214,500 | read | 50% | 29 [8.92..220] | 8.90 [2.46..283] | 32 [9.61..255] | 8.79 [2.53..282] |
| 4 | 214,500 | read | 75% | 4.86 [3.47..262] | 15 [7.32..260] | 7.24 [3.94..267] | 15 [7.61..262] |
| 4 | 214,500 | read | 90% | 6.45 [5.12..6.52] | 11 [1.54..300] | 6.66 [5.75..7.25] | 11 [1.55..300] |
| 4 | 214,500 | written | 25% | 15 [9.08..231] | 6.85 [4.47..236] | 16 [9.22..245] | 6.49 [4.37..232] |
| 4 | 214,500 | written | 50% | 10 [6.78..11] | 3.67 [1.38..8.86] | 9.99 [7.16..11] | 3.67 [1.37..8.99] |
| 4 | 214,500 | written | 75% | 4.63 [3.58..17] | 9.62 [2.15..51] | 5.31 [3.46..16] | 9.75 [2.17..53] |
| 4 | 214,500 | written | 90% | 5.17 [3.12..253] | 4.08 [1.85..267] | 3.70 [3.31..269] | 3.97 [1.91..265] |

- **These runs do not separate the two servers in the tail.** At 80% of the peak p99 and p99.9
  overlap in every step, on 2 and on 4 cores. Single runs of one step go from under 1 ms to more
  than 200 ms for either server, without a hot key as well, and a part of that is the load generator, which
  sent requests late.
- At 50% the p99 of two steps is apart. **On 4 cores with 25% of the requests reading the hot key
  Valkey is lower** for the other keys: 2.05 ms [0.49..2.25] against 3.28 [2.93..8.34]. On 2 cores
  with 50% writes to the hot key ShardcoreDB is lower, for the hot key and for the others. With
  three runs each, about 3 of 34 comparisons come out apart by chance, and 3 did.
- Nothing follows from these runs about what copies of hot keys cost or gain in latency.
- Every step reached its rate, without an error or a missing reply.

The median and p99.9, the groups of keys by shard and connection, and the CPU of the servers are in
[`summary.md`](../bench/baselines/2027-01-02-docker-desktop-release/summary.md).

### Replication: three nodes, one replicated node and the plain server

**What this is:** the same commit (`558477c`) built with the cargo feature `replication`,
measured with [`bench/verify.sh`](../bench/README.md#the-replicated-measurements-of-a-commit) on the
same day, 08:27 to 09:25 and 11:10 to 11:27, and then kept under faults for an hour. **The
limits come first:** one laptop, Docker Desktop, a virtual disk, and all three nodes and the
load generator on one host with loopback between them. A sync on this disk is what the
hypervisor makes of it, and no network is between the nodes. Nothing here says what a
cluster does on three machines with real disks. The files are in
[`bench/baselines/2027-01-02-docker-desktop-release-0.1.0/`](../bench/baselines/2027-01-02-docker-desktop-release-0.1.0/README.md).

| | |
|---|---|
| A: plain server | the default build, started without `--peers`. **It has no log: a write is answered from memory and nothing is synced** |
| B0: one replicated node | the build with `replication`, one node with `--peers`, `--wal-sync always`: a write is answered after its log entry is synced |
| C: three nodes | the same build, three nodes, one container each, `--wal-sync always`; the load goes to the node that leads |
| Data directory | in the writable layer of each container, on the virtual disk of the Docker VM. The tmpfs variant of the script was left out |
| Cores | with 1 thread per node: nodes on vCPUs `0`, `1`, `2`, load generator on `4-7`. With 2 threads: nodes on `0-1`, `2-3`, `4-5`, load generator on `6-7`. A and B0 run on the cores of node 1 |
| Load | memtier 2.6.2, 100 connections, 1,000,000 keys of 16 bytes with values of 32 bytes, 10 s per test after 3 s of warm-up, `--raft-snapshot-bytes` so large that no snapshot falls into a run |
| Runs | 3 per cell, each a fresh server with its own load. A, B0 and C of a cell run one after the other (a trio), in an order that changes, and the three trios of a cell lie 16 minutes apart |
| Reference | before every trio and at the end: `get` at pipeline 16 against a plain server on one core for 5 s. 13 values, 1.89 to 2.05 million/s, median 1.97 million; none more than 10% below the median, so no trio was left out |
| Machine | no other container running (three paused ones), load average of the Mac 3.5 to 8.8 |

Medians of the three runs with the lowest and the highest in brackets. A ratio is taken
inside a trio, between runs a minute or two apart, and given as the median of the three
trios with the lowest and the highest. **client-bound** marks a cell in which memtier used
70% or more of its vCPUs in a run: such a figure is a lower bound, and no ratio is given
with it.

**What replication costs is C against B0**: both keep a log and sync it before they answer.
A against B0 is another question, the price of the log and the sync, and has a table of its
own below.

**1 thread per node, pipeline 1; nodes on cores of their own, load generator on cores 4-7**

| test | configuration | ops/s, median (min–max) | p50 ms | p99 ms | p99.9 ms | against A, per trio | against B0, per trio | leader CPU (cores) | followers CPU (cores) | load generator CPU | trios used | marked |
|---|---|---|---|---|---|---|---|---|---|---|---:|---:|
| get | A: plain server | 161k (150k–161k) | 0.58 (0.57–0.61) | 1.38 (1.26–1.46) | 4.83 (2.27–13) |  |  | 0.96 (0.95–0.97) |  | 40% (39–40) | 3 | 0 |
| get | B0: one replicated node | 158k (154k–160k) | 0.61 (0.58–0.62) | 1.34 (1.30–1.37) | 2.59 (2.40–3.20) | 0.99 (0.95–1.05) |  | 0.97 (0.97–0.97) |  | 39% (39–39) | 3 | 0 |
| get | C: three nodes | 123k (123k–127k) | 0.77 (0.75–0.78) | 1.70 (1.63–1.71) | 4.48 (3.47–6.50) | 0.79 (0.76–0.82) | 0.77 (0.77–0.83) | 0.88 (0.88–0.88) | 0.08 (0.08–0.09) | 32% (32–33) | 3 | 0 |
| set | A: plain server | 155k (154k–162k) | 0.61 (0.60–0.63) | 1.32 (1.27–1.35) | 2.61 (2.10–3.87) |  |  | 0.97 (0.97–0.97) |  | 40% (39–40) | 3 | 0 |
| set | B0: one replicated node | 45k (44k–48k) | 1.98 (1.98–2.06) | 5.28 (4.25–5.76) | 36 (8.38–51) | 0.29 (0.27–0.31) |  | 0.49 (0.47–0.49) |  | 13% (13–13) | 3 | 0 |
| set | C: three nodes | 29k (29k–29k) | 3.23 (3.21–3.26) | 8.51 (8.51–8.64) | 25 (23–27) | 0.18 (0.18–0.19) | 0.65 (0.59–0.67) | 0.56 (0.54–0.56) | 0.15 (0.14–0.16) | 11% (11–11) | 3 | 0 |
| mixed | A: plain server | 156k (155k–157k) | 0.61 (0.58–0.61) | 1.34 (1.31–1.50) | 3.20 (2.25–5.89) |  |  | 0.97 (0.96–0.97) |  | 40% (39–40) | 3 | 0 |
| mixed | B0: one replicated node | 73k (70k–74k) | 1.31 (1.29–1.38) | 2.88 (2.81–2.93) | 7.42 (6.72–12) | 0.47 (0.45–0.47) |  | 0.78 (0.77–0.80) |  | 22% (21–22) | 3 | 0 |
| mixed | C: three nodes | 52k (52k–52k) | 1.85 (1.82–1.85) | 3.84 (3.77–3.85) | 9.92 (9.21–26) | 0.34 (0.33–0.34) | 0.72 (0.71–0.75) | 0.82 (0.80–0.82) | 0.14 (0.13–0.15) | 17% (17–18) | 3 | 0 |

**1 thread per node, pipeline 16; nodes on cores of their own, load generator on cores 4-7**

| test | configuration | ops/s, median (min–max) | p50 ms | p99 ms | p99.9 ms | against A, per trio | against B0, per trio | leader CPU (cores) | followers CPU (cores) | load generator CPU | trios used | marked |
|---|---|---|---|---|---|---|---|---|---|---|---:|---:|
| get | A: plain server | 1776k (1722k–1798k) | 0.77 (0.76–0.80) | 1.83 (1.81–1.97) | 3.02 (2.62–3.63) |  |  | 0.97 (0.97–0.97) |  | 46% (45–46) | 3 | 0 |
| get | B0: one replicated node | 1526k (1523k–1530k) | 0.88 (0.87–0.90) | 2.21 (2.11–2.35) | 4.77 (3.90–5.86) | 0.86 (0.85–0.88) |  | 0.97 (0.97–0.97) |  | 40% (40–40) | 3 | 0 |
| get | C: three nodes | 1239k (1190k–1250k) | 1.22 (1.22–1.23) | 2.43 (2.25–2.54) | 7.52 (4.29–27) | 0.70 (0.67–0.72) | 0.81 (0.78–0.82) | 0.92 (0.92–0.93) | 0.08 (0.08–0.08) | 35% (35–36) | 3 | 0 |
| set | A: plain server | 1620k (1602k–1635k) | 0.82 (0.81–0.82) | 1.92 (1.90–1.94) | 2.94 (2.54–3.82) |  |  | 0.97 (0.97–0.98) |  | 47% (46–47) | 3 | 0 |
| set | B0: one replicated node | 491k (487k–556k) | 2.90 (2.64–2.96) | 8.45 (7.20–8.51) | 22 (14–37) | 0.30 (0.30–0.34) |  | 0.64 (0.64–0.65) |  | 17% (16–18) | 3 | 0 |
| set | C: three nodes | 315k (272k–325k) | 4.35 (4.22–4.70) | 14 (14–20) | 50 (30–102) | 0.20 (0.17–0.20) | 0.59 (0.55–0.65) | 0.59 (0.57–0.64) | 0.38 (0.34–0.42) | 13% (12–13) | 3 | 0 |
| mixed | A: plain server | 1769k (1732k–1773k) | 0.77 (0.73–0.81) | 1.84 (1.73–1.85) | 3.02 (2.48–3.13) |  |  | 0.97 (0.97–0.97) |  | 48% (48–48) | 3 | 0 |
| mixed | B0: one replicated node | 528k (513k–529k) | 2.90 (2.85–2.90) | 6.53 (5.79–8.19) | 18 (12–31) | 0.30 (0.30–0.30) |  | 0.61 (0.61–0.64) |  | 20% (20–20) | 3 | 0 |
| mixed | C: three nodes | 370k (346k–384k) | 4.08 (3.87–4.13) | 10 (9.60–15) | 22 (16–38) | 0.21 (0.20–0.22) | 0.70 (0.65–0.75) | 0.60 (0.52–0.60) | 0.20 (0.17–0.23) | 17% (17–18) | 3 | 0 |

With one thread per node, three nodes answer 0.77 to 0.81 of the reads of one replicated
node, 0.59 to 0.65 of its writes and about 0.7 of the mixed load. Reads of one replicated
node are at 0.99 of the plain server without pipelining and at **0.86 (0.85 to 0.88) at
pipeline 16**.

**2 threads per node, pipeline 1; nodes on cores of their own, load generator on cores 6-7**

| test | configuration | ops/s, median (min–max) | p50 ms | p99 ms | p99.9 ms | against A, per trio | against B0, per trio | leader CPU (cores) | followers CPU (cores) | load generator CPU | trios used | marked |
|---|---|---|---|---|---|---|---|---|---|---|---:|---:|
| get | A: plain server | 233k (212k–233k) **client-bound** | 0.21 (0.21–0.21) | 0.41 (0.40–0.53) | 0.82 (0.77–4.38) |  |  | 1.46 (1.45–1.48) |  | 99% (95–99) | 3 | 0 |
| get | B0: one replicated node | 233k (228k–234k) **client-bound** | 0.21 (0.21–0.21) | 0.43 (0.41–0.46) | 1.04 (0.94–1.05) | client-bound |  | 1.54 (1.53–1.56) |  | 99% (99–99) | 3 | 0 |
| get | C: three nodes | 121k (120k–170k) **client-bound** | 0.41 (0.26–0.42) | 0.81 (0.78–0.87) | 2.16 (2.01–2.99) | client-bound | client-bound | 1.70 (1.66–1.72) | 0.47 (0.39–0.59) | 67% (64–85) | 3 | 0 |
| set | A: plain server | 228k (225k–229k) **client-bound** | 0.21 (0.21–0.21) | 0.45 (0.42–0.46) | 0.98 (0.87–1.05) |  |  | 1.47 (1.46–1.47) |  | 99% (99–99) | 3 | 0 |
| set | B0: one replicated node | 43k (43k–46k) | 1.05 (1.04–1.09) | 3.31 (2.90–3.46) | 8.57 (7.58–33) | client-bound |  | 0.85 (0.84–0.87) |  | 29% (29–30) | 3 | 0 |
| set | C: three nodes | 20k (18k–22k) | 2.38 (2.02–2.40) | 7.42 (7.01–11) | 27 (14–66) | client-bound | 0.47 (0.39–0.53) | 1.00 (0.82–1.01) | 0.41 (0.37–0.53) | 18% (16–23) | 3 | 0 |
| mixed | A: plain server | 234k (232k–234k) **client-bound** | 0.21 (0.21–0.21) | 0.40 (0.40–0.41) | 0.72 (0.62–0.73) |  |  | 1.47 (1.46–1.49) |  | 99% (99–99) | 3 | 0 |
| mixed | B0: one replicated node | 110k (109k–114k) | 0.39 (0.38–0.40) | 1.44 (1.35–1.51) | 3.13 (3.10–4.61) | client-bound |  | 1.33 (1.31–1.35) |  | 61% (60–63) | 3 | 0 |
| mixed | C: three nodes | 45k (44k–59k) | 0.97 (0.80–1.01) | 3.33 (2.24–3.63) | 11 (3.76–15) | client-bound | 0.40 (0.39–0.53) | 1.31 (1.18–1.34) | 0.42 (0.42–0.59) | 32% (31–42) | 3 | 0 |

**2 threads per node, pipeline 16; nodes on cores of their own, load generator on cores 6-7**

| test | configuration | ops/s, median (min–max) | p50 ms | p99 ms | p99.9 ms | against A, per trio | against B0, per trio | leader CPU (cores) | followers CPU (cores) | load generator CPU | trios used | marked |
|---|---|---|---|---|---|---|---|---|---|---|---:|---:|
| get | A: plain server | 2005k (1981k–2069k) **client-bound** | 0.39 (0.38–0.39) | 0.67 (0.65–0.76) | 2.06 (1.98–2.33) |  |  | 1.34 (1.34–1.39) |  | 96% (94–96) | 3 | 0 |
| get | B0: one replicated node | 1667k (1636k–1698k) **client-bound** | 0.47 (0.46–0.47) | 0.83 (0.77–1.20) | 1.94 (1.27–3.26) | client-bound |  | 1.58 (1.58–1.60) |  | 99% (98–99) | 3 | 0 |
| get | C: three nodes | 1085k (960k–1241k) **client-bound** | 0.71 (0.57–0.72) | 2.13 (1.33–3.15) | 6.11 (3.98–13) | client-bound | client-bound | 1.73 (1.68–1.76) | 0.42 (0.33–0.61) | 81% (79–90) | 3 | 0 |
| set | A: plain server | 1771k (1763k–1825k) **client-bound** | 0.44 (0.43–0.44) | 0.80 (0.76–0.87) | 1.82 (1.81–2.85) |  |  | 1.36 (1.31–1.37) |  | 95% (95–96) | 3 | 0 |
| set | B0: one replicated node | 270k (267k–292k) | 2.61 (2.51–2.61) | 9.47 (8.19–12) | 33 (20–57) | client-bound |  | 0.91 (0.90–0.98) |  | 36% (34–38) | 3 | 0 |
| set | C: three nodes | 158k (155k–160k) | 4.58 (4.58–4.61) | 14 (14–15) | 28 (28–42) | client-bound | 0.58 (0.54–0.59) | 0.93 (0.73–0.93) | 0.46 (0.41–0.52) | 22% (22–24) | 3 | 0 |
| mixed | A: plain server | 1917k (1821k–1976k) **client-bound** | 0.41 (0.40–0.41) | 0.70 (0.69–0.88) | 2.13 (1.96–7.74) |  |  | 1.31 (1.31–1.36) |  | 96% (92–97) | 3 | 0 |
| mixed | B0: one replicated node | 472k (420k–473k) | 1.60 (1.56–1.70) | 4.80 (4.25–6.97) | 19 (9.86–23) | client-bound |  | 0.98 (0.96–1.08) |  | 42% (38–46) | 3 | 0 |
| mixed | C: three nodes | 251k (241k–273k) | 2.94 (2.80–2.94) | 8.57 (7.07–12) | 25 (14–32) | client-bound | 0.57 (0.53–0.58) | 1.11 (1.00–1.20) | 0.46 (0.39–0.50) | 31% (28–32) | 3 | 0 |

With two threads per node the load generator is left with two vCPUs, and it was the limit
in every cell of the plain server and in every `get` cell: those say nothing about the
servers. Of the others, three nodes answer 0.40 to 0.58 of what one replicated node does.
**Two threads did not make writes faster here**: one replicated node answered 43k `set`/s
with two threads and 45k with one at pipeline 1, 270k against 491k at pipeline 16, and three
nodes 20k against 29k and 158k against 315k. The cause was not looked for. A guess: every
shard syncs its own log, so two shards ask the one virtual disk for twice the syncs.

**The log and the sync.** One replicated node with `--wal-sync never` writes its log and
waits for no sync. Three trios of A, B0 with `never` and B0 with `always`, 1 thread, `set`
and `mixed`, taken at 11:10 to 11:27, when the reference was 2.27 to 2.41 million/s: the
machine was 16 to 23% faster than during the tables above, so the figures of the two parts
are not divided by each other.

| pipeline | test | configuration | ops/s, median (min–max) | p50 ms | p99 ms | p99.9 ms | against A, per trio | `always` against `never`, per trio | server CPU (cores) | load generator CPU | trios |
|---:|---|---|---|---|---|---|---|---|---|---|---:|
| 1 | set | A: plain server | 199k (194k–210k) | 0.49 (0.47–0.51) | 1.02 (0.92–1.04) | 1.29 (1.26–2.69) |  |  | 0.97 (0.97–0.98) | 51% (47–51) | 3 |
| 1 | set | B0: one replicated node, `never` | 166k (152k–180k) | 0.59 (0.54–0.61) | 1.09 (0.99–1.29) | 2.00 (1.81–13) | 0.79 (0.78–0.91) |  | 0.98 (0.96–0.98) | 43% (41–47) | 3 |
| 1 | set | B0: one replicated node, `always` | 53k (52k–55k) | 1.88 (1.78–1.88) | 3.01 (2.72–3.23) | 4.64 (4.61–5.79) | 0.27 (0.25–0.27) | 0.31 (0.30–0.35) | 0.39 (0.38–0.41) | 14% (14–15) | 3 |
| 1 | mixed | A: plain server | 200k (189k–206k) | 0.48 (0.48–0.51) | 1.00 (1.00–1.09) | 2.24 (1.50–6.88) |  |  | 0.97 (0.96–0.97) | 50% (48–50) | 3 |
| 1 | mixed | B0: one replicated node, `never` | 176k (162k–183k) | 0.55 (0.54–0.61) | 1.17 (1.02–1.33) | 3.28 (1.81–9.41) | 0.86 (0.85–0.92) |  | 0.97 (0.96–0.97) | 49% (45–50) | 3 |
| 1 | mixed | B0: one replicated node, `always` | 107k (97k–110k) | 0.88 (0.86–0.95) | 1.90 (1.81–2.13) | 4.51 (3.39–4.61) | 0.53 (0.51–0.53) | 0.60 (0.58–0.62) | 0.67 (0.66–0.67) | 30% (28–31) | 3 |
| 16 | set | A: plain server | 1890k (1824k–1916k) | 0.69 (0.68–0.72) | 1.53 (1.52–1.63) | 2.19 (2.04–2.35) |  |  | 0.98 (0.98–0.98) | 53% (51–53) | 3 |
| 16 | set | B0: one replicated node, `never` | 1064k (868k–1108k) | 1.36 (1.34–1.47) | 4.05 (3.79–7.74) | 14 (9.15–14) | 0.56 (0.48–0.58) |  | 0.97 (0.97–0.97) | 34% (29–38) | 3 |
| 16 | set | B0: one replicated node, `always` | 579k (571k–581k) | 2.53 (2.53–2.58) | 6.94 (6.08–7.10) | 19 (14–36) | 0.31 (0.30–0.32) | 0.54 (0.52–0.67) | 0.60 (0.59–0.60) | 19% (19–20) | 3 |
| 16 | mixed | A: plain server | 2048k (2004k–2097k) | 0.65 (0.61–0.65) | 1.44 (1.43–1.55) | 3.33 (2.88–4.74) |  |  | 0.97 (0.97–0.97) | 56% (54–56) | 3 |
| 16 | mixed | B0: one replicated node, `never` | 1243k (1180k–1273k) | 1.20 (1.15–1.30) | 2.78 (2.50–2.91) | 7.87 (6.30–12) | 0.59 (0.59–0.62) |  | 0.96 (0.96–0.97) | 39% (38–41) | 3 |
| 16 | mixed | B0: one replicated node, `always` | 611k (539k–631k) | 2.45 (2.43–2.51) | 5.02 (4.70–9.79) | 10 (10–24) | 0.30 (0.26–0.31) | 0.50 (0.43–0.52) | 0.51 (0.48–0.56) | 21% (20–23) | 3 |

Without pipelining the log alone costs a write about a fifth (0.79 of the plain server) and
the sync leaves 0.31 of that; at pipeline 16 the log costs more than 40% and the sync about
half of the rest. Against the plain server a durable write is at 0.27 to 0.31, here and in
the tables above (0.29 and 0.30): two different promises, as the plain server loses what
was written after its last snapshot.

**Failover.** [`bench/failover.sh`](../bench/README.md#replicated-nodes), one thread per
node, a `set` load of 100 connections on the leader, and the leader killed with SIGKILL, 20
times. Every run found a new leader.

| | median | lowest | highest |
|---|---:|---:|---:|
| From the kill to the first write another node answers | 1285 ms | 1009 ms | 1846 ms |
| Between the last answered write before the kill and that write | 1222 ms | 945 ms | 1783 ms |

The script does not see the election itself; the time without a leader is at most the first
line. The election timeout was the default of one second.

**Start of a node.** [`bench/node-start.sh`](../bench/README.md#replicated-nodes), three
nodes of two threads, 5 starts per case, from the start of the process until
`INFO replication` says `ready:1`:

| The node was stopped | page cache | median | lowest | highest |
|---|---|---:|---:|---:|
| with a full log: no snapshot, 102,000 writes of 1 KiB to execute again | dropped | 0.25 s | 0.18 s | 1.70 s |
| the same | warm | 0.22 s | 0.20 s | 0.25 s |
| so far behind that it is sent a snapshot for both shards (180,000 more writes of 1 KiB on the others) | warm | 1.31 s | 0.87 s | 1.60 s |

**An hour under faults.** [`linearizability/soak.sh 1h`](../linearizability/README.md#the-long-run):
three nodes of two threads under 1380 commands per second, with 31 faults: 8 kills and 7
pauses of a node that does not lead, 4 kills and 4 pauses of the leader, 4 nodes kept away
until they needed a snapshot (all 4 came back by one), and 4 members replaced. It passed:
4,935,224 commands answered and every one as the model expects, 552 without a reply and each
of them decided afterwards, 13 checks of every key with the load standing still, 242 windows
of the linearizability test. The longest time without an answered write was 2.5 s after a
kill of the leader, 2.1 s after a pause of the leader and 93 ms outside of the faults.
Nothing grew: resident memory 69.0 MiB in the first third and 68.6 MiB in the last, 36 open
files, 12 threads, 4 MiB of log files. The long run has no cut links, so a campaign with
them followed: [`campaign.sh`](../linearizability/README.md) with the four partition
nemeses (both ways, one way, the leader cut off, links that flap), 30 runs of 60 s with 1,
2 and 4 threads and the four workloads in turn. 30 of 30 passed, with 4,716,417 operations
and 510 faults.

**Not measured:** the data directory on tmpfs; failover by a frozen or a removed leader;
more than two threads per node; a rate below saturation, so every latency above is that of
a server with 100 connections waiting on it.

### Reproducing these results

```sh
git checkout 558477c
python3 bench/release.py
# The replication figures: about an hour, then the hour under faults in the development container.
MEDIA=disk ./bench/verify.sh throughput && FAILOVER_HOW=kill ./bench/verify.sh failover && ./bench/verify.sh start
make -C linearizability soak-linux SOAK_ARGS=1h
```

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

### The replicated write path, 2026-12-30

**What this is:** where a replicated node spends its processor time on a write, and what
changed when a write is copied and parsed less often on its way through the log: the
same three configurations as in [Three replicated nodes](#three-replicated-nodes-2026-12-30)
(**A** replication off, **B0** one replicated node, **C** three nodes), before (`main` at
`1cdaaa1`) and after, on one thread. `main` has moved since (to `b3484a3`, with fixes to
the replicated server around elections, lost entries and multi-key writes); neither side
was measured again.

**Laptop VM figures, and relative ones.** Everything said there holds here: one Docker
Desktop VM (8 vCPUs, 7.7 GB) on an Apple M1 Pro, the three nodes and the load generator in
it, loopback between them, data directories on tmpfs, so no network and no disk is in any
number. The Mac was not idle (1-minute load average 3.1 to 6.7 at the start of an
invocation, median 4.5, from other applications), and the same case differs by 5% between
repeats at pipeline 1 and by more on `set` at pipeline 16. Read a row as before against
after, and a difference inside the brackets as no difference.

| | |
|---|---|
| Load | memtier 2.6.2 on vCPUs `4-7`, 100 connections, pipeline 1 and 16, `get` and `set` (`SET key value EX 3600`) on 1,000,000 loaded keys, 16-byte keys, 32-byte values, 7 s per test after 3 s of warm-up |
| Servers | one thread per node; the nodes of C on vCPUs `0`, `1`, `2`; `--wal-sync always`; `--raft-snapshot-bytes` 1 TiB, so no snapshot is taken and every entry stays in memory |
| Runs | 3 per case and side, each in fresh servers; 6 for B0 and C at pipeline 16, where the first three spread most. **Median, lowest and highest in brackets** |
| Machine | the bench lock held and the one other running container paused for every invocation; [`conditions.csv`](../bench/baselines/2026-12-30-docker-desktop-write-cost/conditions.csv) has the load and that container's CPU (0%) per invocation |

### Where the time goes

Sampled with `perf` (`cpu-clock`, 2 kHz, call graphs from a build with frame pointers) on
the `set` test at pipeline 16, and turned into time per operation: the share of a node's
samples in a category times the processor time the node used per operation. Kernel time is
attributed by what it was doing, user time by the function of the server it was in. The
columns "before" are `main`.

| ns of CPU per `SET`, pipeline 16 | B0 before | B0 after | C leader before | C leader after | C follower before | C follower after |
|---|---:|---:|---:|---:|---:|---:|
| Replies and requests of clients, in the kernel's TCP stack | 347 | 349 | 535 | 469 | – | – |
| Messages between nodes, in the kernel's TCP stack | – | – | (in the row above) | (in the row above) | 82 | 83 |
| Page faults: fresh memory for entries and their copies | 61 | 66 | 112 | 101 | 139 | 110 |
| Log file: the write, on a kernel worker thread | 64 | 63 | 108 | 116 | 99 | 109 |
| Log file: `fallocate` of the next 64 MiB (tmpfs fills them with zeros) | 34 | 40 | 31 | 26 | 37 | 34 |
| Executing the write in the store | 94 | 92 | 128 | 119 | 119 | 112 |
| **Parsing requests** | **101** | **48** | **110** | **50** | **52** | **23** |
| **Prefetching the keys of a batch** | **40** | **22** | **48** | **25** | **34** | **23** |
| **The member: log record, steps to apply** | **36** | **24** | **41** | **33** | **54** | **38** |
| **Writes into the entry** | **25** | **17** | **27** | **20** | – | – |
| **Frames for the other nodes** | – | – | **22** | **10** | 2 | 2 |
| Decoding the messages of other nodes | – | – | 9 | 9 | 21 | 26 |
| The consensus library | 9 | 12 | 26 | 34 | 5 | 9 |
| Everything else | 82 | 78 | 109 | 122 | 82 | 142 |
| **Total** | **893** | **811** | **1,306** | **1,134** | **726** | **711** |

- **Most of a write is not replication.** Two thirds of the time of one node (B0) is what a
  server without replication also spends: the TCP stack, executing the write, parsing
  it once. The log costs about 100 ns per write in the kernel (the write and the
  `fallocate`, both on tmpfs here) and 60 ns in page faults.
- **A write was parsed four times on the leader and twice on a follower**: when it arrived
  (once to look ahead in the pipeline for keys to prefetch, once to dispatch it), and when
  it was applied (once for the key to prefetch, once to execute it). It is now parsed twice
  on the leader, once on a follower. Those are the rows in bold together with the copies:
  the member cloned every entry out of its log to apply it, the log copied every payload it
  appended, a message for another node was encoded into a vector and copied into its frame,
  and the entry of an iteration grew by reallocation.
- **`Item::parse`, which stood out on a follower in the flat profile, is not in the apply
  path.** With call graphs it is the expiry sweep: every `SET` of the load has an expiry,
  and the sweep visits items that are not in the processor's cache. It costs the same on a
  server without replication (3 to 9 ns per write in these runs; a follower just does
  little else), so the store was left alone.
- **The page faults are the entries kept in memory.** 24.4 faults per 1,000 writes is what
  one copy of every entry in memory takes when none is ever released, which is how these
  runs are set up (no snapshot, so the log is never cut). A leader of three takes 27 on
  `main` and 38 after this change: its buffers of an iteration (the entry, the frames) are
  now freed in a different order, and glibc returns the top of the heap to the kernel more
  often. Raising glibc's trim threshold brings the leader down to 24.5, worth about 2% of
  its time, but leaves less room in the memory bound of the back-pressure test and is not
  part of this change.
- **At pipeline 1 none of this is visible.** One reply per `send` puts four fifths of a
  leader's time into the TCP stack (4.6 of 5.9 µs per write on B0); everything this change
  touches is under 0.3 µs there. The profiles are in
  [`profile/`](../bench/baselines/2026-12-30-docker-desktop-write-cost/profile/).

The three-node profiles were taken while the VM was almost out of memory (three nodes that
keep every entry twice, in tmpfs and in memory), and with the leader on another node
before and after (moved to the same vCPU): their kernel rows differ between runs by more
than the user rows do. Sampling itself slows a run; the throughput in a profile's header is
not a measurement.

### Before and after

Throughput in commands per second from the harness; CPU per operation is the processor
time of the server the load ran against (the leader for C) divided by the commands it
answered.

**`get`, pipeline 1**

| | Runs | Before, ops/s | After, ops/s | After / before | Before, CPU µs per op | After, CPU µs per op |
|---|---:|---:|---:|---:|---:|---:|
| A: replication off | 3 + 3 | 202k [186k–212k] | 194k [193k–212k] | 0.96 | 4.80 [4.58–5.22] | 4.95 [4.57–5.03] |
| B0: one node | 3 + 3 | 204k [193k–208k] | 199k [197k–216k] | 0.97 | 4.70 [4.66–5.02] | 4.88 [4.50–4.92] |
| C: three nodes | 3 + 3 | 168k [154k–170k] | 157k [154k–175k] | 0.94 | 5.42 [5.34–5.91] | 5.79 [5.21–5.90] |

**`set`, pipeline 1**

| | Runs | Before, ops/s | After, ops/s | After / before | Before, CPU µs per op | After, CPU µs per op |
|---|---:|---:|---:|---:|---:|---:|
| A: replication off | 3 + 3 | 188k [180k–208k] | 190k [181k–207k] | 1.01 | 5.17 [4.67–5.38] | 4.68 [4.48–5.29] |
| B0: one node | 3 + 3 | 167k [159k–168k] | 167k [155k–183k] | 1.00 | 5.83 [5.71–6.03] | 5.81 [5.31–6.18] |
| C: three nodes | 3 + 3 | 135k [125k–137k] | 127k [118k–141k] | 0.94 | 6.42 [5.78–7.05] | 6.92 [6.30–7.34] |

**`get`, pipeline 16**

| | Runs | Before, ops/s | After, ops/s | After / before | Before, CPU µs per op | After, CPU µs per op |
|---|---:|---:|---:|---:|---:|---:|
| A: replication off | 3 + 3 | 2,108k [2,044k–2,155k] | 2,136k [2,042k–2,175k] | 1.01 | 0.45 [0.42–0.46] | 0.45 [0.45–0.47] |
| B0: one node | 6 + 6 | 1,653k [1,616k–1,700k] | 1,863k [1,710k–1,936k] | 1.13 | 0.58 [0.57–0.60] | 0.52 [0.50–0.57] |
| C: three nodes | 6 + 6 | 1,520k [1,403k–1,561k] | 1,691k [1,494k–1,742k] | 1.11 | 0.64 [0.62–0.68] | 0.57 [0.56–0.64] |

**`set`, pipeline 16**

| | Runs | Before, ops/s | After, ops/s | After / before | Before, CPU µs per op | After, CPU µs per op |
|---|---:|---:|---:|---:|---:|---:|
| A: replication off | 3 + 3 | 1,924k [1,788k–1,932k] | 1,897k [1,818k–1,979k] | 0.99 | 0.50 [0.50–0.54] | 0.51 [0.49–0.53] |
| B0: one node | 6 + 6 | 1,032k [562k–1,075k] | 1,182k [769k–1,244k] | 1.15 | 0.94 [0.80–1.71] | 0.81 [0.68–1.09] |
| C: three nodes | 6 + 6 | 770k [380k–838k] | 809k [556k–862k] | 1.05 | 1.16 [0.98–2.16] | 1.09 [0.94–1.58] |

- **A, replication off, did not change**: every ratio is between 0.96 and 1.01 and every
  range overlaps. Its code changed only in that the function feeding requests to a shard
  now exists in two variants; the standalone one is the one that was there.
- **One replicated node, pipeline 16: `set` +15%, `get` +13%**, with 0.13 µs (`set`) and
  0.06 µs (`get`) less processor time per command. `get` gains because a replicated node
  no longer parses a pipeline twice on arrival.
- **Three nodes, pipeline 16: `get` +11%, `set` +5%.** On `set` the leader is not out of
  processor time (it waits for a follower's answer), so less work per write shows as
  throughput only in part: 1.16 to 1.09 µs per write at the median, with ranges that
  overlap.
- **Pipeline 1: no difference that these runs can show.** The medians of C are 6% lower
  after, inside the ranges and of the size of the change in A's `get` (0.96), where
  nothing is different.
- The first slot of invocations ran slower on both sides (`set` at pipeline 16 on one
  node: 562k before, 769k after, against 932k to 1,075k and 1,105k to 1,244k later); they
  are in the ranges.

### Not done, not measured

- The log file on tmpfs: `fallocate` clears the pages it allocates, which costs half as
  much again as the write; and the write and the sync of a batch are two round trips to a
  kernel worker thread. Both depend on the file system; neither was changed, and nothing
  here says anything about a disk.
- The consensus library still copies an entry when it takes it in, once per follower when
  it sends it, and once when it hands it back as committed.
- The entries in memory (and their page faults) with snapshots on, which cut the log;
  four threads; x86; three machines.

### Reproducing these results

The commands, the conditions and the raw rows are in the
[README of the results](../bench/baselines/2026-12-30-docker-desktop-write-cost/README.md).
The tables come from the committed files:

```sh
python3 bench/baselines/2026-12-30-docker-desktop-write-cost/tables.py
```

### Memory in the throughput runs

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
  this round, to stay within the time of one session. Pipeline 16 on 1 core, and the
  fixed-rate `set` and `mixed` cells on 2 and 4 cores, were measured on 2026-12-28:
  [cells missing from the 2026-12-23 tables](#cells-missing-from-the-2026-12-23-tables).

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

**These figures are from before the snapshot fix.** The same test on `main` at `b3ee5f0`,
with these figures next to the new ones, is in
[the cost of a snapshot under load, after the fix](#the-cost-of-a-snapshot-under-load-after-the-fix).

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

## Other workloads, 2026-12-28

**What this is:** ShardcoreDB against Valkey 9.2.2 on workloads the earlier rounds left out:
skewed and hot keys, values of 1 to 4 KB, multi-key commands, many connections and
connection churn, many keys expiring at one instant, a two-hour run (disturbed, not a
result), a restart from a snapshot, and the cells missing from the [2026-12-23 tables](#local-results-2026-12-23).
**These are laptop VM figures**: the same Apple M1 Pro laptop and Docker Desktop Linux VM
(8 vCPUs, 7.7 GB) as the earlier rounds, with the load generator in the same VM on the
vCPUs the server does not have. Nothing here says anything about more than 4 cores or
about real Linux hardware.

| | |
|---|---|
| Server | 2 cores (vCPUs `0-1`) unless a table says otherwise; 4 cores = vCPUs `0-3`, 1 core = vCPU `0`. ShardcoreDB with one thread per core; Valkey 9.2.2 as one process with `io-threads` 1, 2 and 3 on 1, 2 and 4 cores, the fastest values of the [screening](#valkey-io-threads); persistence off except where a snapshot is the subject |
| Load generator | memtier 2.6.2 on the other vCPUs, 6 threads × 25 connections = 150 unless a table says otherwise, every connection with a random key sequence of its own (`hw` profile), loopback |
| Keys | 16 bytes; values 32 bytes unless a table says otherwise; every key with a TTL |
| Runs | 3 per server and cell, servers interleaved (run 1 of every server, then run 2, ...), each in a fresh server with its own load; 30 s per test after a 10 s warm-up. The cells that fill the 2026-12-23 tables use 5 runs of 60 s, as those tables did. The two-hour run, one run per server, was disturbed and is not a result |
| Preflight | `STRICT=1`: every invocation stopped on a warning (another container running, the VM paging, a 1-minute load average of the VM above 1 after waiting up to 300 s). No published invocation had one |
| Machine | no other container ran; one database server at a time; `caffeinate -s -i` against sleep, and `pmset -g log` showed no sleep or wake in the range of any published invocation. The macOS load average was 4 to 10 from other applications and the Mac was using 10 to 12 GB of swap; the conditions of every invocation are in `conditions.txt` next to its results |
| Version | Parts measured before the snapshot fix (skew, values, multi-key, connections): `main` at `1c7d3ee`. The others: `main` at `b3ee5f0`, which changes the snapshot and the storage engine's index. Each `env.txt` names its source |

Every figure is the **median of the runs, with the lowest and the highest run in brackets**.
Two servers are ranked only where their runs do not overlap. **†** marks a row in which
memtier used 70% or more of its vCPUs in at least one run (**client-bound**: a lower bound
for that server). The raw data, the exact commands and what was discarded are in
`bench/baselines/2026-12-28-docker-desktop-<part>/`; every table of this section is printed
again from those files by the commands in [Reproducing](#reproducing-the-2026-12-28-results).

### Skewed and hot keys

The natural weakness of one shard per core: a key lives on one shard, so a hot key puts
its work on one thread. Keys are drawn from a Zipf distribution over 1,000,000 keys (the
hottest key takes about 7% of the requests at exponent 0.99 and 38% at 1.5) or every
request goes to one key (`hot`).

ops/s:

| cores | pipeline | test | `shardcoredb` | `valkey` | ratio | ranked |
|---:|---:|---|---:|---:|---:|---|
| 2 | 1 | get, uniform | 322,223 [309,294..325,226] † | 140,633 [138,868..152,066] | 2.29 | `shardcoredb` |
| 2 | 1 | get, Zipf 0.99 | 321,206 [317,948..334,567] † | 142,054 [140,885..147,962] | 2.26 | `shardcoredb` |
| 2 | 1 | get, Zipf 1.2 | 321,756 [307,699..339,630] † | 150,135 [147,404..155,276] | 2.14 | `shardcoredb` |
| 2 | 1 | get, Zipf 1.5 | 342,829 [299,749..347,272] † | 149,424 [149,372..151,033] | 2.29 | `shardcoredb` |
| 2 | 1 | get, one hot key | 282,864 [178,561..290,385] | 151,959 [150,269..154,565] | 1.86 | `shardcoredb` |
| 2 | 1 | mixed, uniform | 309,178 [292,559..313,751] | 150,635 [131,345..152,177] | 2.05 | `shardcoredb` |
| 2 | 1 | mixed, Zipf 1.5 | 333,060 [299,531..342,111] † | 147,575 [140,913..152,827] | 2.26 | `shardcoredb` |
| 2 | 1 | set, one hot key | 292,693 [282,235..325,704] | 147,313 [146,720..150,207] | 1.99 | `shardcoredb` |
| 2 | 16 | get, uniform | 1,832,387 [1,830,148..1,834,688] | 1,727,567 [1,705,092..1,738,390] | 1.06 | `shardcoredb` |
| 2 | 16 | get, Zipf 0.99 | 2,241,005 [2,237,153..2,251,054] | 1,717,448 [1,710,389..1,722,940] | 1.30 | `shardcoredb` |
| 2 | 16 | get, Zipf 1.5 | 3,199,300 [3,199,134..3,267,250] † | 1,720,382 [1,684,638..1,730,552] | 1.86 | `shardcoredb` |
| 2 | 16 | get, one hot key | 3,675,072 [3,610,842..3,678,945] † | 1,774,085 [1,743,600..1,775,505] | 2.07 | `shardcoredb` |
| 2 | 16 | set, uniform | 1,737,073 [1,692,149..1,741,576] | 1,287,590 [1,276,962..1,290,542] | 1.35 | `shardcoredb` |
| 2 | 16 | set, one hot key | 3,300,437 [3,242,264..3,357,685] † | 1,481,086 [1,473,856..1,488,783] | 2.23 | `shardcoredb` |
| 4 | 16 | get, uniform | 2,495,298 [2,493,906..2,640,330] † | 2,718,716 [2,691,863..2,767,957] † | 0.92 | **`valkey`** (both †) |
| 4 | 16 | get, Zipf 0.99 | 2,725,660 [2,646,644..2,762,658] † | 2,634,984 [2,603,278..2,718,540] † | 1.03 | no (overlap) |
| 4 | 16 | get, Zipf 1.5 | 2,922,286 [2,909,059..3,070,551] † | 2,763,297 [2,707,064..2,804,835] † | 1.06 | `shardcoredb` (both †) |
| 4 | 16 | get, one hot key | 3,477,848 [3,462,568..3,518,180] † | 2,864,303 [2,738,333..2,883,690] † | 1.21 | `shardcoredb` (both †) |
| 4 | 16 | set, uniform | 2,417,463 [2,334,807..2,446,563] † | 1,287,983 [1,266,975..1,295,021] | 1.88 | `shardcoredb` |
| 4 | 16 | set, one hot key | 3,177,971 [3,167,962..3,188,556] † | 1,827,085 [1,823,716..1,837,627] | 1.74 | `shardcoredb` |

CPU of each ShardcoreDB thread, % of one core, median of the runs (thread i owns shard i):

| cores | pipeline | test | per thread |
|---:|---:|---|---|
| 2 | 1 | get, uniform | 96, 96 |
| 2 | 1 | get, one hot key | 92, 72 |
| 2 | 1 | set, one hot key | 97, 80 |
| 2 | 16 | get, uniform | 83, 84 |
| 2 | 16 | get, Zipf 1.5 | 88, 90 |
| 2 | 16 | get, one hot key | 98, 66 |
| 2 | 16 | set, one hot key | 97, 74 |
| 4 | 16 | get, uniform | 80, 80, 79, 71 |
| 4 | 16 | get, one hot key | 72, 65, 86, 51 |
| 4 | 16 | set, one hot key | 65, 66, 87, 66 |

What this shows:

- **A Zipf distribution does not cost ShardcoreDB throughput on this machine.** Up to
  exponent 1.5 the work stays spread over the shards (the threads' CPU stays within a few
  percent of each other), and with fewer distinct keys in use the caches hold more of
  them: at pipeline 16 it is faster than with uniform keys (2.24 million `get` per second
  at exponent 0.99, 3.20 million at 1.5, against 1.83 million).
- **One hot key does cost it at pipeline 1: 12% on `get`** (282,864 against 322,223 with
  uniform keys) and **5% on `set`** against `mixed` with uniform keys. The owning
  thread then works at 92 to 97% of its core and the other at 72 to 80%. Valkey, whose
  one thread executes every command anyway, loses nothing with a hot key. ShardcoreDB is
  still 1.86 and 1.99 times faster there.
- **The hot shard is close to its limit, but on this machine the load generator reaches
  its own first.** At 2 cores and pipeline 16 one hot key puts its thread at 97 to 98%
  while the other thread is at 66 to 74%, and memtier is at 77 to 80% of its vCPUs. Where
  one shard would cap the server's throughput was not reached, so how much more a hot key
  would cost with a faster client is not known from these runs.
- **ShardcoreDB loses one cell: 4 cores, pipeline 16, `get` with uniform keys**, 0.92 times
  Valkey, with both servers client-bound (memtier at 77 to 84%); it is the order in which
  memtier gets requests through.
- Run 1 of ShardcoreDB's `get` with one hot key at pipeline 1 (178,561 ops/s) had a second
  with no request answered and 80 involuntary context switches per second on a pinned
  thread: the VM stopped the server's threads. It is kept in the range; the median does not
  depend on it.

### Larger values

16-byte keys with values of 1,024, 3,584 and 4,096 bytes, pipeline 1, 2 cores. 1,000,000
keys of 1,024 bytes; 250,000 keys of 3,584 and 4,096 bytes, so that the data fits the VM.
ShardcoreDB keeps an item of more than 4,096 bytes, header and key included, out of its
log, in a heap allocation of its own (see [configuration](configuration.md#memory-limit)):
a 4,096-byte value takes that path, a 3,584-byte one is stored in the log. The values are
memtier's default content; neither server compresses values in memory.

| value | test | `shardcoredb` ops/s | `valkey` ops/s | ratio | p99 ms `shardcoredb` | p99 ms `valkey` |
|---:|---|---:|---:|---:|---:|---:|
| 1,024 | get | 292,537 [285,618..292,754] | 136,310 [133,611..137,802] | 2.15 | 1.119 | 2.143 |
| 1,024 | set | 282,088 [278,185..287,757] | 108,154 [104,812..114,607] | 2.61 | 1.215 | 3.199 |
| 1,024 | mixed | 285,567 [281,067..291,497] | 131,334 [128,034..134,957] | 2.17 | 1.175 | 2.047 |
| 3,584 | get | 222,918 [221,334..224,569] | 119,231 [116,922..119,659] | 1.87 | 1.455 | 2.047 |
| 3,584 | set | 217,236 [216,198..220,466] | 98,470 [95,214..100,788] | 2.21 | 1.551 | 2.991 |
| 3,584 | mixed | 221,369 [211,375..222,501] | 114,413 [114,140..122,243] | 1.93 | 1.479 | 2.495 |
| 4,096 | get | 208,701 [207,742..210,057] | 115,167 [109,134..115,785] | 1.81 | 1.631 | 2.687 |
| 4,096 | set | 199,817 [198,082..201,362] | 100,376 [100,339..101,410] | 1.99 | 1.663 | 2.959 |
| 4,096 | mixed | 207,088 [204,782..208,796] | 110,532 [109,817..111,734] | 1.87 | 1.727 | 2.527 |

Every row is ranked (no overlap) and none is client-bound (memtier at 56 to 69%).

Memory after the load, by RSS: (RSS after the load − RSS of the empty server) / keys.
Payload is key + value:

| value | keys | payload B | `shardcoredb` B/key | `valkey` B/key | `shardcoredb` overhead B/key | `valkey` overhead B/key |
|---:|---:|---:|---:|---:|---:|---:|
| 1,024 | 1,000,000 | 1,040 | 1,082.5 [1,082.4..1,082.8] | 1,376.2 [1,376.2..1,376.5] | 42 | 336 |
| 3,584 | 250,000 | 3,600 | 3,708.6 [3,703.2..3,710.3] | 4,262.3 [4,261.8..4,262.3] | 109 | 662 |
| 4,096 | 250,000 | 4,112 | 4,280.7 [4,274.8..4,289.1] | 5,232.4 [5,231.6..5,233.7] | 169 | 1,120 |

ShardcoreDB does not lose in any cell of this part. The 1,024-byte figures agree with the
[memory suite](#bytes-per-key-and-memory-efficiency) (1,082.3 and 1,376.4 bytes per key
there, with random values). The large-item path costs ShardcoreDB more per key than the
log does (169 against 109 bytes of overhead), and Valkey more still: its allocator rounds a
4,112-byte item up to a larger size class.

### Multi-key commands across shards

> **The default is slower today.** These builds split a command on several keys by shard. In
> version 0.1.0 such a command is atomic across shards, and on 2 and 4 cores `MSET` of 16 keys
> reaches 0.80 and 0.88 of the throughput of `--multi-key split`, `MGET` of 16 keys 0.81 and
> 0.86 ([measured on 2027-01-02](#what-atomic-commands-across-shards-cost)). The comparison
> with Valkey below, which was ahead in `mget16` on both core counts, was not repeated.

ShardcoreDB splits `MGET`, `EXISTS` and `DEL` by key: the thread that received the command
sends each other shard its part and gathers the replies. **It does not implement `MSET`,
so `MSET` was not measured.** These figures are from before the change that sends one
operation per shard and adds `MSET`; see
[Multi-key commands: one operation per shard](#multi-key-commands-one-operation-per-shard-2026-12-28). Every key of a command is drawn at random on its own, so with
2 or 4 shards nearly every command crosses cores. `del<N>` deletes keys of a key set loaded
for it, each exactly once, so its rows last 2 to 30 s, not 30 s. Pipeline 1; commands per
second, and keys per second = commands × N:

| cores | test | `shardcoredb` | `valkey` | ratio | ranked | keys/s `shardcoredb` | keys/s `valkey` |
|---:|---|---:|---:|---:|---|---:|---:|
| 2 | get | 337,895 [336,140..339,172] † | 151,595 [147,363..152,693] | 2.23 | `shardcoredb` | | |
| 2 | mget4 | 229,846 [214,862..230,987] | 149,491 [149,435..150,622] | 1.54 | `shardcoredb` | 919,382 | 597,963 |
| 2 | mget16 | 119,244 [115,263..122,338] | 137,736 [133,613..137,764] | 0.87 | **`valkey`** | 1,907,906 | 2,203,782 |
| 2 | exists4 | 265,658 [260,559..271,869] | 150,036 [148,742..151,078] | 1.77 | `shardcoredb` | 1,062,633 | 600,145 |
| 2 | exists16 | 161,586 [147,967..163,939] | 139,361 [138,649..140,773] | 1.16 | `shardcoredb` | 2,585,374 | 2,229,779 |
| 2 | del1 | 322,474 [310,369..328,529] † | 148,182 [147,862..151,233] | 2.18 | `shardcoredb` | | |
| 2 | del4 | 240,526 [236,713..246,651] | 148,189 [139,489..148,870] | 1.62 | `shardcoredb` | 962,106 | 592,756 |
| 2 | del16 | 126,910 [126,367..131,316] | 111,799 [92,819..128,595] | 1.14 | no (overlap) | 2,030,562 | 1,788,778 |
| 4 | get | 337,090 [333,451..348,126] † | 275,294 [267,881..278,370] † | 1.22 | `shardcoredb` (both †) | | |
| 4 | mget4 | 263,381 [257,181..267,956] † | 272,604 [271,848..273,378] † | 0.97 | **`valkey`** (both †) | 1,053,524 | 1,090,414 |
| 4 | mget16 | 157,829 [152,382..158,683] | 222,125 [214,351..222,858] † | 0.71 | **`valkey`** | 2,525,262 | 3,553,995 |
| 4 | exists4 | 284,988 [280,443..294,458] † | 275,618 [267,917..276,697] † | 1.03 | `shardcoredb` (both †) | 1,139,953 | 1,102,471 |
| 4 | exists16 | 211,320 [204,374..215,860] † | 240,895 [238,394..242,802] † | 0.88 | **`valkey`** (both †) | 3,381,125 | 3,854,322 |
| 4 | del4 | 274,915 [274,068..278,159] † | 248,476 [248,165..257,260] † | 1.11 | `shardcoredb` (both †) | 1,099,659 | 993,903 |
| 4 | del16 | 194,566 [185,886..209,934] | 123,561 [117,982..131,766] | 1.57 | `shardcoredb` | 3,113,062 | 1,976,981 |

- **Crossing cores costs ShardcoreDB much more than a multi-key command costs Valkey.**
  From `get` to `mget4` its commands per second fall by 32% at 2 cores and 22% at 4 cores,
  to `mget16` by 65% and 53%; Valkey's fall by 1% and 1% to `mget4` and by 9% and 19% to
  `mget16`.
- **ShardcoreDB loses `mget16` at 2 cores (0.87) and at 4 cores (0.71)**, and `mget4`
  (0.97) and `exists16` (0.88) at 4 cores. The `mget16` rows are not limited by the client
  for ShardcoreDB (memtier at 34% and 70%): at 2 cores its threads used 81 to 84% of their
  cores, so part of the time they wait for the other shard. A thread that waits for
  replies from other threads sleeps (`--spin-us` 0, the default); polling for a while was
  not tried in this round.
- `del16` overlaps at 2 cores (Valkey's runs vary from 92,819 to 128,595) and ShardcoreDB is
  ahead at 4 cores. `EXISTS` costs less than `MGET` at the same N, since no value is copied
  into the reply.
- Per key, ShardcoreDB still answers more keys per second with `MGET` than with `GET`
  (1.9 million keys per second with `mget16` at 2 cores, against 338,000 with `get`).

### Many connections and connection churn

`get` and `set` with 1,002, 5,004 and 10,002 connections (6 memtier threads with 167, 834
and 1,667 connections each), 2 cores, pipeline 1. Valkey's `maxclients` was raised from its
default of 10,000 to 20,000 for these runs; every container may hold 65,535 open files. At
5,004 and 10,002 connections the key count is 1,000,800 and 1,000,200, so that the load
gives every connection the same number of keys.

| connections | test | `shardcoredb` ops/s | `valkey` ops/s | ratio | p99 ms `shardcoredb` | p99 ms `valkey` | p99.9 ms `shardcoredb` | p99.9 ms `valkey` |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 150 | get | 337,322 [312,904..338,454] † | 153,173 [148,399..153,651] | 2.20 | 0.967 | 1.231 | 1.879 | 2.191 |
| 1,002 | get | 324,596 [323,150..325,014] † | 145,269 [141,768..146,417] | 2.23 | 6.239 | 9.791 | 11.391 | 17.023 |
| 1,002 | set | 320,191 [319,545..323,473] † | 140,878 [139,924..141,702] | 2.27 | 6.655 | 10.623 | 13.183 | 29.951 |
| 5,004 | get | 250,567 [249,630..254,098] | 120,273 [120,022..120,521] | 2.08 | 45.823 | 78.335 | 89.087 | 114.687 |
| 5,004 | set | 252,159 [243,023..252,307] | 111,359 [107,396..112,701] | 2.26 | 43.519 | 91.647 | 82.431 | 268.287 |
| 10,002 | get | 188,167 [168,446..189,058] | 128,659 [114,076..129,089] | 1.46 | 174.079 [171.007..229.375] | 172.031 [163.839..260.095] | 276.479 [270.335..352.255] | 241.663 [223.231..405.503] |
| 10,002 | set | 170,230 [147,910..174,877] | 113,261 [74,726..115,397] | 1.50 | 218.111 | 248.831 | 364.543 | 356.351 |

Churn: 150 connections at a time, each closed after 4 `GET` and opened again (memtier
`--reconnect-interval 4`), so every 4 requests pay for a TCP connection set up and torn
down:

| test | `shardcoredb` req/s | `valkey` req/s | ratio | p99 ms `shardcoredb` | p99 ms `valkey` |
|---|---:|---:|---:|---:|---:|
| get, 150 connections kept open | 337,322 [312,904..338,454] † | 153,173 [148,399..153,651] | 2.20 | 0.967 | 1.231 |
| get, reconnect every 4 requests | 219,805 [214,982..223,004] † | 113,756 [111,390..115,868] | 1.93 | 1.727 | 3.295 |

- Every throughput row is ranked for ShardcoreDB. Latency grows with the connections for
  both servers because the load is closed-loop: 10,000 connections with one request each
  in flight wait, on average, 10,000 / throughput seconds.
- **ShardcoreDB loses more throughput as connections are added**: from 150 to 10,002
  connections it falls 44% (`get`), Valkey 16%, and the ratio narrows from 2.2 to 1.5. At
  10,002 connections ShardcoreDB's **p99 of `get` is no better than Valkey's** (174 against
  172 ms, runs overlap) and its p99.9 of `get` (276 against 242 ms) and `set` (365 against
  356 ms) are higher, with the runs overlapping.
- **What limited the 10,000-connection rows is not known.** ShardcoreDB used 1.62 to 1.69
  of its 2 cores and memtier 59 to 65% of its 6 vCPUs, so neither was saturated; 1,667
  connections per memtier thread, and 10,000 sockets on loopback in a VM shared with
  macOS, may be the limit. Nothing hit a limit of the VM (no connection was refused, no
  error was logged).
- With churn the client is the limit for ShardcoreDB (memtier at 89 to 90%), so its figure
  is a lower bound.

### Mass expiry under load

5,000,000 keys are loaded with one common deadline (`SET key value EXAT <t>`), then the
`mixed` load (1 `SET` : 10 `GET`) runs on 1,000,000 other keys from before the deadline
until 90 s after it, with a sampler of DBSIZE, `used_memory` and RSS every 200 ms. The
expiring keys are gone when DBSIZE is back at 1,000,000. Server on `main` at `b3ee5f0`, 2
cores, pipeline 1:

| | `shardcoredb` | `valkey` |
|---|---:|---:|
| ops/s, 30 s before the deadline | 324,699 [314,782..325,362] | 150,914 [149,860..152,619] |
| expiring keys removed within, s | 1.94 [1.87..1.96] | 3.12 [3.05..3.16] |
| ops change over those seconds | −14.9% [−17.9..−12.4] | −32.2% [−38.2..−29.7] |
| worst single second | −40.1% [−41.6..−38.5] | −57.7% [−58.0..−56.9] |
| p99 ms, 30 s before | 0.987 [0.907..1.031] | 1.271 [1.215..1.275] |
| highest per-second p99 while removing, ms | 2.063 [1.759..2.367] | 26.751 [26.623..26.879] |
| ops/s, 30 s after | 336,934 [329,748..341,586] | 151,999 [147,178..152,262] |
| `used_memory` before → 90 s after the deadline, MB | 430 → 80 | 616 → 206 |
| RSS before → 90 s after the deadline, MB | 452 → 148 | 630 → 389 |

ShardcoreDB answers 40% fewer requests than before in the second of the deadline, the
worst second of every run; it loses less than Valkey on every figure of the table and
returns to its earlier rate within the next second. Most of its expiring keys sit in log
segments in which every item has the same deadline, and the cleaner drops such a segment
whole (see [architecture](architecture.md)). After the deadline ShardcoreDB returned 67% of
its RSS before, Valkey 38%.

### A two-hour run with overwrites and expiry: disturbed, not a result

The test (`TESTS=longrun`: 4,000,000 keys, then two hours of `SET` with a 5 s TTL, `SET`
with the profile's TTL and values of 20 to 430 bytes, and `GET`, 1 : 1 : 2, with throughput,
p99 and RSS recorded every second) ran once per server, but **other work ran in the same VM
during both runs**: compilation and tests of other branches, and from 17:03:34 a development
container that stayed up to the end. ShardcoreDB's last 3 minutes and all of Valkey's run
lost a large and changing part of their throughput to it (Valkey's 5-minute medians ranged
from 15,000 to 146,000 ops/s), and some earlier dips of ShardcoreDB cannot be separated from
it. **No figure of this run is published and nothing is concluded from it about drift over
time.** The raw data and what overlapped are in
[`2026-12-28-docker-desktop-expiry/`](../bench/baselines/2026-12-28-docker-desktop-expiry/README.md#the-two-hour-run-was-disturbed);
the run is to be repeated with the VM otherwise idle. It was repeated on 2026-12-31 with no
other container running: see
[A two-hour run with overwrites and expiry, 2026-12-31](#a-two-hour-run-with-overwrites-and-expiry-2026-12-31).

### Restart from a snapshot

10,000,000 keys (16-byte keys, 32-byte values, a TTL of one day) are loaded into a server
whose snapshot directory is a docker volume, `SAVE` writes the snapshot, and the server
stops. Then a fresh container starts the server on that volume, 3 times per server with the
servers interleaved, once after dropping the VM's page cache and once without
([`restart.sh`](../bench/README.md#restart-time)). Restart time runs from the start of the
server process (`/proc/<pid>/stat`) to the first `+PONG` of a poller that sends `PING` every
5 ms; Valkey answers `-LOADING` until its RDB is loaded, ShardcoreDB does not listen until
every shard is loaded. DBSIZE was 10,000,000 after every restart. 2 cores, Valkey with
`io-threads 2`, server on `main` at `b3ee5f0`:

| | `shardcoredb` | `valkey` |
|---|---:|---:|
| restart, VM page cache dropped, s | 5.92 [5.64..6.05] | 9.99 [9.71..10.46] |
| restart, snapshot in the page cache, s | 5.76 [5.48..5.97] | 9.90 [9.90..9.99] |
| size on disk, bytes | 650,026,432 (one file per shard and a manifest) | 390,000,102 (`dump.rdb`) |
| `SAVE` of the 10,000,000 keys, s (one per server) | 3.50 | 3.87 |
| RSS once serving, MB | 727 | 1,063 |

- ShardcoreDB serves its data 1.7 times sooner than Valkey. Valkey's log puts its own load
  at 9.6 to 10.4 s of those 9.7 to 10.5 s.
- **ShardcoreDB's snapshot is 1.67 times the size of Valkey's RDB**, which compresses the
  values (memtier's values compress well) and encodes small integers and lengths compactly.
  ShardcoreDB does not compress its snapshot.
- **"Page cache dropped" is not a cold read from a disk**: it drops the VM's page cache, but
  the VM's disk is a file on the Mac, and macOS may still hold that file in its own cache.
  Restart times with a disk that has to deliver 650 or 390 MB were not measured.

### The cost of a snapshot under load, after the fix

The [snapshot test of 2026-12-24](#the-cost-of-a-snapshot-under-load) was run again on
`main` at `b3ee5f0`, which changes how a snapshot is taken ([snapshots](snapshots.md)): the
thread no longer waits for the disk, gives the walk a fortieth of its time when it is busy
with clients, and writes out a key the walk has not reached yet just before a command
changes it. Same command and settings as on 2026-12-24 (10,000,000 keys, the `mixed` load,
pipeline 1, 150 connections, one `BGSAVE` 35 s in, 2 cores, 3 runs per server, interleaved).
The 2026-12-24 figures, **before the fix**, are kept next to them:

| | `shardcoredb`, before the fix | `shardcoredb`, after the fix | `valkey`, this run | `valkey`, 2026-12-24 |
|---|---:|---:|---:|---:|
| snapshot, s | 2.0 [2.0..3.7] | 27.4 [26.5..27.5] | 8.7 [8.4..9.0] | 10.6 [10.4..27.1] |
| size, MB | 650 | 650 | 390 | 390 |
| ops/s in the 30 s before | 258,464 [243,248..297,157] | 314,326 [311,647..315,748] | 146,424 [145,962..148,944] | 135,154 [116,204..142,785] |
| ops change over the snapshot | −52.7% [−79.0..−47.7] | −8.8% [−9.8..−8.1] | −49.3% [−51.2..−47.5] | −53.6% [−63.8..−51.2] |
| worst second | −88.3% [−93.8..−85.9] | −24.6% [−26.6..−24.5] | −61.2% [−64.3..−58.8] | −62.5% [−89.1..−62.3] |
| requests lost in total | 469,528 [348,304..817,122] | 774,996 [684,776..852,717] | 675,444 [647,608..708,017] | 804,863 [797,118..2,149,596] |
| p99 ms, 30 s before | 1.72 [1.09..2.08] | 0.90 [0.83..0.97] | 1.24 [1.19..1.25] | 2.21 [1.59..3.17] |
| highest per-second p99 during, ms | 21.1 [18.8..38.1] | 2.65 [1.81..2.72] | 15.23 [15.23..17.02] | 18.2 [17.2..173.1] |
| p99 ms, 30 s after | 1.49 [1.23..2.25] | 0.94 [0.84..0.97] | 1.38 [1.22..1.68] | 2.71 [1.53..3.46] |
| RSS change | +0.7% | +0.2% [+0.2..+0.3] | +99.5% | +99.5% |
| cgroup anonymous memory change | +0.7% | +0.2% [+0.2..+0.3] | +36.0% [+35.8..+37.4] | +39.8% [+38.7..+50.0] |
| waits for the disk (`snapshot_backpressure_waits`) | 89 to 458 | 0, 0, 0 | | |
| keys written out ahead of a change (`snapshot_copied_keys`) | | 334,875 / 345,496 / 332,970 | | |

"Requests lost" is the rate of the 30 s before times the snapshot's seconds, minus the
requests answered in them.

- **Measured again on version 0.1.0 the drop is over 10%**: see
  [A snapshot under load](#a-snapshot-under-load).
- **The stall is gone**: over the snapshot ShardcoreDB answered 8.8% fewer requests than
  before it, its worst second lost
  25% instead of 88%, and its highest per-second p99 was 2.7 ms instead of 21 ms. No thread
  waited for the disk. Valkey lost 49% over its snapshot, 61% in its worst second.
- **The loss is spread, not removed.** The snapshot now lasts 27 s instead of 2 s, so in
  total ShardcoreDB answered about 775,000 fewer requests than at its earlier rate: more
  than before the fix (470,000) and **more than Valkey in this run (675,000)**, whose
  snapshot took 8.7 s. The snapshot's length depends on how busy the threads are and on
  this VM's disk.
- Memory stays flat: 0.2% more RSS during the snapshot, against 36% more anonymous memory
  for Valkey's fork (`rdb_last_cow_size` 408 to 432 MB; `latest_fork_usec` 35 to 61 ms).
- The ops/s before the snapshot differ between the two ShardcoreDB rounds (258,464 and
  314,326); the machine was less loaded in this round (macOS load average 3 to 6 against
  5 to 9), and the server changed. Shares and per-second figures compare better across the
  rounds than absolute counts.

### Cells missing from the 2026-12-23 tables

**Pipeline 16 on 1 core** (5 runs of 60 s, Valkey with `io-threads 1`, server on `main` at
`b3ee5f0`):

| test | `shardcoredb` ops/s | `valkey` ops/s | ratio | ranked | p99 ms `shardcoredb` | p99 ms `valkey` |
|---|---:|---:|---:|---|---:|---:|
| get | 1,270,912 [1,255,424..1,290,091] | 1,242,124 [1,232,937..1,257,013] | 1.02 | no (overlap) | 3.263 | 3.535 |
| set | 1,230,374 [1,213,295..1,237,977] | 786,044 [779,812..792,962] | 1.57 | `shardcoredb` | 3.343 | 5.151 |

No row is client-bound (memtier at 14 to 22%) and both servers keep their core busy (0.99).
On one core at pipeline 16 the two servers cannot be ranked on `get`.

**Latency at a fixed rate for `set` and `mixed`**, pipeline 1, 5 runs of 60 s, at 50% and
80% of Valkey's closed-loop peaks of the [2026-12-23 throughput table](#throughput) (2 cores:
`set` 150,162, `mixed` 146,977 ops/s; 4 cores: 268,165 and 262,500), the same target for both
servers, as for `get` there. Both servers held every rate to within 2% (98.0 to 99.7% of the
target). Server on `main` at `b3ee5f0`. Latency in ms:

| cores | test | rate | target ops/s | server | reached ops/s | p50 ms | p99 ms | p99.9 ms | server CPU (cores) |
|---:|---|---:|---:|---|---:|---:|---:|---:|---:|
| 2 | set | 50% | 75,150 | `shardcoredb` | 74,192 | 0.247 [0.223..0.255] | 0.735 [0.607..0.903] | 1.791 [1.431..3.695] | 0.72 |
| 2 | set | 50% | 75,150 | `valkey` (2) | 74,092 | 0.247 [0.223..0.295] | 0.679 [0.647..1.063] | 1.687 [1.367..2.751] | 1.46 |
| 2 | set | 80% | 120,150 | `shardcoredb` | 119,640 | 0.207 [0.207..0.231] | 0.575 [0.503..0.719] | 1.511 [1.047..2.175] | 0.86 |
| 2 | set | 80% | 120,150 | `valkey` (2) | 119,509 | 0.287 [0.279..0.415] | 0.967 [0.919..1.135] | 1.959 [1.711..2.495] | 1.76 |
| 2 | mixed | 50% | 73,500 | `shardcoredb` | 73,344 | 0.263 [0.231..0.343] | 0.847 [0.815..1.399] | 2.495 [2.143..3.295] | 0.71 |
| 2 | mixed | 50% | 73,500 | `valkey` (2) | 73,467 | 0.231 [0.223..0.447] | 0.751 [0.615..1.023] | 1.599 [1.143..4.031] | 1.45 |
| 2 | mixed | 80% | 117,600 | `shardcoredb` | 117,380 | 0.215 [0.199..0.231] | 0.615 [0.431..0.855] | 1.551 [0.967..1.951] | 0.84 |
| 2 | mixed | 80% | 117,600 | `valkey` (2) | 117,283 | 0.303 [0.247..0.439] | 0.991 [0.735..1.103] | 1.839 [1.519..4.063] | 1.73 |
| 4 | set | 50% | 134,100 | `shardcoredb` | 131,736 | 0.223 [0.215..0.239] | 0.735 [0.479..1.303] | 2.007 [1.247..3.647] | 1.60 |
| 4 | set | 50% | 134,100 | `valkey` (3) | 131,978 | 0.207 [0.199..0.231] | 0.671 [0.543..0.831] | 1.999 [1.567..2.383] | 2.55 |
| 4 | set | 80% | 214,500 | `shardcoredb` | 212,246 | 0.215 [0.207..0.239] | 0.639 [0.519..1.159] | 1.839 [1.215..3.295] | 2.45 |
| 4 | set | 80% | 214,500 | `valkey` (3) | 211,993 | 0.223 [0.215..0.359] | 0.647 [0.607..1.127] | 1.783 [1.615..3.695] | 2.86 |
| 4 | mixed | 50% | 131,250 | `shardcoredb` | 129,378 | 0.207 [0.199..0.223] | 0.623 [0.503..0.879] | 2.175 [1.327..2.671] | 1.65 |
| 4 | mixed | 50% | 131,250 | `valkey` (3) | 129,272 | 0.191 [0.183..0.223] | 0.567 [0.543..0.695] | 1.799 [1.359..1.903] | 2.53 |
| 4 | mixed | 80% | 210,000 | `shardcoredb` | 208,903 | 0.215 [0.207..0.223] | 0.687 [0.543..0.991] | 2.047 [1.447..3.695] | 2.39 |
| 4 | mixed | 80% | 210,000 | `valkey` (3) | 208,815 | 0.263 [0.223..0.407] | 0.815 [0.663..0.879] | 2.143 [2.095..3.055] | 2.82 |

- **One cell ranks the servers on p99: `set` at 80% on 2 cores**, where ShardcoreDB's p99 is
  lower (0.58 against 0.97 ms, no overlap). In every other cell the runs overlap at p99 and
  p99.9, as they did for `get`.
- **At 50% of the peak Valkey has the lower median p99 in all four cells**, and at 2 cores
  `mixed` 50% the lower median p99.9 (1.60 against 2.50 ms). The runs overlap, so these are
  not ranked, but at half load ShardcoreDB is not ahead on tail latency.
- For the same rate ShardcoreDB used 49% of Valkey's CPU at 2 cores and 63 to 86% at
  4 cores.

### What these results do not show

- Anything about more than 4 cores or about real hardware: the load generator shares the
  VM, its vCPUs float over the laptop's performance and efficiency cores, and the VM
  shares the machine with macOS.
- Where a single hot shard caps ShardcoreDB's throughput: the client saturates first.
- `MSET`, which ShardcoreDB did not implement then (it is measured in
  [Multi-key commands: one operation per shard](#multi-key-commands-one-operation-per-shard-2026-12-28)).
- How throughput, p99 and memory drift over hours: the two-hour run was disturbed by other
  work in the VM and is not a result.
- What limits ShardcoreDB at 10,002 connections: its ratio falls from about 2.2 to 1.5, and
  this round did not find out why.
- A product comparison: ShardcoreDB implements strings, expiry and counters only.

### Reproducing the 2026-12-28 results

The README of each directory gives the exact command of every invocation, in the order they
were run, the conditions of the machine and anything discarded:
[skew](../bench/baselines/2026-12-28-docker-desktop-skew/README.md),
[values](../bench/baselines/2026-12-28-docker-desktop-values/README.md),
[multi-key](../bench/baselines/2026-12-28-docker-desktop-multikey/README.md),
[connections](../bench/baselines/2026-12-28-docker-desktop-connections/README.md),
[expiry and the long run](../bench/baselines/2026-12-28-docker-desktop-expiry/README.md),
[restart and snapshot](../bench/baselines/2026-12-28-docker-desktop-restart/README.md),
[missing cells](../bench/baselines/2026-12-28-docker-desktop-gaps/README.md). For example, the
skewed keys at 2 cores and pipeline 1, then their tables with the CPU of every server thread:

```sh
PROFILE=hw STRICT=1 RUNS=3 DURATION=30 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 \
  TARGETS="shardcoredb valkey-io2" \
  TESTS="get mixed get-zipf-e0.99 mixed-zipf-e0.99 get-zipf-e1.2 mixed-zipf-e1.2 get-zipf-e1.5 mixed-zipf-e1.5 get-hot set-hot" \
  ./bench/run.sh
python3 bench/compare.py --threads bench/results/<run-id>
```

The tables of this section come from the committed files:

```sh
B=bench/baselines
python3 bench/compare.py --threads $B/2026-12-28-docker-desktop-skew/*/
python3 bench/compare.py --memory $B/2026-12-28-docker-desktop-values/*/
python3 bench/compare.py --threads $B/2026-12-28-docker-desktop-multikey/*/
python3 bench/compare.py $B/2026-12-28-docker-desktop-connections/*/
python3 bench/timeline_report.py --no-write $B/2026-12-28-docker-desktop-expiry/*/
cat $B/2026-12-28-docker-desktop-restart/restart-10m/summary.md
python3 bench/snapshot_report.py --no-write $B/2026-12-28-docker-desktop-restart/snapshot-2c-p1
python3 bench/compare.py $B/2026-12-28-docker-desktop-gaps/*/
```

How the new tests work: [Other workloads](../bench/README.md#other-workloads) in the
harness's README.

## Multi-key commands: one operation per shard, 2026-12-28

> **The default is slower today.** These builds split a command on several keys by shard. In
> version 0.1.0 such a command is atomic across shards, and on 2 and 4 cores `MSET` of 16 keys
> reaches 0.80 and 0.88 of the throughput of `--multi-key split`, `MGET` of 16 keys 0.81 and
> 0.86 ([measured on 2027-01-02](#what-atomic-commands-across-shards-cost)). The comparison
> with Valkey below, which was ahead in `mget16` on both core counts and in `mset16` on 2 cores, was not repeated.

**What this is:** `MGET`, `EXISTS`, `DEL` and `MSET` before and after the change that sends
each other shard **one operation carrying all of its keys** instead of one operation per key
([how it works](architecture.md#multi-key-commands)), with `MSET` (new) and with hash tags.
Three servers interleaved in every invocation: `shardcoredb` (the change), `shardcoredb-base`
(`main` before it, with no `MSET` and no hash tags) and Valkey 9.2.2. **These are laptop VM
figures**, from the same laptop and VM as [Other workloads](#other-workloads-2026-12-28);
nothing here says anything about more than 4 cores or about real Linux hardware.

| | |
|---|---|
| Server | 2 cores (vCPUs `0-1`) and 4 cores (vCPUs `0-3`); ShardcoreDB with one thread per core; Valkey with `io-threads` 2 and 3, persistence off |
| Load generator | memtier 2.6.2 on the other vCPUs, 6 threads × 25 connections = 150, pipeline 1, every connection with a random key sequence of its own (`hw` profile), loopback |
| Keys | 16 bytes, values 32 bytes, 1,000,000 keys with a TTL; every key of a command drawn at random on its own, so with 2 or 4 shards nearly every command crosses cores |
| Hash-tag variants | `<test>-tag`: every key of every command has the same tag (`{t}:...`), so on `shardcoredb` every command runs whole on one shard; on `shardcoredb-base`, which has no hash tags, the same keys are spread over the shards |
| Runs | 3 per server and test, servers interleaved, each in a fresh server with its own load; 20 s per test. `del<N>` deletes each key of a set of 2,400,000 once, so `del16` lasts about 2 s: treat its rows as rough |
| Machine | 2 cores on 2026-12-28 from 20:46 to 21:22, 4 cores on 2026-12-29 from 04:27 to 04:58. The bench lock kept every other benchmark off the machine; one database server at a time; `STRICT=1` preflight without warnings; no sleep, wake or thermal limit in `pmset -g log`. The Mac was not idle (load average 4 to 10 from other applications, 14 to 16 GB of swap), and every server was slower than in the morning's round (Valkey `mget16` at 2 cores: 128,550 against 137,736), so compare servers within one table only |
| Build | the `env.txt` of each session names its source; the 4-core one also records the sha256 of both ShardcoreDB binaries. `shardcoredb-base` is `main` at `c56622c` in both, the same binary each time |

Commands per second, **median of the runs with the lowest and the highest run in
brackets**; two servers are ranked only where their runs do not overlap. **†** marks a
server whose memtier used 70% or more of its vCPUs in at least one run (client-bound: a
lower bound for that server).

### 2 cores

| test | after (`shardcoredb`) | before (`shardcoredb-base`) | `valkey-io2` | after / before | ranked | after / Valkey | ranked |
|---|---:|---:|---:|---:|---|---:|---|
| del1 | 316,788 [309,368..329,779] | 287,657 [247,846..291,257] | 131,625 [130,440..133,264] | 1.10 | after | 2.41 | `shardcoredb` |
| del4 | 243,215 [226,908..246,056] | 211,532 [199,393..217,767] | 124,231 [120,763..150,482] | 1.15 | after | 1.96 | `shardcoredb` |
| del16 | 128,524 [126,996..134,408] | 132,763 [121,221..149,848] | 107,949 [91,658..122,269] | 0.97 | no (overlap) | 1.19 | `shardcoredb` |
| exists16 | 138,168 [131,561..147,392] | 133,584 [127,161..146,027] | 132,877 [126,725..136,263] | 1.03 | no (overlap) | 1.04 | no (overlap) |
| mget4 | 212,662 [208,513..215,962] | 191,020 [168,715..214,719] | 139,201 [135,847..145,056] | 1.11 | no (overlap) | 1.53 | `shardcoredb` |
| mget16 | 109,083 [105,942..112,048] | 97,199 [90,384..103,732] | 128,550 [127,944..129,208] | 1.12 | after | 0.85 | **`valkey`** |
| mset4 | 189,449 [189,065..190,848] | no `MSET` | 125,698 [125,342..141,462] |  |  | 1.51 | `shardcoredb` |
| mset16 | 107,921 [105,695..109,905] | no `MSET` | 123,070 [110,460..128,204] |  |  | 0.88 | **`valkey`** |
| del16-tag | 106,084 [94,767..125,007] | 128,582 [119,703..137,509] | 112,631 [45,034..118,594] | 0.83 | no (overlap) | 0.94 | no (overlap) |
| mget16-tag | 116,706 [106,201..118,803] | 85,648 [80,272..107,488] | 125,844 [124,708..134,154] | 1.36 | no (overlap) | 0.93 | **`valkey`** |
| mset16-tag | 100,636 [93,006..103,221] | no `MSET` | 124,478 [83,112..124,891] |  |  | 0.81 | no (overlap) |

### 4 cores

| test | after (`shardcoredb`) | before (`shardcoredb-base`) | `valkey-io3` | after / before | ranked | after / Valkey | ranked |
|---|---:|---:|---:|---:|---|---:|---|
| del1 | 354,020 [343,691..364,808] † | 342,509 [338,143..345,342] † | 252,331 [251,958..256,236] | 1.03 | no (overlap) | 1.40 | `shardcoredb` |
| del4 | 282,652 [271,068..290,182] | 280,268 [273,717..283,882] | 243,844 [237,383..250,199] | 1.01 | no (overlap) | 1.16 | `shardcoredb` |
| del16 | 213,119 [191,319..220,339] | 212,294 [208,627..214,567] | 121,338 [120,813..129,232] | 1.00 | no (overlap) | 1.76 | `shardcoredb` |
| exists16 | 212,912 [206,964..224,983] † | 207,609 [206,301..213,150] † | 236,248 [234,194..238,056] † | 1.03 | no (overlap) | 0.90 | **`valkey`** |
| mget4 | 261,921 [259,863..283,822] † | 259,298 [253,010..265,768] † | 261,480 [255,475..267,031] † | 1.01 | no (overlap) | 1.00 | no (overlap) |
| mget16 | 176,646 [171,443..185,853] † | 143,581 [143,409..151,014] | 217,988 [216,900..220,157] † | 1.23 | after | 0.81 | **`valkey`** |
| mset4 | 262,343 [252,234..285,424] † | no `MSET` | 252,102 [248,414..254,785] † |  |  | 1.04 | no (overlap) |
| mset16 | 174,330 [170,528..190,042] † | no `MSET` | 143,601 [125,471..146,377] |  |  | 1.21 | `shardcoredb` |
| del16-tag | 118,945 [112,319..122,002] | 212,606 [211,273..235,034] | 133,918 [132,684..143,096] | 0.56 | **before** | 0.89 | **`valkey`** |
| mget16-tag | 142,817 [135,823..145,061] | 145,292 [141,470..149,095] | 215,174 [214,442..218,074] † | 0.98 | no (overlap) | 0.66 | **`valkey`** |
| mset16-tag | 128,181 [127,874..132,902] | no `MSET` | 137,533 [136,583..141,261] |  |  | 0.93 | **`valkey`** |

### What the change did and did not do

- **The cost it removed is real but small next to the rest.** A CPU profile of `mget16` at 2
  cores (`perf`, 20 s of a 40 s run, [files](../bench/baselines/2026-12-28-docker-desktop-multikey-shards/README.md#files))
  put 17.7% of the samples of the base build in handling one reply per key
  (`ReplyQueue::complete` 9.5%, the worker loop 8.3%); after the change these two take
  2.0%. The base build also spent 13.9% in `core::fmt` writing the lengths and counts of
  replies; the change writes them with a plain decimal loop (1.5%). The kernel (system
  calls and the network stack) takes 37% of the base build and 40% after the change.
  After the change `Engine::lookup` (finding a key in the shard's index) is the largest
  single function at 21%, against 1.9% in the base build; this round did not find out why
  its share grew that much.
- **`mget16` gains at both core counts: 1.12 times at 2 cores and 1.23 times at 4 cores,
  ranked both times.** It still loses to Valkey: 0.85 at 2 cores and 0.81 at 4 cores, where
  the base build is at 0.76 and 0.66 in the same tables. **Against Valkey, the 2-core gain
  does not hold across sessions:** in the [earlier round](#multi-key-commands-across-shards)
  ShardcoreDB was at 0.87 of Valkey at 2 cores (119,244 against 137,736 commands per second),
  better than the 0.85 after the change here. That round measured `main` at `1c7d3ee`: the same
  multi-key dispatch as the base build, but before the snapshot fix (`b3ee5f0`) changed the
  storage engine and its index. Every server was slower in this session, ShardcoreDB more
  than Valkey: base 97,199 here against 119,244 then
  (-18%), Valkey 128,550 against 137,736 (-7%), after the change 109,083. So at 2 cores the
  1.12 times over the base build is a within-session figure, and this round does not show
  ShardcoreDB closing the gap to Valkey. At 4 cores the two sessions agree better: the earlier
  round had 157,829 against 222,125 (0.71), this one 143,581 (base) and 176,646 (after)
  against 217,988 (0.66 and 0.81). During `mget16` the ShardcoreDB threads ran at 77 to 83%
  of their cores in both builds: they still wait for each other.
- **Checked on 2026-12-29: the 18% between the two sessions is not the snapshot fix, nor any
  other change to the server.** Exact commits were measured again at 2 cores (3 runs per
  server, interleaved, the sha256 of every binary recorded; no row client-bound). On a
  freshly loaded server `1c7d3ee` ran 116,375 to 127,343 `mget16` commands per second and
  `b3ee5f0` 121,438 to 122,483: they overlap. The binary of `1c7d3ee` alone covers both
  levels of the two sessions on a freshly loaded server: 116,375 to 127,343 over six runs
  in one hour, 95,984 to 118,518 over six runs two hours later with a busier host. Valkey's
  runs spanned 126,606 to 140,059 over the same invocations. So the 97,199 of the base
  build is within what this machine does to one binary from one hour to the next, and
  ShardcoreDB's `mget16` moves more with it than Valkey's.
  The sessions also differ in the order of the tests: here `mget16` ran after `del1`, `del4`
  and `del16`, each of which loads 2,400,000 keys and deletes them; in the earlier round it
  ran on a freshly loaded server. After those deletes the index is 3.3 times as large for
  the same keys (per shard 512 segments at 25% load against 256 at 81%, 36.5 against 11.1
  bytes per key), because a segment gave memory back only below a quarter of its capacity.
  (A segment has since been made to shrink below half of its capacity: in the
  [storage microbenchmark](#storage-microbenchmarks) `del_mass`, 500,000 keys left after
  1,200,000 others are deleted take 19.2 index bytes per key instead of 36.5, against 11.1
  fresh. The runs in this section were not repeated with that change.)
  What that costs `mget16` is not settled: for `1c7d3ee`, after the deletes against fresh,
  0.79 (ranked) in the first hour and 0.99 (overlap) in the second; for `main` at `1fd85e7`
  0.94 (overlap). On a freshly loaded server `main` at `1fd85e7` ran 135,458 to 143,126
  against Valkey's 126,606 to 135,223 in one invocation (ranked, 1.03) and 116,280 to
  145,436 against 131,823 to 140,059 in another (overlap). These runs are not committed as
  a baseline.
- **`del1` and `del4` gain 1.10 and 1.15 times at 2 cores (ranked); at 4 cores
  every non-tag test other than `mget16` lands at 1.00 to 1.03 times, inside the noise.** `del16`
  shows no gain at either core count (0.97 and 1.00), and its runs last about 2 s. Several
  4-core rows are limited by the client (†), so they say little about the server.
- **`exists16` still loses to Valkey at 4 cores (0.90)**, as before the change; `mget4` ties.
- **New `MSET`** (`mset<N>`: N random keys without a hash tag, so like `mget<N>` nearly every
  command crosses shards; `MSET` is split by shard, only `MSETNX` needs one shard): ahead of Valkey at 4 keys on 2 cores (1.51) and at 16 keys on 4 cores
  (1.21); behind at 16 keys on 2 cores (0.88); a tie at 4 keys on 4 cores (1.04, overlap).
- **Hash tags are no gain here, and `del16-tag` is a loss: 0.56 times the base build at 4
  cores (ranked), 0.83 at 2 cores (overlap).** One tag for every key sends the whole load to
  one shard: during `mget16-tag` at 4 cores one thread ran at 98% and the other three at 36
  to 45% (`threads.csv`), and `mget16-tag` falls to 0.66 of Valkey. The base build, which has
  no hash tags, spreads the same keys over every shard. Hash tags remove the crossing, not
  the work; they pay off when many tags spread over the shards, which these variants do not
  test.
- Not measured: many tags spread over the shards, pipelines deeper than 1, `MSETNX`, latency
  at a fixed rate.

### Reproducing these results

The exact commands, the base commit and the machine conditions are in the
[README of the results](../bench/baselines/2026-12-28-docker-desktop-multikey-shards/README.md).
The full tables, with latency, memory and the CPU of every server thread, come from the
committed files:

```sh
python3 bench/compare.py --threads bench/baselines/2026-12-28-docker-desktop-multikey-shards/multikey-*/
```

## The io_uring network path, 2026-12-29

**What this is:** where ShardcoreDB's server spends its time on `get`, what was changed in the
io_uring network path because of it, and the throughput and CPU per request before and after
the change, against Valkey 9.2.2. **These are laptop VM figures**, measured as in
[Other workloads](#other-workloads-2026-12-28) (same laptop, same VM, `hw` profile, 6 memtier
threads × 25 connections, 3 runs per server interleaved, 30 s per test, `STRICT=1`
preflight, one database server at a time, `caffeinate -s -i`; `pmset -g log` showed no sleep
in the range of any invocation, but the 1-core and churn invocations of the morning ran in
a maintenance wake, see the [README](../bench/baselines/2026-12-29-docker-desktop-io/README.md)). Each invocation ran three servers interleaved: this branch
(`shardcoredb`), `main` built by the harness's `shardcoredb-base` target, and Valkey at its
best `io-threads` for the core count.

### What the network path already had

Before this round, the server already used multishot accept, multishot receive into a
provided buffer ring, one send per connection per loop iteration with all its ready replies,
one `io_uring_enter` per iteration for every submission and the wait,
`IORING_SETUP_SINGLE_ISSUER` with `COOP_TASKRUN` and `TASKRUN_FLAG`, and an eventfd read in
the ring for wake-ups from other threads ([Network I/O](architecture.md#network-io-io_uring)).
Most of the ideas this round set out to try were already in place.

### Where the time goes

`perf record -g` (CPU clock; the VM has no hardware counters) of the server on 2 cores under
`get` with 150 connections, 10 s in the middle of a 25 s load, with `main` and this branch alike:

| Share of the server's samples | pipeline 1 | pipeline 16 |
|---|---:|---:|
| Kernel | 86% | 50% |
| User space (parsing, the store, building replies) | 13% | 47% |
| `send` (`io_send` → `tcp_sendmsg`), inclusive | 65% | 24% |
| … of it, loopback delivery to the client (`net_rx_action` softirq) | 36% | |
| … of it, waking the client (`__wake_up_sync_key`) | about 10% | |
| `recv` (`io_recv` → `tcp_recvmsg`) | 15% | 7% |
| Idle (`do_idle`) | | 14 to 16% |
| Looking up the socket's file (`fget` / `fput`) | 0.6% | |
| Formatting reply lengths through `core::fmt` | 3.3% | 15% |
| RESP parsing | 2.5% | |
| Expiry sweep | 2% | |

- **At pipeline 1 the request is a TCP send on loopback.** Two thirds of the server's time is
  the send of one small reply, and over half of that is the kernel delivering the packet to
  the client's socket and waking the client, on the server's core: loopback runs the
  receiver's network stack in the sender's context. One send per reply is the minimum when
  the client waits for each reply; io_uring options do not change the TCP work.
- **At pipeline 16 user space is half the time** and the server is idle 14 to 16% of the
  time while memtier uses about 40% of its vCPUs, so neither side is saturated; what limits
  that cell was not found.
- **The profile overstated `core::fmt`.** On macOS a microbenchmark of the reply encoder took
  about 18 ns per 32-byte bulk string through `core::fmt` and about 10 ns with the digits
  written by hand: about 1% of a request's CPU at pipeline 16, not 15%. The same change was
  merged with the multi-key work (#41) and is in `main` now.

### What changed

- **Deferred task running** (`IORING_SETUP_DEFER_TASKRUN`, Linux 6.1): the kernel queues the
  ring's completion work for the thread that owns it and runs it in one batch when that
  thread enters the kernel to wait, instead of interrupting it while it works in user space.
  It is what the io_uring documentation recommends for a server with one thread per ring
  ([io_uring_setup(2)](https://man7.org/linux/man-pages/man2/io_uring_setup.2.html),
  [io_uring and networking in 2023](https://github.com/axboe/liburing/wiki/io_uring-and-networking-in-2023)).
  On Linux 6.0, where ring setup refuses the flag with `EINVAL`, the server falls back to
  `COOP_TASKRUN` as before, so the kernel requirement stays 6.0. `INFO server` reports which
  one the threads got (`io_uring_task_run`).

### Tried and not kept

Each was tried on 2 cores, `get`, one or three runs, against the same build without it:

| Idea | Result on this machine | Why it was left out |
|---|---|---|
| `IORING_SETUP_SQPOLL` | 238,000 requests/s at pipeline 1 (−28%), 1.30 M against 2.01 M at pipeline 16 (−35%) | the kernel's polling thread of each ring competes with the server's threads for the same 2 cores |
| Registered (fixed) files for the sockets | not built: the file lookups it saves are 0.6% of the server's time | a socket removed from the fixed table is released only when the requests issued before its removal complete, so a send stuck on a client that does not read would keep closed sockets open |
| Registered (fixed) buffers | not applicable | a plain `send` cannot use them (only zero-copy send can), and receives already use the provided buffer ring |
| Polling the ring for 50 µs before sleeping | 1.96 M against 2.01 M at pipeline 16 | no gain |
| Sending early, every 32 queued replies, instead of once per loop iteration | 1.46 M against 2.01 M at pipeline 16 (−27%) | more, smaller sends |
| `COOP_TASKRUN` instead of deferred task running, 3 interleaved runs | 1.63, 1.90, 1.79 M against 1.80, 2.00, 1.98 M at pipeline 16 | the deferred mode was ahead in every pair |

Batching the replies of one connection into one send and one submission per loop iteration
were already in `main`; nothing further was found to remove there.

### Before and after

Median of 3 runs, lowest and highest run in brackets. **†**: memtier used 70% or more of its
vCPUs in at least one run of that server (**client-bound**, a lower bound). The CPU per
request is the server's CPU time divided by the requests it served (the median of the
runs).

Against `main` at `c56622c`, which still formatted reply lengths through `core::fmt` (the
branch's build had them written by hand, see below):

| cores | pipeline | test | this branch ops/s | `main` ops/s | change | Valkey ops/s | µs of server CPU per request: branch / `main` / Valkey |
|---:|---:|---|---:|---:|---:|---:|---|
| 1 | 1 | get | 189,604 [181,977..190,409] | 183,034 [181,248..187,107] | +3.6% | 129,177 [126,130..132,084] | 5.22 / 5.41 / 7.66 |
| 1 | 1 | mixed | 189,517 [188,254..191,104] | 185,300 [183,314..185,534] | +2.3% | 130,337 [129,327..133,367] | 5.22 / 5.34 / 7.52 |
| 1 | 1 | set | 188,852 [186,347..191,426] | 183,144 [180,529..193,032] | +3.1% | 120,097 [118,170..122,320] | 5.24 / 5.41 / 8.24 |
| 1 | 16 | get | 1,279,697 [1,276,963..1,286,983] | 1,211,414 [1,202,014..1,220,102] | +5.6% | 1,179,879 [1,173,462..1,197,424] | 0.77 / 0.82 / 0.84 |
| 1 | 16 | mixed | 1,252,406 [1,249,196..1,258,873] | 1,239,957 [1,216,309..1,250,014] | +1.0% | 1,107,136 [1,099,682..1,110,148] | 0.79 / 0.80 / 0.89 |
| 1 | 16 | set | 1,239,792 [1,213,023..1,263,503] | 1,159,940 [1,146,544..1,210,851] | +6.9% | 742,078 [741,033..745,478] | 0.80 / 0.85 / 1.33 |
| 2 | 1 | get | 323,977 [247,575..326,186] † | 326,961 [314,234..331,141] † | -0.9% | 129,478 [120,525..140,774] | 5.90 / 5.90 / 15.29 |
| 2 | 1 | mixed | 313,198 [292,860..326,863] † | 305,496 [300,925..334,008] † | +2.5% | 141,835 [140,192..144,969] | 5.97 / 6.19 / 13.96 |
| 2 | 1 | set | 317,241 [293,277..322,186] † | 323,003 [322,772..329,958] † | -1.8% | 134,410 [118,467..144,651] | 5.93 / 5.95 / 14.73 |
| 2 | 16 | get | 1,806,787 [1,497,945..1,865,484] | 1,790,534 [1,709,085..1,842,204] | +0.9% | 1,727,679 [1,514,393..1,730,184] | 0.93 / 0.93 / 1.15 |
| 2 | 16 | mixed | 1,841,324 [1,819,995..1,956,281] | 1,867,952 [1,559,749..1,952,402] | -1.4% | 1,622,080 [1,617,158..1,698,375] | 0.91 / 0.89 / 1.22 |
| 2 | 16 | set | 1,741,965 [1,674,251..1,905,326] | 1,815,049 [1,571,410..1,858,122] | -4.0% | 1,125,056 [1,021,645..1,263,947] | 0.97 / 0.92 / 1.76 |
| 2 | 1 | get, reconnect every 4 requests | 170,422 [169,381..198,416] † | 174,691 [161,806..193,275] † | -2.4% | 98,574 [74,878..112,605] | 9.80 / 9.96 / 18.87 |

Against `main` at `c471d1c`, which writes reply lengths by hand: deferred task running alone.
`io-1c-p16-b` repeats the 1-core `get` at pipeline 16:

| cores | pipeline | test | this branch ops/s | `main` ops/s | change | Valkey ops/s | µs of server CPU per request: branch / `main` / Valkey |
|---:|---:|---|---:|---:|---:|---:|---|
| 1 | 16 | get | 1,419,478 [1,412,533..1,422,927] | 1,389,441 [1,379,325..1,400,450] | +2.2% | 1,266,549 [1,265,802..1,272,630] | 0.70 / 0.71 / 0.78 |
| 4 | 1 | get | 364,578 [363,834..364,982] † | 361,646 [354,784..363,268] † | +0.8% | 282,166 [279,881..285,553] † | 9.19 / 9.33 / 10.56 |
| 4 | 1 | mixed | 359,798 [356,860..361,820] † | 355,165 [354,762..356,266] † | +1.3% | 282,457 [282,039..283,334] † | 9.20 / 9.40 / 10.59 |
| 4 | 1 | set | 356,491 [355,211..358,624] † | 354,479 [345,353..358,443] † | +0.6% | 278,237 [277,035..280,541] † | 9.40 / 9.47 / 10.71 |
| 4 | 16 | get | 2,830,862 [2,787,816..2,952,512] † | 2,757,682 [2,748,575..2,784,814] † | +2.7% | 2,856,661 [2,754,321..2,879,676] † | 1.07 / 1.05 / 1.05 |
| 4 | 16 | mixed | 2,789,158 [2,635,841..2,826,269] † | 2,632,188 [2,606,857..2,718,550] † | +6.0% | 2,545,065 [2,369,246..2,555,082] † | 1.12 / 1.11 / 1.17 |
| 4 | 16 | set | 2,561,943 [2,511,513..2,610,418] † | 2,492,685 [2,478,260..2,585,663] † | +2.8% | 1,365,670 [1,359,155..1,366,328] | 1.14 / 1.11 / 2.19 |
| 2 | 1 | get, 1,002 connections | 327,226 [325,812..330,996] † | 327,115 [326,996..328,450] † | +0.0% | 148,313 [147,998..148,392] | 6.02 / 6.02 / 13.42 |

- **The gain is small, and only clear on 1 core.** At pipeline 16, `get` gains 6% and `set`
  7% with the runs of the two builds not overlapping; `mixed` gains 1%, within the noise. At
  pipeline 1 the gain is 2 to 4%, with the runs overlapping except for `mixed`. The CPU per
  request falls by the same amount (5.41 to 5.22 µs for `get` at pipeline 1, 0.82 to 0.77 µs
  at pipeline 16). About 1% of it is the reply lengths, which `main` has now.
- **On 2 cores there is no measurable change.** Every 2-core cell is within the spread of the
  runs, from −4% (`set`, pipeline 16, runs overlapping) to +2.5%. At pipeline 1 memtier is
  the limit (72 to 75% of its vCPUs), so a gain there would be hidden; the CPU per request at
  pipeline 1 is the same, 5.9 µs.
- **On 4 cores memtier is the limit in every cell** (80 to 94% of its 4 vCPUs), for
  ShardcoreDB and for Valkey alike, so these rows show no more than that nothing got worse.
  The branch is 1% ahead at pipeline 1 and 3 to 6% ahead at pipeline 16, but its CPU per
  request is the same or slightly higher (1.07 against 1.05 µs for `get`), so this round claims no gain on 4 cores.
- **Against the newer `main`, deferred task running alone gives 2%** on 1 core, `get`,
  pipeline 16 (1.42 M against 1.39 M, runs not overlapping; 0.70 against 0.71 µs per
  request). All three servers are faster in it than in the first table (Valkey by 7%): the
  first 1-core invocations ran while the Mac was in a maintenance wake with the display off,
  just after it had woken from sleep; why that makes a difference was not looked into.
- **1,002 connections are unchanged**: 327,226 against 327,115 requests/s, 6.02 µs per request
  for both, client-bound (memtier at 74 to 75%); Valkey 148,313. p99 5.9 against 5.8 ms
  (Valkey 7.8 ms).
- Churn (connections closed and opened again every 4 requests) is client-bound for both
  builds (memtier at 77 to 82%), and unchanged (−2.4%, runs overlapping). Its level is lower
  than on [2026-12-28](#many-connections-and-connection-churn) (220,000) for both builds
  and for Valkey: the Mac was busier (macOS load average up to 20 during the invocation).
- Against Valkey nothing changes in kind. ShardcoreDB uses 1.5 times (1 core) and 2.6 times
  (2 cores, ShardcoreDB client-bound) less CPU per request at pipeline 1, and 1.1 to 1.8
  times less on 1 and 2 cores at pipeline 16; on 4 cores at pipeline 16, `get` needs the same CPU per
  request as Valkey (1.07 against 1.05 µs).
- The CPU per request at pipeline 1 grows with the cores: 5.2 µs on 1 core, 5.9 µs on 2 and
  9.2 µs on 4. With more shards more requests go to a shard on another thread (3 in 4 on 4
  cores), which costs a hop and a wake-up; this round did not measure how the 9.2 µs split.

**Which `main` the "before" is.** The 1-core, 2-core and churn invocations measured this
branch against `main` at `c56622c` (its crates are those of `83d3e5b`), which did not yet
write reply lengths by hand; that change reached `main` with #41 while this round ran, and
this branch now sits on `c471d1c`, which has it. So those "before" figures lack a change of about 1% that the "after" figures have (the 2-core
invocations ran a build of this branch that also reserved space before each length, about
1 ns per reply, removed afterwards). The 4-core, connection and `1c-p16-b` invocations
measured against `c471d1c`, so they show deferred task running alone. Each `env.txt` names the
source and the sha256 of both binaries.

### Reproducing these results

The exact commands, in the order they ran, and the conditions of each invocation are in the
[README](../bench/baselines/2026-12-29-docker-desktop-io/README.md) of
`bench/baselines/2026-12-29-docker-desktop-io/`. The tables come from:

```sh
for d in bench/baselines/2026-12-29-docker-desktop-io/*/; do python3 bench/compare.py --threads "$d"; done
```

(one directory at a time: `1c-p16` and `1c-p16-b` are the same cell against different
builds of `main`, and `compare.py` would merge them). How the profile was taken, and the
`perf report` output behind its table, are in
[`profile.md`](../bench/baselines/2026-12-29-docker-desktop-io/profile.md).

## Faster index lookups, 2026-12-28

**What this is:** where a lookup of the storage engine spends its time, a change meant to
shorten it, and that change measured before and after: with the storage microbenchmarks at
10,000,000 keys, and with the server against Valkey 9.2.2 on 2 and 4 cores. **These are
laptop figures** (the Docker Desktop Linux VM and macOS on the Apple M1 Pro of the earlier
sections); nothing here is a result on real Linux hardware or on more than 4 server cores.
Raw data and the exact commands are in
[`bench/baselines/2026-12-28-docker-desktop-index/`](../bench/baselines/2026-12-28-docker-desktop-index/README.md).
The design is described in
[Lookups and prefetching](architecture.md#lookups-and-prefetching).

### Where a lookup spends its time

perf in the VM (a software clock at 9,999 Hz, as the VM has no hardware counters), 25 s of
`get_hit` at 10,000,000 keys on `main`, 244,000 samples:

| Where | Share of the samples |
|---|---:|
| first read of the item in the log (its flags byte) | about 42% |
| the control word of the home group (7-bit tags) | about 13% |
| the slot word whose tag matched (item reference and 24 hash bits) | about 13% |
| hashing the key (xxh3) | about 3% |
| comparing the key (`memcmp`) | about 1% |
| the rest: parsing the item, the deadline, the benchmark loop | about 28% |

The samples gather on the instructions that wait for a load, so these are three cache
misses, one after the other, each needing the one before: the control word, then the slot
word it points into, then the item. Bounds checks do not show. The first two are the
index, the third is the log; fingerprints already keep a lookup from reading the wrong
item (a miss reads only the control word, which is why `get_miss` costs a quarter of
`get_hit`). A sampling profile on macOS (Instruments, Time Profiler) gave too few samples
at the instruction level to say more and is not used.

### What was changed

- **Prefetch hints for batches**: before the requests of a pipeline, or a batch of
  operations from another thread, are executed, the server starts loading the control word
  and the slot words of the home group of every key (both follow from the hash), then the
  item of every key, 16 requests at a time. The misses of the 16 requests overlap.
- **Tried and not kept: one cache line per group** (MICA, CLHT, Dash), so that a hit reads
  one line of the index instead of two. Measured below as variant A.

### Storage microbenchmarks

The benchmarks of [2026-12-24](#storage-microbenchmarks), plus `get_hit_batch16`: `get` of
loaded keys 16 at a time, with both prefetch hints for all 16 keys first, as the server
handles a pipeline of 16; time per key. Three versions, built from the same commit of
`main` (`9a944f8`; the storage crate has not changed since `b3ee5f0`):

| Version | |
|---|---|
| before | `main` |
| A | one cache line per index group (7 slots and the control word), and the prefetch hints |
| B | the index layout of `main`, and the prefetch hints: **what this change ships** |

Two sessions, each with 3 runs per version and system, interleaved (Linux before, A, B,
then macOS before, A, B, then run 2, ...): session 1 measured before and A, session 2
before, A and B. The VM runs are pinned to one vCPU. Median of the three runs' medians, ns
per operation, lowest and highest run in brackets:

Session 2 (2026-12-28, 20:20 to 20:42, macOS load average 3 to 7):

| benchmark | VM before | VM A | VM B | macOS before | macOS A | macOS B |
|---|---:|---:|---:|---:|---:|---:|
| `get_hit` | 305.1 [290.9..305.1] | 247.8 [243.9..251.3] | 318.6 [305.7..329.0] | 208.1 [194.9..215.1] | 166.5 [161.0..170.0] | 209.3 [198.8..211.8] |
| `get_hit_batch16` | | 137.8 [137.7..142.2] | **159.9** [158.5..160.2] | | 101.7 [101.2..102.2] | **112.2** [107.2..113.0] |
| `get_miss` | 78.7 [78.2..85.3] | 127.4 [126.5..128.3] | 73.8 [71.8..77.1] | 58.0 [56.5..61.2] | 114.8 [108.6..117.1] | 61.2 [54.1..63.4] |
| `set_same_size` | 396.9 [385.7..403.6] | 275.8 [271.1..278.8] | 426.2 [424.7..430.2] | 276.0 [257.1..276.9] | 285.2 [274.1..609.7] | 275.4 [266.4..308.6] |
| `insert` | 205.4 [195.6..210.1] | 269.4 [269.1..274.6] | 197.6 [192.6..200.0] | 129.9 [124.5..132.7] | 207.5 [203.5..210.8] | 127.0 [123.4..134.1] |

Session 1 (2026-12-28, 19:43 to 19:57, macOS load average 2 to 4):

| benchmark | VM before | VM A | macOS before | macOS A |
|---|---:|---:|---:|---:|
| `get_hit` | 262.3 [257.5..271.1] | 227.7 [223.5..234.8] | 192.5 [186.3..192.7] | 163.1 [157.7..163.6] |
| `get_hit_batch16` | | 132.0 [130.8..140.8] | | **94.0** [90.4..94.1] |
| `get_miss` | 66.0 [64.4..70.1] | 117.8 [116.1..118.4] | 51.0 [49.1..52.5] | 106.1 [105.6..107.6] |
| `set_same_size` | 328.4 [327.0..335.1] | 256.3 [251.5..257.2] | 242.9 [238.6..244.7] | 268.9 [259.2..273.1] |
| `insert` | 169.9 [168.3..170.0] | 235.7 [234.6..236.6] | 115.7 [112.8..115.8] | 192.1 [191.7..192.9] |

`before` has no `get_hit_batch16`: without the hints, a batch of gets is 16 `get_hit`s.

Memory per key after the load, engine accounting: before and B 75.02 B (index 10.94), A
75.44 B (index 11.37); process RSS in the VM 77.16 B (before) and 77.38 to 77.40 B (A).

What the figures say:

- **The 100 ns target is met only by batched lookups on macOS with variant A** (94.0 ns in
  session 1, 101.7 in session 2), **and by no version in the VM** (132 to 160 ns). A single
  lookup does not come near it: 163 to 319 ns. Three dependent misses into a store of
  750 MB cannot be made much shorter one at a time; what prefetching buys is overlap.
- **B, what ships, halves a batched lookup** against 16 single ones: 305 → 160 ns in the
  VM, 208 → 112 ns on macOS. It leaves everything else as it was: `get_miss`, `insert` and
  `set_same_size` on macOS are within the spread of `main`. In the VM `get_hit` is 4% and
  `set_same_size` 7% slower than `main` in this session, with ranges that do not or barely
  overlap; the code those two run is the same as on `main` (B adds functions, it changes
  none on these paths), so this is either noise or a change of code placement, and it is
  reported as a loss.
- **A** makes a single hit 13 to 20% faster and a batched one 9 to 14% faster than B, but a
  lookup of a missing key 1.6 to 2.1 times slower and an insert 31 to 66% slower: with one
  line per group the control words, which `main` keeps together in 1/9 of the index
  (about 12 MB here), are spread over all 110 MB of it, and a miss or the probe of an
  insert no longer finds them in the M1 Pro's caches. That is why A was not kept.
- The two sessions differ by up to 15% for the same binary (`get_hit` before: 262 and
  305 ns in the VM): the second ran with more other work on the laptop. Compare versions
  within a session only.

### Throughput against Valkey

The harness's `hw` profile as on [2026-12-23](#setup), with these differences: 3 runs of
20 s per test after a 5 s warm-up (not 5 of 60 s), only `get` and `mixed`, and the base
build as a target of its own (`shardcoredb-base`, built from `main`), so that before and
after are interleaved in one invocation: run 1 measures this change, `main` and Valkey,
each in a fresh server with its own load of 1,000,000 keys, then run 2, and so on. Valkey
runs at the `io-threads` value that was fastest at that core count on 2026-12-23 (2 on 2
cores, 3 on 4). Session: 2026-12-29, 02:33 to 03:10, macOS load average 3.7 to 9, no other
container running, no sleep.

ops/s, median of 3 runs with the lowest and highest in brackets. † = client-bound (memtier
at 70% or more of its vCPUs in at least one run). "ranked" says whether the runs of this
change and of `main` do not overlap.

| cores | pipeline | test | ShardcoreDB `main` | ShardcoreDB, this change | this change / `main` | Valkey | ranked |
|---:|---:|---|---:|---:|---:|---:|---|
| 2 | 1 | `get` | 316,762 [313,797..329,005] † | 327,393 [325,525..327,745] † | 1.03 | 150,766 [150,173..151,412] (`valkey-io2`) | no (runs overlap) |
| 2 | 1 | `mixed` | 315,123 [313,452..317,116] † | 324,512 [323,679..326,561] † | 1.03 | 150,954 [147,858..151,063] (`valkey-io2`) | yes |
| 2 | 16 | `get` | 1,919,569 [1,852,677..1,958,152] | 2,693,159 [2,574,841..2,710,970] | 1.40 | 1,685,661 [1,675,956..1,699,849] (`valkey-io2`) | yes |
| 2 | 16 | `mixed` | 1,858,089 [1,812,323..1,864,427] | 2,596,516 [2,594,998..2,599,575] | 1.40 | 1,640,848 [1,629,064..1,660,824] (`valkey-io2`) | yes |
| 4 | 1 | `get` | 336,605 [330,577..339,486] † | 346,377 [331,882..355,995] † | 1.03 | 259,220 [258,545..259,752] † (`valkey-io3`) | no (runs overlap) |
| 4 | 1 | `mixed` | 333,619 [329,283..336,155] † | 342,037 [341,587..347,225] † | 1.03 | 252,457 [252,267..261,711] † (`valkey-io3`) | yes |
| 4 | 16 | `get` | 2,640,334 [2,640,157..2,662,007] † | 2,878,504 [2,782,024..2,930,155] † | 1.09 | 2,632,575 [2,619,747..2,694,002] † (`valkey-io3`) | yes |
| 4 | 16 | `mixed` | 2,453,936 [2,438,795..2,489,279] † | 2,663,132 [2,634,483..2,693,099] † | 1.09 | 2,292,070 [2,258,442..2,326,538] † (`valkey-io3`) | yes |

What the figures say:

- **Pipeline 16 on 2 cores: 1.40 times `main`** for `get` and for `mixed`, and neither row
  is client-bound (memtier at up to 60%). Against Valkey at the same core count this
  change moves ShardcoreDB from 1.14 to 1.60 times Valkey's `get` throughput in this
  session.
- **Pipeline 16 on 4 cores: 1.09 times `main`**, ranked, but every row is client-bound
  (memtier at 80 to 86% of its 4 vCPUs): the server could do more than this shows, so the
  gain is a lower bound, and the order against Valkey is the order in which memtier gets
  requests through.
- **Pipeline 1: 1.03 times `main`** on 2 and 4 cores, client-bound in every row; ranked for
  `mixed`, not for `get`. A connection then sends one request at a time, so the look-ahead
  of a pipeline does nothing; what is left is the prefetch of the batches that threads
  send each other (half the keys on 2 cores, three quarters on 4 are another thread's).

## Hot keys, 2026-12-29

**What this is:** reads of the most read keys answered from read-only copies on every thread
([how it works](architecture.md#hot-keys)), against the same server without copies and
against Valkey, on uniform keys, on keys from a Zipf distribution and on one key that every
request goes to. Three servers interleaved in every invocation: `shardcoredb` (with hot
keys), `shardcoredb-base` (`main` without them) and Valkey 9.2.2. **These are laptop VM
figures**, from the same laptop and VM as [Other workloads](#other-workloads-2026-12-28);
nothing here says anything about more than 4 cores or about real Linux hardware. The
figures before this change, without a base build in the same session, are in
[Skewed and hot keys](#skewed-and-hot-keys).

| | |
|---|---|
| Server | 2 cores (vCPUs `0-1`) and 4 cores (vCPUs `0-3`); ShardcoreDB with one thread per core and hot keys at their defaults; Valkey with `io-threads` 2 and 3, persistence off |
| Load generator | memtier 2.6.2 on the other vCPUs, 6 threads × 25 connections = 150, **pipeline 1**, every connection with a random key sequence of its own (`hw` profile), loopback |
| Tests | `get` and `mixed` (1 `SET` to 10 `GET`) on 1,000,000 keys drawn uniformly; `get-zipf-e1.5` (the hottest key takes about 38% of the requests); `get-hot` and `mixed-hot`: every request to one key. Keys of 16 bytes, values of 32 |
| Runs | 3 per server and test, servers interleaved, each in a fresh server with its own load; 30 s per test |
| Machine | 2 cores on 2026-12-29 from 08:59 to 09:26, 4 cores from 09:26 to 09:53. The bench lock kept every other benchmark off the machine; one database server at a time; `STRICT=1` preflight without warnings; no sleep or wake in `pmset -g log`. The Mac was not idle (load average 3 to 8 from other applications, 6 to 7 GB of swap), so compare servers within one table only |
| Build | `shardcoredb`: this change on `main` at `c471d1c` (source `de1f891`); `shardcoredb-base`: `main` at `c471d1c`. `env.txt` records the sha256 of both binaries. `main` moved after these runs (snapshot file format, io_uring file jobs and deferred task running, prefetch hints for index lookups, the replication crate); the hot-key code is the same |

Commands per second, **median of the runs with the lowest and the highest run in
brackets**; two servers are ranked only where their runs do not overlap. **†** marks a
server whose memtier used 70% or more of its vCPUs in at least one run (client-bound: a
lower bound for that server).

### 2 cores, pipeline 1

| test | after (`shardcoredb`) | before (`shardcoredb-base`) | `valkey-io2` | after / before | ranked | after / Valkey | ranked |
|---|---:|---:|---:|---:|---|---:|---|
| get, uniform | 344,813 [343,761..345,387] † | 341,661 [340,486..343,685] † | 154,708 [153,825..155,550] | 1.01 | after | 2.23 | `shardcoredb` |
| mixed, uniform | 341,255 [337,981..344,612] † | 343,508 [340,689..344,220] † | 154,883 [153,421..155,430] | 0.99 | no (overlap) | 2.20 | `shardcoredb` |
| get, Zipf 1.5 | 390,548 [389,580..391,708] † | 364,650 [358,756..371,381] † | 153,391 [152,572..156,093] | 1.07 | after | 2.55 | `shardcoredb` |
| get, one hot key | 409,304 [408,922..410,516] † | 315,734 [308,716..345,699] † | 156,214 [155,346..156,315] | 1.30 | after | 2.62 | `shardcoredb` |
| mixed, one hot key | 315,612 [314,197..329,935] | 319,703 [319,488..321,939] | 155,156 [153,766..155,579] | 0.99 | no (overlap) | 2.03 | `shardcoredb` |

### 4 cores, pipeline 1

| test | after (`shardcoredb`) | before (`shardcoredb-base`) | `valkey-io3` | after / before | ranked | after / Valkey | ranked |
|---|---:|---:|---:|---:|---|---:|---|
| get, uniform | 360,025 [358,075..361,478] † | 357,982 [355,711..358,610] † | 280,911 [279,056..282,726] † | 1.01 | no (overlap) | 1.28 | `shardcoredb` |
| mixed, uniform | 357,060 [356,025..357,590] † | 357,104 [356,670..357,205] † | 281,266 [279,887..282,248] † | 1.00 | no (overlap) | 1.27 | `shardcoredb` |
| get, Zipf 1.5 | 420,834 [419,172..422,055] † | 364,230 [362,727..370,830] † | 278,468 [277,232..280,782] † | 1.16 | after | 1.51 | `shardcoredb` |
| get, one hot key | 431,913 [422,507..432,958] † | 387,049 [380,374..388,260] † | 280,867 [280,391..280,927] † | 1.12 | after | 1.54 | `shardcoredb` |
| mixed, one hot key | 384,695 [372,237..387,830] † | 384,449 [376,367..387,980] † | 279,210 [278,346..280,367] † | 1.00 | no (overlap) | 1.38 | `shardcoredb` |

### Pipeline 16

Measured after the change was merged, in a later session on the same laptop and VM, with
the same tests and connections at **pipeline 16**. `shardcoredb` is `main` at `7c06ab6`
(hot keys merged), `shardcoredb-base` is `main` at `1ef6674`, just before the merge;
`env.txt` records the sha256 of both binaries. The Mac was busier than for pipeline 1 (load
average 6 to 12 during the runs, 26 just before the first one, 7 to 12 GB of swap); the
VM's preflight gave no warning. Compare servers within one table only, and not with the
pipeline-1 tables. Times and conditions are in the
[README of the results](../bench/baselines/2026-12-29-docker-desktop-hotkeys/README.md#pipeline-16-and-get-hot-at-4-cores-with-60-connections).

#### 2 cores, pipeline 16

| test | after (`shardcoredb`) | before (`shardcoredb-base`) | `valkey-io2` | after / before | ranked | after / Valkey | ranked |
|---|---:|---:|---:|---:|---|---:|---|
| get, uniform | 2,696,917 [2,694,535..2,716,536] | 2,739,072 [2,724,095..2,755,823] | 1,763,952 [1,763,583..1,765,159] | 0.98 | **before** | 1.53 | `shardcoredb` |
| mixed, uniform | 2,647,241 [2,647,202..2,671,285] | 2,691,244 [2,682,149..2,710,901] | 1,708,021 [1,707,181..1,725,075] | 0.98 | **before** | 1.55 | `shardcoredb` |
| get, Zipf 1.5 | 3,906,826 [3,829,015..3,919,225] † | 3,262,518 [3,214,834..3,308,596] † | 1,771,643 [1,763,986..1,786,012] | 1.20 | after | 2.21 | `shardcoredb` |
| get, one hot key | 4,318,044 [4,263,243..4,325,492] † | 3,420,414 [3,376,549..3,442,736] † | 1,775,726 [1,754,284..1,789,046] | 1.26 | after | 2.43 | `shardcoredb` |
| mixed, one hot key | 3,213,226 [3,177,538..3,322,059] † | 3,346,782 [3,315,254..3,422,795] † | 1,727,581 [1,724,803..1,740,680] | 0.96 | no (overlap) | 1.86 | `shardcoredb` |

#### 4 cores, pipeline 16

| test | after (`shardcoredb`) | before (`shardcoredb-base`) | `valkey-io3` | after / before | ranked | after / Valkey | ranked |
|---|---:|---:|---:|---:|---|---:|---|
| get, uniform | 3,032,060 [2,972,127..3,058,968] † | 3,049,022 [2,943,670..3,106,986] † | 2,870,891 [2,826,612..2,886,084] † | 0.99 | no (overlap) | 1.06 | `shardcoredb` |
| mixed, uniform | 2,970,588 [2,824,673..2,983,220] † | 2,902,275 [2,868,005..2,932,402] † | 2,512,441 [2,503,277..2,547,663] † | 1.02 | no (overlap) | 1.18 | `shardcoredb` |
| get, Zipf 1.5 | 3,414,164 [3,308,376..3,430,554] † | 3,176,098 [3,142,171..3,208,666] † | 2,901,796 [2,841,940..2,908,973] † | 1.07 | after | 1.18 | `shardcoredb` |
| get, one hot key | 4,071,163 [4,055,418..4,092,848] † | 3,644,908 [3,643,677..3,647,658] † | 2,972,562 [2,907,851..3,032,281] † | 1.12 | after | 1.37 | `shardcoredb` |
| mixed, one hot key | 3,325,993 [3,315,639..3,344,542] † | 3,402,210 [3,399,097..3,471,749] † | 2,735,872 [2,704,489..2,754,810] † | 0.98 | **before** | 1.22 | `shardcoredb` |

#### Tail latency of `get-hot` at 4 cores

Latency in ms, median of the runs with the lowest and the highest run in brackets; memtier
CPU is the share of its vCPUs it used.

| cell | server | ops/s | p50 | p99 | p99.9 | memtier CPU |
|---|---|---:|---:|---:|---:|---:|
| pipeline 1, 150 connections | `shardcoredb` | 431,913 | 0.175 | 4.447 | 13.3 | 98% |
| | `shardcoredb-base` | 387,049 | 0.271 | 1.951 | 4.0 | 95% |
| pipeline 1, 60 connections | `shardcoredb` | 385,004 | 0.087 [0.087..0.087] | 1.203 [1.151..1.255] | 2.679 [2.591..2.767] | 96% |
| | `shardcoredb-base` | 319,533 | 0.163 [0.159..0.167] | 0.623 [0.599..0.647] | 1.063 [0.999..1.127] | 87% |
| pipeline 16, 150 connections | `shardcoredb` | 4,071,163 | 0.383 [0.383..0.391] | 12.543 [12.415..12.671] | 13.823 [13.759..13.887] | 99% |
| | `shardcoredb-base` | 3,644,908 | 0.583 [0.583..0.607] | 2.351 [2.159..2.447] | 4.127 [3.951..4.799] | 94% |

The first two rows are from the pipeline-1 session above (base `c471d1c`), the others from
the later session (base `1ef6674`). The 60-connection rows are one invocation of 2 runs per
server (`hotkeys-4c-p1-60conns/`), made to see whether the higher p99 of hot keys is
queueing in the load generator.

### What hot keys did and did not do

- **Pipeline 1, one hot key: 1.30 times the build without copies at 2 cores and 1.12 times at 4 cores,
  ranked both times.** Without copies, the owning thread works at 99% (2 cores) or 95%
  (4 cores) of its core while the others wait for it (76%, and 74 to 82%); with copies
  every thread answers the key itself and all run at 87 to 99% (`threads.csv`).
- **Pipeline 1, Zipf 1.5: 1.07 times at 2 cores and 1.16 times at 4 cores, ranked**: the hottest keys
  are copied, the rest is as before.
- **No measurable cost on uniform keys at pipeline 1**: `get` and `mixed` are at 0.99 to 1.01 times the
  build without copies, inside the noise except 2-core `get` (1.01, ranked, both
  client-bound). Hot keys stay on by default.
- **A hot key that is also written is not copied.** `mixed-hot` writes its one key once per
  10 reads, more than the limit of one write per 32 reads, so the copies are given up and
  it runs at 0.99 and 1.00 times the build without copies; the owning thread is back at
  99% at 2 cores. Such a key gains nothing.
- **At 4 cores, hot keys lower the median latency of `get-hot` but raise its tail, and the
  cause is not proven.** At pipeline 1, the median is 0.175 ms against 0.271 ms without
  copies, but p99 is 4.4 ms against 2.0 ms (p99.9 13.3 against 4.0 ms); `get-zipf-e1.5` is
  alike. At pipeline 16, p99 is 12.5 ms against 2.4 ms. With 60 connections instead of 150
  the p99 of both servers falls, but hot keys still have about twice the p99 of the build
  without copies (1.2 against 0.6 ms) and memtier still used 96% of its vCPUs (87% without
  copies). Queueing in the load generator remains possible, since memtier was saturated in
  every one of these runs, but fewer connections did not make the gap go away, and these
  runs do not show where the time is spent. At 2 cores p99 is about the same at pipeline 1
  (0.88 ms against 0.92 ms) and a little higher at pipeline 16 (1.6 against 1.4 ms).
- **Pipeline 16: one hot key 1.26 times the build without copies at 2 cores and 1.12 times
  at 4 cores; Zipf 1.5 1.20 and 1.07 times; all ranked.**
- **Pipeline 16 has a small cost on uniform keys at 2 cores**: `get` and `mixed` at 0.98
  times the build without copies, ranked, and not client-bound (memtier at 57 to 60%). At 4
  cores uniform keys are inside the noise (0.99 and 1.02). `mixed-hot` at pipeline 16 is at
  0.96 (2 cores, not ranked) and 0.98 (4 cores, ranked behind the build without copies): the
  written key is not copied, and the pipeline-1 result of no measurable difference does not
  hold at pipeline 16.
- Against Valkey, ShardcoreDB was ahead in every cell before this change and still is
  (2.03 to 2.62 times at 2 cores, 1.27 to 1.54 at 4 cores at pipeline 1; 1.53 to 2.43 and
  1.06 to 1.37 at pipeline 16).
- Not measured here: latency at a fixed rate, values larger than 32
  bytes, several hot keys at once.

### Reproducing these results

The exact commands, the base commit and the machine conditions are in the
[README of the results](../bench/baselines/2026-12-29-docker-desktop-hotkeys/README.md).
The full tables, with latency, memory and the CPU of every server thread, come from the
committed files:

```sh
python3 bench/compare.py --threads bench/baselines/2026-12-29-docker-desktop-hotkeys/hotkeys-*/
```

## Three replicated nodes, 2026-12-30

**What this is:** what replication costs on this laptop's Docker VM, as ratios. Three
configurations of the same server, on the same commit:

- **A**: replication off (the default build, no `--peers`);
- **B0**: one replicated node (feature `replication`, `--peers` naming the node alone): every
  write goes through the node's log, every read through the read index of a single voter;
- **C**: three replicated nodes, one container each, the load generator pointed at the node
  that leads ([how the harness runs them](../bench/README.md#replicated-nodes)).

**Read these numbers as ratios between rows of one table, and no more.** They are laptop VM
figures. The three nodes run in one VM and talk over loopback, so there is no network
between them: no latency, no loss, no bandwidth limit. The data directories are tmpfs.
With four threads the three nodes share four cores. Nothing here predicts what a cluster
on three machines does.

| | |
|---|---|
| Server | `main` at `e626112` (the only change to the server since, up to `44be198`, is a clock offset for tests in builds with the `replication` feature; not measured again). One thread on vCPU `0`, or four threads on vCPUs `0-3`, `--threads` the same on every node |
| Cores of the three nodes | **One thread: each node on a core of its own** (vCPUs `0`, `1`, `2`). **Four threads: all three nodes on the same four cores** (`0-3`), because the VM has 8 vCPUs and the load generator needs four: thread `i` of every node is pinned to core `i`, so each core runs one thread of the leader and one of each follower. The four-thread rows of C are what three nodes do on the CPU budget of one, which is less than three machines would give |
| Load generator | memtier 2.6.2 on vCPUs `4-7`, 4 threads × 25 connections = 100, pipeline 1 and 16, loopback, against the leader only |
| Tests | `get`, `set` (`SET key value EX 3600`) and `mixed` (1 `SET` to 10 `GET`) on 1,000,000 loaded keys, 16-byte keys, 32-byte values, 10 s per test after 3 s of warm-up |
| Log and sync | data directories on tmpfs; `--wal-sync always` and `never`. `--raft-snapshot-bytes` 1 TiB, so that no snapshot falls into a measurement, except in the rows "snapshots", which use 16 MiB |
| Runs | 3 per case, each in fresh servers with their own load; the six configurations of one thread count and pipeline depth one after the other, in an order that changes with the repeat. **Median of the three, lowest and highest in brackets** |
| Machine load | The bench lock kept other benchmarks off the machine, and the containers of other jobs in the VM were paused for every invocation (0% CPU at the start and end of each). The Mac was not idle: its 1-minute load average was 3.3 to 13.6 at the start of an invocation (median 6.6), from other applications. [`conditions.csv`](../bench/baselines/2026-12-30-docker-desktop-cluster/conditions.csv) has the load and the other containers for each of the 72 invocations. A first pass made while those containers were busy is not used: the same case differed 3 to 10 times between repeats |

**The sync policy rows say nothing about real disks.** On a tmpfs an `fdatasync` costs a
system call and no device time, and all of this runs in a VM. `always` against `never`
here shows that both paths work and what the extra call costs in CPU; the price of
durability on a disk is not measured anywhere in this section.

### Ratios

Throughput of the medians. C/B0 compares equal sync policies.

| threads | pipeline | test | C/A `always` | C/A `never` | C/B0 `always` | C/B0 `never` | B0/A `always` | C with snapshots / C | snapshots per run (all shards) |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 1 | get | 0.81 | 0.81 | 0.84 | 0.82 | 0.97 | 1.01 | 0 0 0 |
| 1 | 1 | set | 0.61 | 0.64 | 0.75 | 0.78 | 0.81 | 0.93 | 6 6 7 |
| 1 | 1 | mixed | 0.68 | 0.72 | 0.80 | 0.83 | 0.85 | 1.03 | 1 1 1 |
| 1 | 16 | get | 0.72 | 0.71 | 0.94 | 0.91 | 0.77 | 1.03 | 0 0 0 |
| 1 | 16 | set | 0.37 | 0.41 | 0.72 | 0.78 | 0.52 | 0.92 | 16 19 19 |
| 1 | 16 | mixed | 0.49 | 0.49 | 0.77 | 0.86 | 0.63 | 1.12 | 5 5 5 |
| 4 | 1 | get | 0.68 | 0.69 | 0.69 | 0.70 | 0.99 | 0.95 | 0 0 0 |
| 4 | 1 | set | 0.37 | 0.45 | 0.46 | 0.54 | 0.80 | 0.87 | 12 8 8 |
| 4 | 1 | mixed | 0.49 | 0.53 | 0.55 | 0.60 | 0.89 | 1.01 | 0 2 0 |
| 4 | 16 | get | 0.60 | 0.60 | 0.81 | 0.82 | 0.74 | 0.95 | 0 0 0 |
| 4 | 16 | set | 0.21 | 0.25 | 0.44 | 0.48 | 0.47 | 1.04 | 32 31 32 |
| 4 | 16 | mixed | 0.30 | 0.32 | 0.55 | 0.57 | 0.54 | 1.19 | 4 4 6 |

- **Reads.** With each node on its own core, `get` on three nodes is 0.81 of replication
  off at pipeline 1 and 0.71 to 0.72 at pipeline 16; against one replicated node it is 0.82
  to 0.84 and 0.91 to 0.94. The followers use less than 0.1 cores each while the leader's core is
  busy (0.91 to 0.98 cores): a read on the leader waits until the followers have confirmed
  that it still leads, and at pipeline 1 that wait is what the 17% against one node are.
- **Writes.** `set` on three nodes is 0.61 to 0.64 of replication off at pipeline 1 and
  0.37 to 0.41 at pipeline 16, on one thread. Most of that is already there with one node
  (B0/A is 0.81 and 0.52); going from one node to three costs another 22 to 28% (C/B0 0.72
  to 0.78). `mixed` lies between: 0.68 to 0.72 and 0.49 of A, 0.77 to 0.86 of B0.
- **Four threads on four shared cores.** `set` falls to 0.37 to 0.45 of A at pipeline 1 and
  0.21 to 0.25 at pipeline 16 (0.44 to 0.54 of B0), `get` to 0.60 to 0.69. The three nodes
  together use 3.5 to 3.8 of the 4 cores on `set` (leader 1.8 to 2.1, each follower 0.8 to 0.9),
  so these rows are bound by the cores the nodes share, and a follower on a machine of its
  own would not take them from the leader. In A and B0 with four threads memtier used 68
  to 87% of its vCPUs: those rows are lower bounds, and the real ratios C/A and C/B0 at
  four threads are at most what the table says.
- **`always` against `never`** (tmpfs, see above): no difference beyond the spread on one
  thread; on four threads `never` is faster on `set` (144k against 118k at pipeline 1, 614k
  against 499k at pipeline 16), which is the CPU of the sync calls on cores that three
  nodes share.
- **Latency** follows throughput, since the load is closed-loop: p50 of `set` at pipeline 1
  goes from 0.49 ms (A) to 0.61 ms (B0) to 0.76 ms (C) on one thread; p99.9 of `set` on
  three nodes is 2.6 to 15 ms at pipeline 1 and 23 to 87 ms at pipeline 16, against 1.3 to
  7.3 ms without replication. The tables below have every case.

### Snapshots during the run

With `--raft-snapshot-bytes 16777216` every shard of every node snapshots and cuts its log
each time the log has grown by 16 MiB: 6 to 32 snapshots of the leader's shards during a
`set` test, 0 to 6 during `mixed`, none during `get` (last column above).

- `set` is 7 to 13% slower in three of the four cases (0.93, 0.92 and 0.87 of C without
  snapshots) and the same within the spread in the fourth (1.04, four threads at pipeline
  16). Its p99 goes from 1.7 to 3.3 ms and from 9.6 to 18 ms on one thread, and from 2.1 to
  3.8 ms and from 14 to 17 ms on four.
- `get` is not affected (0.95 to 1.03).
- `mixed` is not slower, and at pipeline 16 it is faster with snapshots (1.12 and 1.19; the
  runs do not overlap on one thread). A plausible reason, not verified: without snapshots
  the logs and the entries kept in memory grow for the whole invocation (the leader's RSS
  after `mixed` at pipeline 16 is 0.75 to 0.98 GB, against 0.20 to 0.34 GB with snapshots
  and 0.08 to 0.10 GB without replication), and the kernel hands out and clears fresh
  pages all along.
- Apply was never held for a snapshot and no write was refused under backlog in any run
  (`snapshot_apply_holds`, `raft_writes_shed`).

### Failover

[`bench/failover.sh`](../bench/README.md#replicated-nodes): three nodes with one thread
each on a core of their own, defaults for the timing (`--raft-tick-ms 100`,
`--raft-election-ticks 10`), a `set` load of 100 connections against the leader, and next
to it a probe that sends one `SET` at a time and moves to the next node on anything but
`+OK`. Five seconds in, the leader's container is stopped. **Failover time is the longest
gap between two accepted writes of the probe**, on the client's clock: from the last
`+OK` of the old leader to the first `+OK` of the new one. (`failover.sh` now takes the gap
that ends with the first write another node accepts, whether it is the longest or not: for
a leader that is stopped, killed or frozen that is the same gap as in these figures; for
one that is removed with `MEMBER REMOVE`, which hands over within milliseconds, it is not.)

| How the leader goes | run 1 | run 2 | run 3 | median |
|---|---:|---:|---:|---:|
| `docker stop` (SIGTERM) | 1088 ms | 1131 ms | 1188 ms | 1131 ms |
| `docker kill` (SIGKILL) | 1473 ms | 1173 ms | 943 ms | 1173 ms |
| `docker pause` (the node hangs, its connections stay open) | 1056 ms | 1046 ms | 1308 ms | 1056 ms |

Writes are accepted again 0.9 to 1.5 s after the leader is gone, at a node that the probe
finds by asking; every run found one. That is the election timeout (10 ticks of 100 ms,
plus its random part) and little else. Until then the two other nodes answer `-READONLY`
and still name the old leader. A leader that is stopped or killed closes its connections
to the other nodes at once, yet the time is the same as for one that hangs with its
connections open: the followers wait for the timeout in both cases. Three runs per row on
a busy laptop; the load average of the Mac was 8 to 15.

### Where the time goes

A flat `perf` profile (`cpu-clock`, 2 kHz, 6 s of the `set` test) of the leader and of one
follower, in [`profile/`](../bench/baselines/2026-12-30-docker-desktop-cluster/profile/).
The VM has no hardware counters and the build has no frame pointers, so there are no call
graphs; sampling slowed the one-thread runs by about a third, so the shares are of the CPU
time used, not a measure of throughput.

- **On one thread the leader is not out of CPU when it writes.** In the measured runs it
  uses 0.84 to 0.89 of its core on `set` while the followers use 0.2 to 0.5 of theirs, and
  throughput is 0.72 to 0.78 of one node. What bounds it is the round trip: an entry is
  answered after a follower has written it and said so, and each step of that wakes a
  thread on another core. The profile of the leader shows it as 15 to 21% of its samples in
  the kernel's scheduling and preemption accounting, against 5 to 7% on the followers.
- **No single function stands out.** The replication crate and the raft library are at most
  4% of the samples on either side. The leader's user time is what a server without
  replication spends (parsing requests, prefetching and executing them), plus copying the
  entries into the log file and into the sockets of the followers.
- **A follower spends 9 to 15% of its samples in `shardcoredb_storage::item::Item::parse`**,
  against about 4% on the leader, another 5 to 11% copying entries into its log file
  (`__arch_copy_from_user`) and 3 to 8% in `clear_page`, the kernel clearing fresh pages
  for the growing log on tmpfs and for the entries kept in memory. The first is worth a
  look in the server; the other two depend on tmpfs and on running without snapshots.
- **One replicated node already costs more than the two followers add.** B0/A is 0.47 to
  0.52 on `set` at pipeline 16 and 0.74 to 0.77 on `get` at pipeline 16, where a single
  voter has nobody to ask. Work on the write path of one node pays for three as well.
- **Seen in the pass that is not used:** while other containers took most of the VM's CPUs,
  a leader stopped serving for a moment without losing its term (one stall of 1.8 s; 21
  writes of a load answered `-TRYAGAIN`). The harness now counts error replies per step
  and ends an invocation whose leader changed. In the 72 invocations reported here no
  request was answered with an error.

### Every case

Throughput in commands per second, latency in ms as memtier reports it. "against A" and "against B0" are ratios of the
median throughput; B0 with the same sync policy. Leader CPU is that of the server the load
ran against, followers CPU the median over both followers.

#### 1 server thread, pipeline 1

| test | configuration | ops/s, median (min–max) | p50 ms | p99 ms | p99.9 ms (min–max) | against A | against B0 | leader CPU (cores) | followers CPU (cores) | runs |
|---|---|---|---|---|---|---|---|---|---|---|
| get | A: replication off | 195k (194k–196k) | 0.50 | 1.02 | 1.59 (1.52–1.68) |  |  | 0.97 |  | 3 |
| get | B0: one node, `always` | 188k (185k–199k) | 0.50 | 1.02 | 1.53 (1.33–3.82) | 0.97 |  | 0.97 |  | 3 |
| get | B0: one node, `never` | 192k (191k–196k) | 0.49 | 1.03 | 3.04 (1.41–3.46) | 0.99 |  | 0.97 |  | 3 |
| get | C: three nodes, `always` | 158k (157k–162k) | 0.62 | 1.14 | 1.84 (1.81–2.21) | 0.81 | 0.84 | 0.91 | 0.08 | 3 |
| get | C: three nodes, `never` | 158k (150k–171k) | 0.61 | 1.22 | 2.13 (1.55–3.04) | 0.81 | 0.82 | 0.91 | 0.09 | 3 |
| get | C: three nodes, `always`, snapshots | 159k (157k–166k) | 0.61 | 1.16 | 2.30 (2.13–2.38) | 0.81 | 0.84 | 0.90 | 0.09 | 3 |
| set | A: replication off | 198k (190k–200k) | 0.49 | 0.97 | 1.25 (1.25–1.37) |  |  | 0.97 |  | 3 |
| set | B0: one node, `always` | 160k (158k–173k) | 0.61 | 1.15 | 3.13 (1.98–3.79) | 0.81 |  | 0.97 |  | 3 |
| set | B0: one node, `never` | 162k (160k–175k) | 0.60 | 1.18 | 2.50 (1.85–3.25) | 0.82 |  | 0.97 |  | 3 |
| set | C: three nodes, `always` | 121k (119k–129k) | 0.78 | 1.71 | 3.58 (3.13–15) | 0.61 | 0.75 | 0.89 | 0.21 | 3 |
| set | C: three nodes, `never` | 126k (122k–135k) | 0.76 | 1.57 | 3.47 (2.64–3.73) | 0.64 | 0.78 | 0.88 | 0.20 | 3 |
| set | C: three nodes, `always`, snapshots | 112k (112k–116k) | 0.76 | 3.26 | 8.96 (8.51–13) | 0.57 | 0.70 | 0.90 | 0.29 | 3 |
| mixed | A: replication off | 195k (192k–200k) | 0.50 | 0.99 | 1.61 (1.54–1.66) |  |  | 0.97 |  | 3 |
| mixed | B0: one node, `always` | 166k (155k–171k) | 0.59 | 1.16 | 2.14 (1.75–2.65) | 0.85 |  | 0.97 |  | 3 |
| mixed | B0: one node, `never` | 169k (163k–170k) | 0.60 | 1.16 | 2.04 (1.82–2.50) | 0.87 |  | 0.97 |  | 3 |
| mixed | C: three nodes, `always` | 133k (133k–139k) | 0.73 | 1.50 | 3.33 (2.67–4.58) | 0.68 | 0.80 | 0.92 | 0.15 | 3 |
| mixed | C: three nodes, `never` | 141k (139k–154k) | 0.69 | 1.36 | 2.77 (2.35–3.10) | 0.72 | 0.83 | 0.91 | 0.15 | 3 |
| mixed | C: three nodes, `always`, snapshots | 138k (136k–145k) | 0.69 | 1.60 | 3.84 (3.36–4.99) | 0.71 | 0.83 | 0.92 | 0.18 | 3 |

#### 1 server thread, pipeline 16

| test | configuration | ops/s, median (min–max) | p50 ms | p99 ms | p99.9 ms (min–max) | against A | against B0 | leader CPU (cores) | followers CPU (cores) | runs |
|---|---|---|---|---|---|---|---|---|---|---|
| get | A: replication off | 2014k (1727k–2050k) | 0.66 | 1.49 | 1.97 (1.83–4.13) |  |  | 0.97 |  | 3 |
| get | B0: one node, `always` | 1553k (1291k–1586k) | 0.83 | 1.93 | 3.01 (2.90–11) | 0.77 |  | 0.97 |  | 3 |
| get | B0: one node, `never` | 1570k (1377k–1647k) | 0.83 | 1.99 | 3.34 (3.31–8.26) | 0.78 |  | 0.97 |  | 3 |
| get | C: three nodes, `always` | 1460k (1411k–1475k) | 1.05 | 1.90 | 3.06 (2.48–3.50) | 0.72 | 0.94 | 0.98 | 0.08 | 3 |
| get | C: three nodes, `never` | 1422k (1406k–1493k) | 1.03 | 1.92 | 10 (2.43–10) | 0.71 | 0.91 | 0.96 | 0.08 | 3 |
| get | C: three nodes, `always`, snapshots | 1497k (1468k–1499k) | 1.02 | 1.82 | 2.91 (2.65–3.20) | 0.74 | 0.96 | 0.97 | 0.08 | 3 |
| set | A: replication off | 1817k (1320k–1839k) | 0.73 | 1.69 | 4.29 (2.19–7.26) |  |  | 0.97 |  | 3 |
| set | B0: one node, `always` | 941k (940k–956k) | 1.54 | 4.89 | 24 (21–26) | 0.52 |  | 0.97 |  | 3 |
| set | B0: one node, `never` | 968k (719k–970k) | 1.55 | 4.86 | 28 (24–38) | 0.53 |  | 0.96 |  | 3 |
| set | C: three nodes, `always` | 677k (668k–726k) | 1.87 | 9.60 | 38 (23–73) | 0.37 | 0.72 | 0.84 | 0.48 | 3 |
| set | C: three nodes, `never` | 751k (481k–765k) | 1.85 | 9.15 | 33 (27–72) | 0.41 | 0.78 | 0.84 | 0.48 | 3 |
| set | C: three nodes, `always`, snapshots | 621k (502k–662k) | 2.08 | 18 | 42 (36–91) | 0.34 | 0.66 | 0.97 | 0.78 | 3 |
| mixed | A: replication off | 2020k (1949k–2045k) | 0.65 | 1.53 | 2.67 (2.14–3.55) |  |  | 0.97 |  | 3 |
| mixed | B0: one node, `always` | 1271k (1001k–1314k) | 1.17 | 2.77 | 14 (9.21–15) | 0.63 |  | 0.96 |  | 3 |
| mixed | B0: one node, `never` | 1157k (1115k–1212k) | 1.27 | 3.02 | 8.00 (4.51–16) | 0.57 |  | 0.96 |  | 3 |
| mixed | C: three nodes, `always` | 982k (910k–1077k) | 1.43 | 4.16 | 10 (8.96–16) | 0.49 | 0.77 | 0.92 | 0.25 | 3 |
| mixed | C: three nodes, `never` | 992k (943k–1144k) | 1.29 | 5.21 | 17 (8.51–19) | 0.49 | 0.86 | 0.89 | 0.21 | 3 |
| mixed | C: three nodes, `always`, snapshots | 1104k (1089k–1176k) | 1.33 | 3.44 | 14 (12–16) | 0.55 | 0.87 | 0.98 | 0.27 | 3 |

#### 4 server threads, pipeline 1

| test | configuration | ops/s, median (min–max) | p50 ms | p99 ms | p99.9 ms (min–max) | against A | against B0 | leader CPU (cores) | followers CPU (cores) | runs |
|---|---|---|---|---|---|---|---|---|---|---|
| get | A: replication off | 319k (305k–319k) | 0.29 | 0.82 | 1.57 (1.25–2.91) |  |  | 2.85 |  | 3 |
| get | B0: one node, `always` | 315k (306k–318k) | 0.29 | 0.85 | 1.65 (1.62–1.69) | 0.99 |  | 3.06 |  | 3 |
| get | B0: one node, `never` | 315k (312k–321k) | 0.29 | 0.85 | 1.64 (1.40–1.64) | 0.99 |  | 3.10 |  | 3 |
| get | C: three nodes, `always` | 218k (205k–220k) | 0.43 | 1.11 | 2.38 (2.27–3.47) | 0.68 | 0.69 | 2.43 | 0.63 | 3 |
| get | C: three nodes, `never` | 220k (217k–221k) | 0.43 | 1.09 | 2.06 (1.80–3.42) | 0.69 | 0.70 | 2.45 | 0.64 | 3 |
| get | C: three nodes, `always`, snapshots | 207k (149k–217k) | 0.45 | 1.30 | 3.04 (2.43–3.54) | 0.65 | 0.66 | 2.41 | 0.60 | 3 |
| set | A: replication off | 321k (320k–321k) | 0.28 | 0.81 | 1.84 (1.58–2.10) |  |  | 3.01 |  | 3 |
| set | B0: one node, `always` | 256k (251k–265k) | 0.29 | 1.17 | 2.51 (2.03–2.64) | 0.80 |  | 3.47 |  | 3 |
| set | B0: one node, `never` | 266k (265k–269k) | 0.32 | 1.06 | 1.97 (1.96–1.99) | 0.83 |  | 3.36 |  | 3 |
| set | C: three nodes, `always` | 118k (115k–122k) | 0.79 | 2.13 | 7.52 (6.69–8.45) | 0.37 | 0.46 | 1.93 | 0.91 | 3 |
| set | C: three nodes, `never` | 144k (142k–145k) | 0.63 | 2.14 | 7.42 (4.64–7.46) | 0.45 | 0.54 | 2.09 | 0.82 | 3 |
| set | C: three nodes, `always`, snapshots | 103k (86k–125k) | 0.81 | 3.82 | 16 (10–18) | 0.32 | 0.40 | 1.88 | 0.89 | 3 |
| mixed | A: replication off | 323k (313k–326k) | 0.28 | 0.81 | 1.81 (1.19–3.02) |  |  | 2.94 |  | 3 |
| mixed | B0: one node, `always` | 289k (274k–293k) | 0.32 | 0.94 | 1.50 (1.42–2.56) | 0.89 |  | 3.21 |  | 3 |
| mixed | B0: one node, `never` | 286k (282k–298k) | 0.31 | 0.98 | 2.10 (1.26–4.89) | 0.89 |  | 3.13 |  | 3 |
| mixed | C: three nodes, `always` | 158k (154k–168k) | 0.57 | 1.83 | 5.02 (4.64–6.50) | 0.49 | 0.55 | 2.19 | 0.69 | 3 |
| mixed | C: three nodes, `never` | 171k (169k–181k) | 0.51 | 1.74 | 4.58 (4.58–8.16) | 0.53 | 0.60 | 2.27 | 0.68 | 3 |
| mixed | C: three nodes, `always`, snapshots | 159k (120k–182k) | 0.54 | 2.35 | 5.47 (3.18–7.90) | 0.49 | 0.55 | 2.22 | 0.68 | 3 |

#### 4 server threads, pipeline 16

| test | configuration | ops/s, median (min–max) | p50 ms | p99 ms | p99.9 ms (min–max) | against A | against B0 | leader CPU (cores) | followers CPU (cores) | runs |
|---|---|---|---|---|---|---|---|---|---|---|
| get | A: replication off | 2699k (2666k–2709k) | 0.57 | 1.08 | 2.48 (2.17–3.31) |  |  | 2.77 |  | 3 |
| get | B0: one node, `always` | 1984k (1771k–2044k) | 0.80 | 1.56 | 2.75 (2.17–7.97) | 0.74 |  | 3.19 |  | 3 |
| get | B0: one node, `never` | 1978k (1929k–2021k) | 0.79 | 1.66 | 3.58 (3.10–3.90) | 0.73 |  | 3.19 |  | 3 |
| get | C: three nodes, `always` | 1615k (1521k–1636k) | 0.72 | 3.55 | 6.14 (5.73–7.68) | 0.60 | 0.81 | 2.65 | 0.55 | 3 |
| get | C: three nodes, `never` | 1629k (1568k–1639k) | 0.73 | 3.54 | 6.14 (6.05–7.71) | 0.60 | 0.82 | 2.64 | 0.57 | 3 |
| get | C: three nodes, `always`, snapshots | 1535k (1528k–1592k) | 0.78 | 3.62 | 7.13 (6.14–9.54) | 0.57 | 0.77 | 2.61 | 0.55 | 3 |
| set | A: replication off | 2416k (2407k–2471k) | 0.63 | 1.21 | 3.57 (2.69–6.05) |  |  | 2.70 |  | 3 |
| set | B0: one node, `always` | 1142k (1131k–1179k) | 1.27 | 4.61 | 15 (14–15) | 0.47 |  | 3.20 |  | 3 |
| set | B0: one node, `never` | 1267k (1198k–1271k) | 1.18 | 4.13 | 16 (15–17) | 0.52 |  | 3.17 |  | 3 |
| set | C: three nodes, `always` | 499k (481k–547k) | 2.45 | 14 | 48 (34–87) | 0.21 | 0.44 | 1.78 | 0.87 | 3 |
| set | C: three nodes, `never` | 614k (540k–645k) | 2.11 | 10 | 39 (38–47) | 0.25 | 0.48 | 1.92 | 0.85 | 3 |
| set | C: three nodes, `always`, snapshots | 517k (491k–534k) | 2.14 | 17 | 53 (52–69) | 0.21 | 0.45 | 1.74 | 0.88 | 3 |
| mixed | A: replication off | 2553k (2446k–2680k) | 0.61 | 1.18 | 2.22 (1.93–6.69) |  |  | 2.66 |  | 3 |
| mixed | B0: one node, `always` | 1373k (1348k–1439k) | 1.08 | 3.17 | 12 (9.09–20) | 0.54 |  | 3.20 |  | 3 |
| mixed | B0: one node, `never` | 1424k (1331k–1557k) | 1.01 | 3.69 | 17 (5.38–18) | 0.56 |  | 2.95 |  | 3 |
| mixed | C: three nodes, `always` | 760k (756k–838k) | 1.75 | 7.49 | 17 (12–17) | 0.30 | 0.55 | 2.17 | 0.72 | 3 |
| mixed | C: three nodes, `never` | 806k (667k–834k) | 1.54 | 8.06 | 41 (24–72) | 0.32 | 0.57 | 2.13 | 0.65 | 3 |
| mixed | C: three nodes, `always`, snapshots | 906k (803k–1010k) | 1.49 | 7.04 | 18 (13–20) | 0.35 | 0.66 | 2.14 | 0.74 | 3 |

### Not measured

- Nodes on separate machines, a real network between them, a real disk under the logs.
- Followers on cores of their own with four threads (the VM has too few).
- Latency at a fixed rate; all of the above is closed-loop at 100 connections.
- More than 10 s per test: without snapshots memory grows with the writes, and three nodes
  of it have to fit into 7.7 GB.
- Failover with more than one thread per node, under a read load, or with other timing
  settings; a snapshot being sent to a node during a run.

### Reproducing these results

The commands, the conditions and the raw rows are in the
[README of the results](../bench/baselines/2026-12-30-docker-desktop-cluster/README.md).
The tables come from the committed files:

```sh
python3 bench/baselines/2026-12-30-docker-desktop-cluster/tables.py
```

## The four performance changes together, 2026-12-30

> **`mget16` and `mset16` are slower by default today.** These builds split a command on several keys by shard. In
> version 0.1.0 such a command is atomic across shards, and on 2 and 4 cores `MSET` of 16 keys
> reaches 0.80 and 0.88 of the throughput of `--multi-key split`, `MGET` of 16 keys 0.81 and
> 0.86 ([measured on 2027-01-02](#what-atomic-commands-across-shards-cost)). The comparison
> with Valkey below, which was ahead in `mget16` in three of six cells, was not repeated.

**What this is:** one set of figures for `main` after four performance changes, measured
in one day on one machine: multi-key commands as
[one operation per shard](#multi-key-commands-one-operation-per-shard-2026-12-28),
[prefetch hints for batched index lookups](#faster-index-lookups-2026-12-28),
[io_uring deferred task running](#the-io_uring-network-path-2026-12-29) and
[hot keys](#hot-keys-2026-12-29). Each of those sections measured its own change, on its own
day, against the `main` of that day. Here three servers run interleaved in every
invocation: `shardcoredb` (`main` at `77b89fe`), `shardcoredb-base` (`main` at `83d3e5b`,
the last commit before the first of the four changes) and Valkey 9.2.2. **These are laptop
VM figures**, from the same laptop and VM as every other section; nothing here says
anything about more than 4 cores or about real Linux hardware.

| | |
|---|---|
| Server | 1 core (vCPU `0`), 2 cores (`0-1`) and 4 cores (`0-3`); ShardcoreDB with one thread per core, default build (the `replication` feature off, hot keys at their defaults); Valkey as one process with `io-threads` 1, 2 and 3, persistence off |
| Load generator | memtier 2.6.2 on the other vCPUs, 6 threads × 25 connections = 150, pipeline 1 and 16, every connection with a random key sequence of its own (`hw` profile), loopback |
| Tests, in this order | `get`, `set`, `mixed` (1 `SET` to 10 `GET`) on 1,000,000 keys of 16 bytes with values of 32 bytes and a TTL; `mget16` (`MGET` of 16 random keys); `get-zipf-e1.5` (the hottest key takes about 38% of the requests); `get-hot` and `mixed-hot` (every request to one key); `mset16` (`MSET` of 16 random keys) |
| Runs | 3 per server and test, servers interleaved, each run in a fresh server with its own load; 30 s per test |
| Builds | `shardcoredb`: `77b89fe`, which also has the index segments that shrink below half full and the cleaner fix on refused writes. `shardcoredb-base`: `83d3e5b`; it has no `MSET`, so `mset16` has no base column. Every `env.txt` records the same two binaries by sha256 |
| Machine | 2026-12-30 from 12:18 to 23:28, one invocation per core count and pipeline depth, 38 to 42 minutes each. The bench lock kept every other benchmark off the machine; the containers of other work in the VM were paused during every invocation and none was running; `STRICT=1` preflight without warnings; no sleep, wake or thermal event in `pmset -g log`. The Mac was not idle: its 1-minute load average was below 8 at the start of every invocation, 3.5 to 7.7 during the 1-core invocations, and above 8 for part of the 2-core and most of the 4-core invocations, where the benchmark itself keeps 8 vCPUs busy. Times, load and containers of every invocation are in the [README of the results](../bench/baselines/2026-12-30-docker-desktop-combined/README.md) |

How to read a row: commands per second, **median of the 3 runs with the lowest and the
highest run in brackets**. A ratio is the ratio of the medians, with the lowest run of one
server over the highest of the other and the reverse in brackets. "Spread" is (highest run −
lowest run) / median of each of the two servers. A server is named as ahead only when
every one of its runs is above every run of the other **and** the ratio differs from 1 by
more than the larger of the two spreads; everything else is **overlap**. A server in bold
in an "ahead" column is a loss for `main`. **†** marks a server whose memtier used 70% or
more of its vCPUs in at least one run (client-bound: a lower bound for that server).
Compare servers within one table only: the tables were measured at different hours.

### 1 core, pipeline 1

| test | `main` | base | `valkey-io1` | `main` / base | spread `main` / base | ahead | `main` / Valkey | spread `main` / Valkey | ahead |
|---|---:|---:|---:|---:|---:|---|---:|---:|---|
| get | 197,943 [179,181..198,300] | 190,964 [170,547..192,628] | 131,576 [131,433..133,196] | 1.04 [0.93..1.16] | 9.7% / 11.6% | overlap | 1.50 [1.35..1.51] | 9.7% / 1.3% | `main` |
| set | 198,348 [181,388..198,533] | 191,023 [168,800..191,922] | 123,865 [123,558..123,932] | 1.04 [0.95..1.18] | 8.6% / 12.1% | overlap | 1.60 [1.46..1.61] | 8.6% / 0.3% | `main` |
| mixed | 193,496 [177,475..198,237] | 189,662 [167,051..190,730] | 131,264 [131,049..132,604] | 1.02 [0.93..1.19] | 10.7% / 12.5% | overlap | 1.47 [1.34..1.51] | 10.7% / 1.2% | `main` |
| mget16 | 112,844 [106,597..114,668] | 88,501 [84,378..91,681] | 97,488 [96,947..98,039] | 1.28 [1.16..1.36] | 7.2% / 8.3% | `main` | 1.16 [1.09..1.18] | 7.2% / 1.1% | `main` |
| get-zipf-e1.5 | 211,382 [195,441..212,299] | 206,974 [183,813..207,992] | 138,053 [136,935..138,312] | 1.02 [0.94..1.15] | 8.0% / 11.7% | overlap | 1.53 [1.41..1.55] | 8.0% / 1.0% | `main` |
| get-hot | 216,562 [193,683..219,224] | 208,427 [188,160..208,992] | 141,254 [139,405..142,076] | 1.04 [0.93..1.17] | 11.8% / 10.0% | overlap | 1.53 [1.36..1.57] | 11.8% / 1.9% | `main` |
| mixed-hot | 215,583 [196,906..219,338] | 213,208 [183,932..213,388] | 140,472 [140,303..141,129] | 1.01 [0.92..1.19] | 10.4% / 13.8% | overlap | 1.53 [1.40..1.56] | 10.4% / 0.6% | `main` |
| mset16 | 89,485 [86,157..91,555] | no `MSET` | 69,181 [68,871..69,466] |  |  | not in the base build | 1.29 [1.24..1.33] | 6.0% / 0.9% | `main` |

### 1 core, pipeline 16

| test | `main` | base | `valkey-io1` | `main` / base | spread `main` / base | ahead | `main` / Valkey | spread `main` / Valkey | ahead |
|---|---:|---:|---:|---:|---:|---|---:|---:|---|
| get | 1,917,317 [1,898,984..1,950,559] | 1,270,463 [1,269,853..1,308,236] | 1,217,570 [1,194,620..1,230,040] | 1.51 [1.45..1.54] | 2.7% / 3.0% | `main` | 1.57 [1.54..1.63] | 2.7% / 2.9% | `main` |
| set | 1,757,189 [1,709,568..1,775,543] | 1,262,705 [1,237,964..1,266,366] | 762,400 [754,875..772,175] | 1.39 [1.35..1.43] | 3.8% / 2.2% | `main` | 2.30 [2.21..2.35] | 3.8% / 2.3% | `main` |
| mixed | 1,886,181 [1,871,303..1,936,844] | 1,281,741 [1,275,912..1,298,121] | 1,141,281 [1,112,575..1,146,290] | 1.47 [1.44..1.52] | 3.5% / 1.7% | `main` | 1.65 [1.63..1.74] | 3.5% / 3.0% | `main` |
| mget16 | 241,824 [232,684..245,093] | 163,036 [160,610..164,240] | 260,766 [260,404..267,239] | 1.48 [1.42..1.53] | 5.1% / 2.2% | `main` | 0.93 [0.87..0.94] | 5.1% / 2.6% | **Valkey** |
| get-zipf-e1.5 | 2,352,917 [2,352,133..2,407,541] | 2,442,484 [2,412,653..2,470,921] | 1,336,374 [1,327,446..1,350,876] | 0.96 [0.95..1.00] | 2.4% / 2.4% | **base** | 1.76 [1.74..1.81] | 2.4% / 1.8% | `main` |
| get-hot | 2,475,666 [2,467,155..2,526,008] | 2,613,599 [2,514,226..2,624,634] | 1,410,580 [1,367,977..1,413,370] | 0.95 [0.94..1.00] | 2.4% / 4.2% | overlap | 1.76 [1.75..1.85] | 2.4% / 3.2% | `main` |
| mixed-hot | 2,431,244 [2,422,419..2,500,344] | 2,603,989 [2,522,209..2,636,339] | 1,339,431 [1,316,210..1,342,600] | 0.93 [0.92..0.99] | 3.2% / 4.4% | **base** | 1.82 [1.80..1.90] | 3.2% / 2.0% | `main` |
| mset16 | 150,597 [145,539..151,479] | no `MSET` | 131,865 [131,076..132,463] |  |  | not in the base build | 1.14 [1.10..1.16] | 3.9% / 1.1% | `main` |

### 2 cores, pipeline 1

| test | `main` | base | `valkey-io2` | `main` / base | spread `main` / base | ahead | `main` / Valkey | spread `main` / Valkey | ahead |
|---|---:|---:|---:|---:|---:|---|---:|---:|---|
| get | 335,531 [335,125..340,922] † | 326,033 [325,678..328,668] † | 147,536 [147,361..151,079] | 1.03 [1.02..1.05] | 1.7% / 0.9% | `main` | 2.27 [2.22..2.31] | 1.7% / 2.5% | `main` |
| set | 337,143 [336,070..338,580] † | 325,498 [325,107..326,639] † | 146,834 [146,680..148,458] | 1.04 [1.03..1.04] | 0.7% / 0.5% | `main` | 2.30 [2.26..2.31] | 0.7% / 1.2% | `main` |
| mixed | 342,519 [336,833..343,169] † | 329,100 [319,158..333,904] † | 151,607 [150,901..152,312] | 1.04 [1.01..1.08] | 1.8% / 4.5% | overlap | 2.26 [2.21..2.27] | 1.8% / 0.9% | `main` |
| mget16 | 145,471 [142,998..149,086] | 120,952 [119,504..123,046] | 135,707 [133,514..135,926] | 1.20 [1.16..1.25] | 4.2% / 2.9% | `main` | 1.07 [1.05..1.12] | 4.2% / 1.8% | `main` |
| get-zipf-e1.5 | 383,215 [383,162..384,403] † | 358,225 [356,388..361,102] † | 151,322 [145,719..151,731] | 1.07 [1.06..1.08] | 0.3% / 1.3% | `main` | 2.53 [2.53..2.64] | 0.3% / 4.0% | `main` |
| get-hot | 399,730 [397,098..401,338] † | 296,048 [295,442..301,033] | 154,467 [151,320..156,620] | 1.35 [1.32..1.36] | 1.1% / 1.9% | `main` | 2.59 [2.54..2.65] | 1.1% / 3.4% | `main` |
| mixed-hot | 300,834 [297,477..306,807] | 295,289 [290,250..311,873] | 153,578 [152,232..156,288] | 1.02 [0.95..1.06] | 3.1% / 7.3% | overlap | 1.96 [1.90..2.02] | 3.1% / 2.6% | `main` |
| mset16 | 127,029 [126,460..127,181] | no `MSET` | 128,037 [124,744..130,760] |  |  | not in the base build | 0.99 [0.97..1.02] | 0.6% / 4.7% | overlap |

### 2 cores, pipeline 16

| test | `main` | base | `valkey-io2` | `main` / base | spread `main` / base | ahead | `main` / Valkey | spread `main` / Valkey | ahead |
|---|---:|---:|---:|---:|---:|---|---:|---:|---|
| get | 2,560,880 [2,560,536..2,580,535] | 1,907,837 [1,885,384..1,932,657] | 1,654,863 [1,649,779..1,663,992] | 1.34 [1.32..1.37] | 0.8% / 2.5% | `main` | 1.55 [1.54..1.56] | 0.8% / 0.9% | `main` |
| set | 2,374,153 [2,369,896..2,386,177] | 1,844,541 [1,831,736..1,860,840] | 1,370,437 [1,367,905..1,379,958] | 1.29 [1.27..1.30] | 0.7% / 1.6% | `main` | 1.73 [1.72..1.74] | 0.7% / 0.9% | `main` |
| mixed | 2,533,359 [2,527,762..2,537,678] | 1,908,476 [1,872,565..1,913,574] | 1,603,507 [1,591,963..1,605,737] | 1.33 [1.32..1.36] | 0.4% / 2.1% | `main` | 1.58 [1.57..1.59] | 0.4% / 0.9% | `main` |
| mget16 | 290,813 [246,099..291,299] | 209,506 [194,979..219,406] | 370,254 [367,838..371,866] | 1.39 [1.12..1.49] | 15.5% / 11.7% | `main` | 0.79 [0.66..0.79] | 15.5% / 1.1% | **Valkey** |
| get-zipf-e1.5 | 3,718,223 [3,534,088..3,940,174] † | 3,231,140 [3,126,960..3,237,266] | 1,701,834 [1,689,028..1,709,941] | 1.15 [1.09..1.26] | 10.9% / 3.4% | `main` | 2.18 [2.07..2.33] | 10.9% / 1.2% | `main` |
| get-hot | 4,244,234 [4,183,068..4,255,320] † | 3,530,445 [3,530,285..3,635,338] † | 1,711,252 [1,707,855..1,724,586] | 1.20 [1.15..1.21] | 1.7% / 3.0% | `main` | 2.48 [2.43..2.49] | 1.7% / 1.0% | `main` |
| mixed-hot | 2,994,654 [2,844,471..3,070,455] | 3,533,653 [3,526,434..3,583,082] † | 1,650,960 [1,628,785..1,662,918] | 0.85 [0.79..0.87] | 7.5% / 1.6% | **base** | 1.81 [1.71..1.89] | 7.5% / 2.1% | `main` |
| mset16 | 206,259 [203,478..206,456] | no `MSET` | 165,477 [164,621..165,760] |  |  | not in the base build | 1.25 [1.23..1.25] | 1.4% / 0.7% | `main` |

### 4 cores, pipeline 1

| test | `main` | base | `valkey-io3` | `main` / base | spread `main` / base | ahead | `main` / Valkey | spread `main` / Valkey | ahead |
|---|---:|---:|---:|---:|---:|---|---:|---:|---|
| get | 354,596 [352,887..363,936] † | 348,532 [347,085..355,111] † | 265,950 [263,953..270,677] † | 1.02 [0.99..1.05] | 3.1% / 2.3% | overlap | 1.33 [1.30..1.38] | 3.1% / 2.5% | `main` |
| set | 350,686 [346,526..351,248] † | 348,421 [341,503..349,752] † | 264,869 [264,234..265,615] † | 1.01 [0.99..1.03] | 1.3% / 2.4% | overlap | 1.32 [1.30..1.33] | 1.3% / 0.5% | `main` |
| mixed | 354,162 [351,363..354,205] † | 345,882 [344,882..347,113] † | 267,837 [265,268..268,537] † | 1.02 [1.01..1.03] | 0.8% / 0.6% | `main` | 1.32 [1.31..1.34] | 0.8% / 1.2% | `main` |
| mget16 | 194,451 [192,854..196,161] † | 163,284 [160,525..172,208] † | 229,140 [228,622..230,106] † | 1.19 [1.12..1.22] | 1.7% / 7.2% | `main` | 0.85 [0.84..0.86] | 1.7% / 0.6% | **Valkey** |
| get-zipf-e1.5 | 407,017 [390,814..418,864] † | 358,914 [355,446..361,458] † | 267,254 [264,462..267,334] † | 1.13 [1.08..1.18] | 6.9% / 1.7% | `main` | 1.52 [1.46..1.58] | 6.9% / 1.1% | `main` |
| get-hot | 421,994 [413,462..428,072] † | 377,386 [362,735..380,193] † | 270,051 [266,958..270,630] † | 1.12 [1.09..1.18] | 3.5% / 4.6% | `main` | 1.56 [1.53..1.60] | 3.5% / 1.4% | `main` |
| mixed-hot | 368,701 [368,396..382,975] † | 376,886 [376,783..378,369] † | 267,768 [262,837..268,198] † | 0.98 [0.97..1.02] | 4.0% / 0.4% | overlap | 1.38 [1.37..1.46] | 4.0% / 2.0% | `main` |
| mset16 | 192,643 [189,310..194,190] † | no `MSET` | 150,757 [150,137..150,982] |  |  | not in the base build | 1.28 [1.25..1.29] | 2.5% / 0.6% | `main` |

### 4 cores, pipeline 16

| test | `main` | base | `valkey-io3` | `main` / base | spread `main` / base | ahead | `main` / Valkey | spread `main` / Valkey | ahead |
|---|---:|---:|---:|---:|---:|---|---:|---:|---|
| get | 3,044,292 [3,002,602..3,067,584] † | 2,789,055 [2,641,775..2,794,718] † | 2,794,360 [2,724,517..2,835,340] † | 1.09 [1.07..1.16] | 2.1% / 5.5% | `main` | 1.09 [1.06..1.13] | 2.1% / 4.0% | `main` |
| set | 2,746,110 [2,700,181..2,767,210] † | 2,586,380 [2,581,255..2,618,659] † | 1,393,804 [1,374,331..1,402,400] | 1.06 [1.03..1.07] | 2.4% / 1.4% | `main` | 1.97 [1.93..2.01] | 2.4% / 2.0% | `main` |
| mixed | 2,821,817 [2,788,625..2,895,457] † | 2,656,672 [2,616,601..2,685,477] † | 2,478,338 [2,455,137..2,491,223] † | 1.06 [1.04..1.11] | 3.8% / 2.6% | `main` | 1.14 [1.12..1.18] | 3.8% / 1.5% | `main` |
| mget16 | 497,995 [485,362..508,852] † | 443,961 [431,544..449,208] † | 381,765 [381,436..383,475] | 1.12 [1.08..1.18] | 4.7% / 4.0% | `main` | 1.30 [1.27..1.33] | 4.7% / 0.5% | `main` |
| get-zipf-e1.5 | 3,343,926 [3,272,784..3,359,356] † | 3,173,535 [3,074,360..3,213,009] † | 2,835,944 [2,791,010..2,870,051] † | 1.05 [1.02..1.09] | 2.6% / 4.4% | `main` | 1.18 [1.14..1.20] | 2.6% / 2.8% | `main` |
| get-hot | 3,991,683 [3,969,467..4,048,982] † | 3,627,884 [3,600,700..3,736,506] † | 2,935,399 [2,922,411..2,950,495] † | 1.10 [1.06..1.12] | 2.0% / 3.7% | `main` | 1.36 [1.35..1.39] | 2.0% / 1.0% | `main` |
| mixed-hot | 3,219,881 [3,217,860..3,332,047] † | 3,427,877 [3,394,103..3,459,736] † | 2,685,026 [2,349,054..2,726,986] † | 0.94 [0.93..0.98] | 3.5% / 1.9% | **base** | 1.20 [1.18..1.42] | 3.5% / 14.1% | `main` |
| mset16 | 432,564 [431,908..434,430] † | no `MSET` | 166,892 [157,892..168,238] |  |  | not in the base build | 2.59 [2.57..2.75] | 0.6% / 6.2% | `main` |

### What the four changes gained together

`main` against the base build, cell by cell:

- **Pipeline 16 is where the gain is.** `get`, `set` and `mixed` run 1.51, 1.39 and 1.47
  times the base build at 1 core and 1.34, 1.29 and 1.33 times at 2 cores, in cells that are
  not client-bound. At 4 cores the same three are at 1.09, 1.06 and 1.06, with both builds
  client-bound, so these are lower bounds for both.
- **At pipeline 1 the uniform tests gain little or nothing.** `get`, `set` and `mixed` are at
  1.02 to 1.04 at 1 core and all three overlap (one run of each build was about 10% below
  its other two). At 2 cores `get` and `set` are ahead by 1.03 and 1.04 and `mixed`
  overlaps; at 4 cores `mixed` is ahead by 1.02 and `get` and `set` overlap. Both builds are
  client-bound in all of these 2-core and 4-core cells.
- **`mget16` gains in every cell**: 1.28 and 1.48 times at 1 core, 1.20 and 1.39 at 2 cores,
  1.19 and 1.12 at 4 cores (pipeline 1 and 16).
- **One hot key, reads only (`get-hot`)**: 1.35 times at 2 cores and 1.12 at 4 cores at
  pipeline 1, 1.20 and 1.10 at pipeline 16. At 1 core there is one shard and nothing to
  copy: overlap at both depths.
- **Zipf 1.5**: 1.07 and 1.13 times at 2 and 4 cores at pipeline 1, 1.15 and 1.05 at
  pipeline 16.
- **Losses against the base build.** `mixed-hot` (one key, written once per 10 reads) at
  pipeline 16 is **0.85 times the base at 2 cores, 0.94 at 4 cores and 0.93 at 1 core**; at
  pipeline 1 it overlaps at every core count. At 1 core and pipeline 16 `get-zipf-e1.5` is at
  **0.96**, and `get-hot` at 0.95 with overlapping runs. In no other cell is the base build
  ahead. Why was not looked into in this round; the hot-key section already
  [reports](#what-hot-keys-did-and-did-not-do) that writes to a hot key gain nothing.

`main` against Valkey:

- **Ahead in 44 of 48 cells, behind in 3, overlap in 1.** `get`, `set` and `mixed`: 1.47 to 1.60 times at 1 core and
  pipeline 1, 1.57 to 2.30 at 1 core and pipeline 16, 2.26 to 2.30 at 2 cores and pipeline 1
  (ShardcoreDB client-bound, so lower bounds), 1.55 to 1.73 at 2 cores and pipeline 16. At 4
  cores: 1.32 to 1.33 at pipeline 1 with both servers client-bound, and at pipeline 16 1.09
  (`get`), 1.14 (`mixed`) and 1.97 (`set`, where only ShardcoreDB is client-bound).
- **`mget16` loses in three cells: 0.93 at 1 core and pipeline 16, 0.79 at 2 cores and
  pipeline 16, 0.85 at 4 cores and pipeline 1** (all servers client-bound in the last). It
  is ahead at pipeline 1 on 1 core (1.16) and 2 cores (1.07), and at 4 cores and pipeline 16
  (1.30, ShardcoreDB client-bound).
- **`mset16`**: ahead by 1.29 and 1.14 at 1 core, 1.25 at 2 cores and pipeline 16, 1.28 and
  2.59 at 4 cores; **overlap at 2 cores and pipeline 1 (0.99)**.
- Skewed and hot keys: 1.53 to 1.82 at 1 core, 1.81 to 2.59 at 2 cores, 1.18 to 1.56 at 4
  cores.

### Latency

p99 and p99.9 in milliseconds at each server's own peak, median of the runs with the lowest
and the highest run. This is the latency of a saturated server with 150 connections waiting
on it, so it follows the throughput; p50, RSS, server CPU and memtier CPU of every cell are
in [`tables.md`](../bench/baselines/2026-12-30-docker-desktop-combined/tables.md).

| cores | pipeline | test | `main` p99 ms | base p99 ms | Valkey p99 ms | `main` p99.9 ms | base p99.9 ms | Valkey p99.9 ms |
|---:|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | 1 | get | 1.24 [1.07..1.43] | 1.03 [0.99..1.24] | 2.17 [2.16..2.19] | 1.64 [1.57..2.03] | 1.82 [1.57..1.95] | 2.58 [2.46..2.72] |
| 1 | 1 | set | 1.36 [1.22..1.39] | 0.98 [0.97..1.22] | 2.32 [2.32..2.32] | 1.79 [1.73..1.91] | 1.59 [1.58..1.88] | 2.59 [2.58..2.65] |
| 1 | 1 | mget16 | 2.61 [2.56..2.73] | 2.72 [2.37..2.80] | 2.90 [2.88..2.91] | 3.20 [2.94..3.92] | 3.44 [3.13..4.05] | 3.29 [3.20..3.39] |
| 1 | 1 | get-hot | 1.20 [1.15..1.29] | 0.98 [0.97..1.17] | 2.04 [2.02..2.08] | 1.66 [1.65..1.73] | 1.66 [1.61..1.80] | 2.37 [2.25..3.52] |
| 1 | 1 | mixed-hot | 1.14 [1.08..1.26] | 1.07 [0.90..1.15] | 2.04 [2.03..2.05] | 1.62 [1.44..1.74] | 1.70 [1.49..1.91] | 2.37 [2.33..2.54] |
| 1 | 16 | get | 2.46 [2.42..2.50] | 3.13 [3.12..3.17] | 3.63 [3.58..3.73] | 2.94 [2.94..3.44] | 4.19 [4.16..4.38] | 4.22 [4.16..5.05] |
| 1 | 16 | set | 2.69 [2.65..2.78] | 3.28 [3.25..3.36] | 5.54 [5.41..5.70] | 3.34 [3.31..4.74] | 4.06 [3.73..4.38] | 7.42 [6.46..7.65] |
| 1 | 16 | mget16 | 14.78 [14.34..15.49] | 20.99 [20.61..22.78] | 12.16 [11.90..12.54] | 22.78 [22.02..32.00] | 26.50 [26.11..43.77] | 22.66 [19.71..26.37] |
| 1 | 16 | get-hot | 1.92 [1.88..1.94] | 1.77 [1.77..1.85] | 3.10 [3.09..3.23] | 2.38 [2.30..2.65] | 2.45 [2.17..3.04] | 3.69 [3.44..3.79] |
| 1 | 16 | mixed-hot | 1.97 [1.91..1.98] | 1.81 [1.78..1.87] | 3.17 [3.17..3.26] | 2.61 [2.42..2.72] | 2.59 [2.08..3.07] | 3.81 [3.63..3.95] |
| 2 | 1 | get | 1.01 [0.95..1.10] | 0.98 [0.93..0.99] | 1.53 [1.32..1.70] | 1.88 [1.82..2.69] | 1.56 [1.55..1.70] | 3.38 [2.73..4.19] |
| 2 | 1 | set | 1.03 [0.97..1.06] | 0.99 [0.98..1.01] | 1.34 [1.33..1.38] | 2.10 [1.85..2.27] | 1.87 [1.57..2.40] | 2.45 [2.17..3.13] |
| 2 | 1 | mget16 | 1.86 [1.76..1.92] | 2.25 [2.19..2.29] | 1.41 [1.38..2.35] | 2.61 [2.58..3.23] | 3.52 [2.80..3.62] | 2.56 [2.25..5.73] |
| 2 | 1 | get-hot | 0.96 [0.92..0.96] | 0.97 [0.96..0.99] | 1.21 [1.18..1.40] | 2.05 [1.98..2.08] | 1.58 [1.57..1.80] | 2.05 [1.91..2.43] |
| 2 | 1 | mixed-hot | 0.97 [0.94..0.97] | 0.97 [0.97..1.03] | 1.27 [1.23..1.33] | 1.53 [1.33..1.69] | 1.76 [1.61..2.25] | 2.62 [2.22..2.75] |
| 2 | 16 | get | 1.61 [1.60..1.65] | 2.29 [2.25..2.30] | 1.75 [1.75..1.79] | 2.43 [2.38..3.06] | 3.26 [3.21..3.38] | 2.78 [2.54..3.26] |
| 2 | 16 | set | 1.70 [1.67..1.72] | 2.37 [2.32..2.38] | 2.27 [2.21..2.42] | 2.40 [2.38..2.73] | 3.55 [3.04..3.77] | 4.13 [3.97..4.80] |
| 2 | 16 | mget16 | 14.21 [13.95..16.25] | 19.45 [18.05..20.09] | 8.83 [8.26..9.21] | 18.94 [17.02..25.47] | 24.70 [20.48..29.82] | 15.74 [13.89..16.77] |
| 2 | 16 | get-hot | 1.70 [1.68..1.71] | 1.34 [1.29..1.39] | 1.75 [1.73..1.79] | 2.43 [2.33..2.88] | 2.42 [2.37..2.53] | 3.49 [2.77..4.32] |
| 2 | 16 | mixed-hot | 1.44 [1.43..1.44] | 1.46 [1.38..1.47] | 1.80 [1.77..1.85] | 2.51 [2.27..3.10] | 2.42 [2.42..2.50] | 2.98 [2.67..3.57] |
| 4 | 1 | get | 1.55 [1.55..1.59] | 1.55 [1.55..1.65] | 1.26 [1.00..1.51] | 2.77 [2.64..2.93] | 2.86 [2.72..3.33] | 4.22 [2.88..4.54] |
| 4 | 1 | set | 1.63 [1.58..1.67] | 1.58 [1.53..1.67] | 1.18 [1.15..1.21] | 3.04 [2.81..3.13] | 2.77 [2.70..3.17] | 3.41 [3.34..3.46] |
| 4 | 1 | mget16 | 1.57 [1.49..1.59] | 1.81 [1.70..1.87] | 3.50 [3.46..3.76] | 3.04 [2.65..3.58] | 3.66 [3.52..3.74] | 13.38 [13.38..13.44] |
| 4 | 1 | get-hot | 4.38 [4.22..4.38] | 1.84 [1.65..1.99] | 1.08 [1.01..1.09] | 13.31 [12.99..13.38] | 4.29 [3.28..4.80] | 2.93 [2.88..2.98] |
| 4 | 1 | mixed-hot | 1.97 [1.66..2.01] | 1.98 [1.85..1.98] | 1.19 [1.05..1.37] | 4.13 [3.46..4.16] | 4.29 [4.29..4.45] | 3.92 [3.17..4.32] |
| 4 | 16 | get | 1.53 [1.52..1.62] | 1.69 [1.66..2.10] | 2.03 [1.74..2.70] | 2.70 [2.45..4.06] | 3.06 [2.75..6.91] | 6.69 [5.60..7.55] |
| 4 | 16 | set | 1.70 [1.67..1.84] | 1.84 [1.75..1.86] | 2.29 [2.27..2.78] | 3.26 [2.75..4.13] | 3.60 [2.67..3.74] | 5.21 [4.64..6.94] |
| 4 | 16 | mget16 | 9.21 [9.15..10.56] | 10.94 [10.11..12.86] | 8.77 [8.32..9.60] | 15.87 [13.57..23.04] | 27.39 [22.66..34.56] | 15.81 [14.65..18.82] |
| 4 | 16 | get-hot | 12.35 [12.29..12.48] | 3.18 [2.51..3.21] | 1.91 [1.86..1.92] | 13.76 [13.70..13.76] | 6.37 [4.48..6.56] | 5.47 [5.28..5.60] |
| 4 | 16 | mixed-hot | 2.38 [2.21..2.45] | 3.01 [2.90..3.04] | 2.37 [1.90..3.89] | 4.32 [3.81..4.83] | 5.54 [5.31..5.57] | 6.56 [6.30..10.18] |

- **`get-hot` at 4 cores: `main` has the lower p50 and the higher tail.** At pipeline 1 its
  p50 is 0.17 ms against 0.30 for the base build, its p99 4.4 against 1.8 ms and its p99.9
  13.3 against 4.3 ms; at pipeline 16, p99 12.4 against 3.2 ms. memtier was at 97% and 99%
  of its vCPUs in these two cells, so part of that tail is requests waiting in the load
  generator; how much was not separated here. At 2 cores the tails of the two builds are
  within 0.5 ms of each other.
- In the other rows the order of the p99 values follows the order of the throughput, and
  the p99.9 ranges of the two builds overlap in most cells.

### Memory at 1,000,000 keys and after churn

Memory was measured twice: by the memory suite on a fresh store (random values, 100
connections, 2 cores, `main` and Valkey), and from the load step of every throughput
invocation (values of one repeated byte, 150 connections), which is where the base build's
figures come from. MB is 2^20 bytes in these tables.

| cell | server | repeats | memory by RSS, MiB | bytes per key (RSS) | memory by `used_memory`, MiB | bytes per key (`used_memory`) |
|---|---|---:|---:|---:|---:|---:|
| k1000000-v32-ttl | `shardcoredb` | 3 | 82.9 [82.9..83.0] | 86.9 [86.9..87.0] | 72.6 [72.6..72.6] | 76.1 [76.1..76.2] |
| k1000000-v32-ttl | `valkey` | 3 | 118.5 [117.9..118.6] | 124.3 [123.7..124.4] | 118.3 [118.1..118.3] | 124.1 [123.9..124.1] |
| k1000000-vmixed-ttl | `shardcoredb` | 3 | 160.1 [159.9..160.2] | 167.9 [167.6..168.0] | 148.6 [148.6..148.6] | 155.8 [155.8..155.9] |
| k1000000-vmixed-ttl | `valkey` | 3 | 200.1 [200.0..200.7] | 209.8 [209.7..210.5] | 200.5 [200.5..200.7] | 210.2 [210.2..210.5] |

After the load of the throughput invocations:

| cell | server | RSS after load, MB | RSS empty, MB | bytes per key (RSS) | `used_memory`, MB |
|---|---|---:|---:|---:|---:|
| 1c p1 | `shardcoredb` | 79.9 [79.8..79.9] | 1.8 | 81.9 [81.8..81.9] | 72.6 [72.6..72.6] |
| 1c p1 | `shardcoredb-base` | 79.8 [79.4..80.0] | 1.8 | 81.8 [81.4..82.0] | 72.6 [72.6..72.6] |
| 1c p1 | `valkey-io1` | 129.6 [129.3..129.6] | 11.5 | 123.8 [123.6..123.8] | 119.4 [119.4..119.4] |
| 1c p16 | `shardcoredb` | 79.8 [79.8..79.9] | 1.8 | 81.8 [81.8..81.9] | 72.6 [72.6..72.6] |
| 1c p16 | `shardcoredb-base` | 80.0 [79.9..80.0] | 1.8 | 82.0 [81.9..82.0] | 72.6 [72.6..72.6] |
| 1c p16 | `valkey-io1` | 130.5 [130.4..130.6] | 11.5 | 124.8 [124.7..124.9] | 119.6 [119.6..119.6] |
| 2c p1 | `shardcoredb` | 84.9 [84.8..84.9] | 1.8 | 87.1 [87.0..87.1] | 72.6 [72.6..72.6] |
| 2c p1 | `shardcoredb-base` | 84.8 [84.8..84.9] | 1.8 | 87.0 [87.0..87.1] | 72.6 [72.6..72.6] |
| 2c p1 | `valkey-io2` | 131.2 [131.0..131.4] | 12.4 | 124.6 [124.4..124.8] | 120.3 [120.2..120.3] |
| 2c p16 | `shardcoredb` | 91.6 [91.5..91.8] | 1.8 | 94.2 [94.1..94.4] | 72.6 [72.6..72.6] |
| 2c p16 | `shardcoredb-base` | 92.0 [91.9..92.2] | 1.8 | 94.6 [94.5..94.8] | 72.6 [72.6..72.6] |
| 2c p16 | `valkey-io2` | 131.1 [131.0..131.2] | 12.4 | 124.6 [124.5..124.6] | 120.1 [120.0..120.1] |
| 4c p1 | `shardcoredb` | 93.6 [93.6..93.8] | 1.8 | 96.3 [96.2..96.7] | 74.6 [74.6..74.6] |
| 4c p1 | `shardcoredb-base` | 93.5 [93.5..93.8] | 1.6 | 96.4 [96.4..96.7] | 74.6 [74.6..74.6] |
| 4c p1 | `valkey-io3` | 130.8 [130.3..131.9] | 12.6 | 123.9 [123.6..125.1] | 120.0 [120.0..120.5] |
| 4c p16 | `shardcoredb` | 97.9 [96.8..97.9] | 1.6 | 100.8 [99.8..101.0] | 74.6 [74.6..74.6] |
| 4c p16 | `shardcoredb-base` | 97.2 [97.1..97.4] | 1.6 | 100.2 [100.1..100.5] | 74.6 [74.6..74.6] |
| 4c p16 | `valkey-io3` | 131.4 [131.4..131.5] | 12.6 | 124.6 [124.6..124.7] | 120.2 [120.1..120.2] |

- **`main` and the base build hold the same memory after the load**: `used_memory` agrees
  to 0.1 MB in every cell, and RSS differs by at most 0.7 MB. The four changes
  did not change what a key costs.
- ShardcoreDB's RSS after the same load grows with the core count and the pipeline depth
  (80 MB at 1 core, 85 and 92 MB at 2 cores, 94 and 98 MB at 4 cores) while its
  `used_memory` stays at 72.6 to 74.6 MB: the difference is per-thread buffers, which the
  RSS delta counts as key cost.

The churn steps of the [memory suite](#churn-memory-after-deleting-90-of-the-keys), on
`main` only, 3 repeats: load 1,000,000 keys, delete a random 90%, wait for RSS to settle,
load 900,000 new keys with 100-byte values, and the survivors alone in a fresh server.

| cell | phase | repeats | memory by RSS, MiB | returned by RSS | memory by `used_memory`, MiB | returned by `used_memory` |
|---|---|---:|---:|---:|---:|---:|
| k1000000-v32-ttl | load | 3 | 82.9 [82.8..82.9] |  | 72.6 [72.6..72.6] |  |
| k1000000-v32-ttl | after_delete | 3 | 32.4 [31.7..32.5] | 60.9 [60.8..61.6]% | 13.7 [13.7..13.7] | 81.2 [81.2..81.2]% |
| k1000000-v32-ttl | after_reload | 3 | 143.2 [143.0..143.4] |  | 134.5 [134.5..134.5] |  |
| k1000000-v32-ttl | survivors_fresh | 3 | 11.6 [11.5..11.6] |  | 9.1 [9.1..9.1] |  |
| k1000000-vmixed-ttl | load | 3 | 160.1 [159.9..160.6] |  | 148.6 [148.6..148.6] |  |
| k1000000-vmixed-ttl | after_delete | 3 | 43.6 [43.3..43.9] | 72.8 [72.7..72.9]% | 23.7 [23.7..23.7] | 84.1 [84.1..84.1]% |
| k1000000-vmixed-ttl | after_reload | 3 | 153.7 [153.4..153.7] |  | 142.5 [142.5..142.5] |  |
| k1000000-vmixed-ttl | survivors_fresh | 3 | 19.2 [19.1..19.2] |  | 15.1 [15.1..15.1] |  |

Against the published figures of 2026-12-21, which predate the index segments that shrink
below half full: after the delete 32.4 and 43.6 MiB of RSS (published 32.3 and 44.1),
60.9% and 72.8% returned (61.2% and 72.5%), after the reload 143.2 and 153.7 MiB (143.7
and 153.4). **By RSS nothing moved beyond the spread of the repeats** (2.3% after the
delete in the 32-byte cell). By the server's own accounting slightly more is freed:
`used_memory` fell by 81.2% and 84.1%, against 79.5% and 83.2% then.

### After mass deletes

`get` and `mget16` on a freshly loaded store against the same tests after `del1`, `del4`
and `del16`, each of which loads 2,400,000 keys of its own and deletes them all. `main`
only, 2 cores, pipeline 1, one run per invocation, fresh and after-delete invocations
alternating.

| test | fresh | after the deletes | after / fresh | spread fresh / after | ahead |
|---|---:|---:|---:|---:|---|
| get | 304,828 [303,526..305,377] | 307,399 [288,503..311,587] † | 1.01 [0.94..1.03] | 0.6% / 7.5% | overlap |
| mget16 | 134,211 [132,443..142,291] | 127,331 [110,653..139,050] | 0.95 [0.78..1.05] | 7.3% / 22.3% | overlap |

| | fresh | after the deletes |
|---|---:|---:|
| `used_memory` before `get`, MB | 76.1 [76.1..76.2] | 84.8 [84.7..84.8] |
| `used_memory` after `mget16`, MB | 76.1 [76.1..76.2] | 84.8 [84.7..84.8] |

`used_memory` is in units of 10^6 bytes here, as in the earlier figure it is compared
with. † marks a side with one run in which memtier reached 70% of its vCPUs.

- **Both tests overlap: 1.01 for `get` and 0.95 for `mget16`, after the deletes against
  fresh.** The 3 fresh and 5 after-delete invocations are single runs spread over two and a
  half hours on a Mac whose load moved between them: `mget16` after the deletes ranges from
  110,653 (measured at a load average of 11.7) to 139,050, on a fresh store from 132,443
  to 142,291. A cost of the deletes of a few percent is neither shown nor excluded.
- **After the deletes the server holds 84.8 MB by its own accounting against 76.1 MB
  fresh, 11% more for the same keys.** Before index segments shrank below half full, a run
  of the same steps on 2026-12-29 (the check described under
  [What the change did and did not do](#what-the-change-did-and-did-not-do); its files are
  not committed) left 103.7 MB against 76.2 MB, 36% more. So about two thirds of what the
  deletes used to leave behind is now given back.
- Two more invocations of each kind were started and ended at the preflight without
  measuring anything; the
  [README of the results](../bench/baselines/2026-12-30-docker-desktop-combined/README.md#discarded-and-notes)
  says why.

### What these results do not show

- **Nothing beyond 4 cores, and nothing about real hardware.** Client and server share one
  laptop VM; at 4 cores nearly every cell is client-bound.
- **Each change on its own.** The four changes are measured together; which of them
  produced a gain or a loss in a cell is not separated here.
- **The cause of the `mixed-hot` loss at pipeline 16 and of the two small losses at 1 core
  and pipeline 16**, and how much of the `get-hot` tail at 4 cores belongs to the load
  generator.
- **Three runs per server.** A difference smaller than the spread of three runs is reported
  as overlap; more runs could rank some of those cells.
- **`main` after `77b89fe`.** `main` moved while these runs were taken (membership changes
  for replicated nodes, #87 to #93, which also touch the server's worker and connection
  code); the later `main` was not measured.
- A Valkey cluster, latency at a fixed rate, more than 150 connections and values other
  than 32 bytes were not measured in this round.

### Reproducing these results

The commands in the order they ran, the conditions of every invocation and the test order
are in the
[README of the results](../bench/baselines/2026-12-30-docker-desktop-combined/README.md).
The tables come from the committed files:

```sh
python3 bench/baselines/2026-12-30-docker-desktop-combined/tables.py
```

## A two-hour run with overwrites and expiry, 2026-12-31

The test that was disturbed on 2026-12-28, repeated with nothing else running in the VM:
4,000,000 keys, then two hours of `SET` with a 5 s TTL, `SET` with a TTL of one hour and
values of 20 to 430 bytes, and `GET`, 1 : 1 : 2, from 150 connections at pipeline 1, with
throughput and latency recorded every second and the server's memory sampled every second.
2 server cores; ShardcoreDB is `main` at `77b89fe`, default build, the binary of the
[combined figures](#the-four-performance-changes-together-2026-12-30); Valkey 9.2.2 is one
process with `io-threads 2`. **One run per server, in the same night, three hours apart**:
there is no run-to-run spread to compare a difference with. Laptop VM figures (Apple M1 Pro,
Docker Desktop, 8 vCPUs); they say nothing about more than 4 cores or about real Linux
hardware. Conditions, commands and every table are in
[`2026-12-31-docker-desktop-longrun/`](../bench/baselines/2026-12-31-docker-desktop-longrun/README.md).

Both runs count as results by the conditions set for them: no container of other work was
running at the start, at the end or in any once-a-minute sample (those of other work were
paused), and the Mac logged no sleep, wake, thermal or CPU limit event. The Mac itself was
not idle, and less so during ShardcoreDB's run: see below.

Every figure is the median of the per-second values of 5 minutes; the range is that of the
24 five-minute medians of the run.

| | ShardcoreDB | Valkey `io-threads 2` |
|---|---:|---:|
| load, local time | 00:18:56 to 02:18:56 | 03:24:24 to 05:24:24 |
| requests answered | 2,148,832,067 | 1,019,848,586 |
| throughput, ops/s: median of the run | 305,388 | 143,282 |
| throughput, 5-minute medians | 284,426 to 321,706 | 134,894 to 147,856 |
| p50, 5-minute medians, ms | 0.423 to 0.463 | 1.003 to 1.087 |
| p99, 5-minute medians, ms | 1.063 to 1.507 | 1.319 to 1.559 |
| p99.9, 5-minute medians, ms | 2.027 to 3.119 | 1.891 to 2.503 |
| highest per-second p99, ms | 14.65 | 12.99 |
| RSS, MiB: first and last 5 minutes | 498.6, 489.4 | 943.1, 647.0 |
| `used_memory`, MiB: first and last 5 minutes | 478.5, 462.6 | 618.4, 619.9 |
| keys held: first and last 5 minutes | 2,439,439, 2,376,713 | 3,196,335, 3,020,917 |
| memtier CPU, share of its 6 vCPUs | 70% | 26% |
| macOS load average (1 min) during the run: median, highest | 9.4, 13.3 | 5.6, 11.5 |

### Drift from the first to the last 30 minutes

| median of | ShardcoreDB: first, last, change | Valkey: first, last, change |
|---|---:|---:|
| ops/s | 314,036, 291,380, -7.2% | 137,443, 145,526, +5.9% |
| p50 ms | 0.439, 0.455, +3.6% | 1.071, 1.015, -5.2% |
| p99 ms | 1.087, 1.359, +25.0% | 1.479, 1.359, -8.1% |
| p99.9 ms | 2.095, 2.815, +34.4% | 2.175, 2.039, -6.3% |
| RSS MiB | 498.5, 490.5, -1.6% | 660.5, 647.3, -2.0% |
| `used_memory` MiB | 476.1, 464.0, -2.5% | 618.5, 620.0, +0.2% |

What was seen:

- **ShardcoreDB** held 311,800 to 321,700 ops/s for the first 50 minutes, then fell in
  steps to 284,400 to 295,500 in the last 20 minutes; p99 went from 1.06 to 1.13 ms to 1.28
  to 1.51 ms over the same time. Its memory did not grow: RSS and `used_memory` fell by 9
  and 16 MiB, with the number of keys held (2,439,000 to 2,377,000: a key written with the
  5 s TTL is held for 5 s, so fewer writes per second hold fewer keys), and the dead bytes
  of its log stayed at 85 to 87 MiB.
- **Valkey** ran at 134,900 to 137,600 ops/s for the first 25 minutes and at 144,300 to
  147,900 from minute 26 to the end, with p99 at 1.32 to 1.44 ms there. Its RSS rose to
  975 MiB in the first 7 minutes, came down to 660 MiB by minute 15 and stayed at 647 MiB;
  `used_memory` stayed at 618 to 621 MiB throughout.
- The ratio of the two throughputs is 2.28 in the first 30 minutes, 2.00 in the last 30
  and 2.13 over the whole runs. With one run per server at different hours this is one
  observation, not a ranked difference.

**What is not known.** Why ShardcoreDB slowed down after 50 minutes, why Valkey sped up
after 25, and why Valkey's RSS was higher in its first 15 minutes were not investigated.
The runs give no way to tell a change inside a server from a change of the machine under
it: the Mac's load was higher during ShardcoreDB's run (median 9.4 against 5.6), that run
kept memtier at 70% of its vCPUs (at 70% the harness marks a cell as client-bound: the
figure may be a lower bound), memtier's own memory grows through a two-hour run (1.2 GB by
the end of Valkey's, where it was read), and there is one run per server. The run of
2026-12-28, which was disturbed, held 310,000 to 320,000 ops/s for ShardcoreDB for 117
minutes on the build of that day; it does not settle the question either. Nothing here
shows a leak or a growing backlog in either server: memory was flat or falling in both.

### Dips

A dip is a second with less than 90% of the median throughput of its own 5 minutes;
seconds at most 10 s apart are one dip.

| minutes | ShardcoreDB: seconds below 90%, below 75%, lowest second ops/s | Valkey: seconds below 90%, below 75%, lowest second ops/s |
|---|---:|---:|
| 0 to 30 | 148, 7, 186,334 | 134, 6, 83,107 |
| 30 to 60 | 186, 11, 185,965 | 145, 6, 97,493 |
| 60 to 90 | 292, 53, 99,670 | 152, 6, 95,587 |
| 90 to 120 | 372, 74, 99,067 | 144, 5, 105,703 |
| whole run | 998 of 7,200 s in 260 dips | 575 of 7,200 s in 281 dips |

- Valkey's dips are spread evenly over its run and shallow: 260 of 281 have their lowest
  second at 75% to 90% of the median, none goes below 50%, and 129 last one second.
- ShardcoreDB's dips are as frequent as Valkey's in its first hour and become more frequent
  and deeper in the second: 7 dips go below 50% of the median, the lowest two seconds are
  99,670 ops/s at 01:20:14 (p99 10.1 ms) and 99,067 at 01:51:33 (p99 14.7 ms). The highest
  per-second p99.9 of the run is 67 ms.
- **What the host and the VM were doing.** In every one-minute sample next to a dip no
  container of other work was running, and the VM swapped at most a few pages (ShardcoreDB:
  at most 6 pages in per minute, none out; Valkey: at most 186 in and 111 out). The busiest processes of the Mac next to the VM
  were browser processes (up to 100% of a core), `mediaanalysisd` (20% to 36% of a core in
  the samples next to 11 of the 80 dips below 75%), `ReportCrash`, `mds` and the Docker
  backend (up to 48% of a core between 01:36 and 01:49). The samples are one minute apart and the
  dips one to a few seconds long, so a sample says what ran in that minute, not what caused
  a dip; no dip is attributed to a cause. `tables.md` lists every dip with its sample.

**What this run does and does not show.** Over two hours of overwrites and expiry neither
server's memory grew, and neither stalled: no second of either run is below 83,000 ops/s.
It does not show whether ShardcoreDB's throughput falls with time under this load: the 7%
it lost may come from the server, from the load generator or from the machine, and a
second run in the other order, or a run with the load generator on more vCPUs or on another
host, is what would tell them apart.

## A plain server before and after three changes, 2026-12-31

Three recent changes are aimed at replicated nodes or at memory, but touch code a plain
server runs: one started without `--peers`. Each was measured as a pair of builds of
ShardcoreDB, interleaved, 3 runs per build, 30 s per test, each run on a fresh server, 150
connections; no other server is in these invocations. Laptop VM figures (Apple M1 Pro,
Docker Desktop, 8 vCPUs); they say nothing about more than 4 cores or about real Linux
hardware. The commits, the sha256 of every binary, conditions and commands are in
[`2026-12-31-docker-desktop-plain-cost/`](../bench/baselines/2026-12-31-docker-desktop-plain-cost/README.md);
[`tables.md`](../bench/baselines/2026-12-31-docker-desktop-plain-cost/tables.md) has
throughput, latency, RSS and CPU of every build and cell.

A ratio is the ratio of the medians of 3 runs; the two percentages after it are the
run-to-run spreads of the two builds ((highest - lowest) / median). A build is "ahead" only
when every run of it is above every run of the other and the ratio differs from 1 by more
than the larger spread; everything else is "overlap".

### The output-buffer check, and replication compiled in

- **(a)** `1993490`, the merge of #91, over `e86c67d` before it. #91 made replicated nodes
  check the output-buffer limit after each reply; on a plain server it adds a branch to the
  estimate of the reply queue and a constant parameter to `drain_inboxes`.
- **(b)** `1993490` built with the cargo feature `replication` over its default build,
  both started without `--peers`.

1,000,000 keys, 32-byte values. No cell is client-bound (memtier at 22% to 59% of its
vCPUs).

| cell | test | (a) after / before | spreads | | (b) feature / default | spreads | |
|---|---|---:|---:|---|---:|---:|---|
| 1 core, pipeline 16 | get | 1.000 | 1.0% / 1.0% | overlap | 1.000 | 1.6% / 1.0% | overlap |
| | set | 0.997 | 1.3% / 1.8% | overlap | 1.011 | 1.1% / 1.3% | overlap |
| | mixed | 0.992 | 2.6% / 0.9% | overlap | 1.008 | 0.6% / 2.6% | overlap |
| | mget16 | 0.988 | 1.8% / 1.0% | overlap | 1.012 | 1.3% / 1.8% | overlap |
| 2 cores, pipeline 16 | get | 0.999 | 1.7% / 2.0% | overlap | 0.992 | 1.0% / 1.7% | overlap |
| | set | 0.997 | 1.3% / 1.9% | overlap | 0.993 | 1.6% / 1.3% | overlap |
| | mixed | 0.993 | 1.5% / 1.1% | overlap | 1.008 | 0.7% / 1.5% | overlap |
| | mget16 | 0.981 | 2.9% / 2.5% | overlap | 1.006 | 0.6% / 2.9% | overlap |
| 1 core, pipeline 1 | get | 0.979 | 7.9% / 4.5% | overlap | 1.023 | 5.9% / 7.9% | overlap |
| | set | 1.021 | 7.0% / 6.2% | overlap | 1.000 | 2.2% / 7.0% | overlap |
| | mixed | 0.998 | 3.2% / 3.3% | overlap | 1.046 | 4.4% / 3.2% | overlap |
| | mget16 | 1.020 | 4.1% / 3.8% | overlap | 1.007 | 2.9% / 4.1% | overlap |

**Neither change has a cost these runs can see.** All 24 comparisons overlap. At pipeline
16 the ratios are 0.981 to 1.012 with spreads of 0.6% to 2.9%: a cost of 3% or more in
those cells would have shown, a smaller one would not. In pair (a) seven of the eight
pipeline-16 ratios are below 1 (the eighth is 1.000) and none is ranked; three runs per
build cannot tell a cost of 1% from none. At 1 core and pipeline 1 the spreads are 2% to
8%, so that cell only excludes a large cost. RSS is the same in all three builds within
1 MB at 1 core.

### The bound on spare batches

- **(c)** `ea5c8c3`, the merge of #97, over `9e2a975` before it. A thread keeps the emptied
  batches it hands to other threads for reuse; #97 bounds what it keeps to 4 MiB, besides
  the 64 batches there were. Batches of up to 64 KiB are kept as before; larger ones are
  now freed and allocated again more often.

The cells are those where batches are large: 4096-byte values (250,000 keys), 2 and 4
cores, pipeline 16 and 64, with `get`, `set`, `mget16` and `mset16` (16 values of 4096
bytes are 64 KiB in one command or one pipelined burst). The laptop was in use during this
slot (macOS load average up to 12.4, 22.7 and 10.8 in the three invocations), and the
run-to-run spreads are 3% to 79%.

| cell | test | before, ops/s | after, ops/s | (c) after / before | spreads | |
|---|---|---:|---:|---:|---:|---|
| 2 cores, pipeline 16 | get | 387,475 | 384,712 | 0.993 | 11.9% / 2.9% | overlap |
| | set | 400,455 | 405,939 | 1.014 | 17.1% / 13.7% | overlap |
| | mget16 | 21,067 | 19,257 | 0.914 | 32.3% / 6.0% | overlap |
| | mset16 | 24,880 | 25,618 | 1.030 | 13.4% / 8.4% | overlap |
| 4 cores, pipeline 16 | get | 636,158 † | 506,366 | 0.796 | 12.5% / 8.9% | before ahead |
| | set | 644,245 † | 571,908 | 0.888 | 18.8% / 16.4% | overlap |
| | mget16 | 28,838 | 27,295 | 0.946 | 35.2% / 28.6% | overlap |
| | mset16 | 31,696 | 24,630 | 0.777 | 78.9% / 28.9% | overlap |
| 4 cores, pipeline 64 | get | 577,790 | 608,257 | 1.053 | 6.3% / 11.0% | overlap |
| | set | 614,867 | 676,031 | 1.099 | 22.9% / 5.4% | overlap |
| | mget16 | 28,685 | 32,335 | 1.127 | 12.8% / 14.2% | overlap |
| | mset16 | 15,950 | 15,162 | 0.951 | 71.9% / 8.9% | overlap |

† memtier used 70% or more of its vCPUs in at least one run: client-bound.

**Pair (c) settles nothing.** Eleven of twelve cells overlap, with spreads so wide that a
cost or a gain of 10% would not show. One cell is ranked against the change: `get` at 4
cores and pipeline 16, 0.80, every run of the build before above every run of the build
after. It is not taken as a regression on this evidence: it is the invocation with the
busiest host (the load average of the Mac was above 8 in 11 of its 16 one-minute samples),
the server got less CPU in the runs of the build after (3.02 cores against 3.34) as did
memtier (68% against 85%), which is what a busy host does as well as what a slower server
does, and the same test at pipeline 64, with larger batches, reads 1.05 the other way.
Whether the bound costs throughput with large batches on 4 cores is open; it needs a
repeat on a quiet machine with more runs. That repeat is in
[Two of these measurements repeated](#two-of-these-measurements-repeated-2026-12-31): it
finds a loss with 4096-byte values at 4 cores, and none with 32-byte values.

### What these results do not show

- Nothing about a replicated node: every server here ran without `--peers`.
- Nothing about a cost below the spreads: about 3% at pipeline 16 and 8% at pipeline 1
  for pairs (a) and (b); pair (c) excludes very little.
- 2 cores at pipeline 1 and 4 cores were not measured for pairs (a) and (b); 1 core was not
  measured for pair (c).

## The hard output limit looked at after every reply, 2026-12-31

A connection whose client does not read is closed when it holds more replies than
`--output-buffer-hard-limit`. A plain server (one started without `--peers`) looked at
that once per iteration of a thread's loop, and one iteration can bring many replies: with
a limit of 4 MiB and no soft limit, a connection was closed holding 9 to 25 MiB in 3 of 10
runs of a test with four threads, and 20 MiB in every run of a test with one thread, where
each receive buffer of the connection added one more reply. The server now looks after
every result that another thread sends back and when the input of a receive buffer has
been parsed, so a connection is closed holding the limit and one reply more at most.

That puts a comparison on the path of every result from another thread. Two builds of
ShardcoreDB, the commit before the change (`84fa363`) and the change, interleaved, 3 runs
per build, 30 s per test, each run on a fresh server, 150 connections, pipeline 16,
1,000,000 keys, 32-byte values. Laptop VM figures (Apple M1 Pro, Docker Desktop, 8 vCPUs);
they say nothing about more than 4 cores or about real Linux hardware. The sha256 of both
binaries, conditions and commands are in
[`2026-12-31-docker-desktop-output-limit/`](../bench/baselines/2026-12-31-docker-desktop-output-limit/README.md);
[`tables.md`](../bench/baselines/2026-12-31-docker-desktop-output-limit/tables.md) has
throughput, latency, RSS and CPU of both builds in every cell.

A ratio is the ratio of the medians of 3 runs; the two percentages after it are the
run-to-run spreads of the build after and the build before ((highest - lowest) / median).
A build is "ahead" only when every run of it is above every run of the other and the ratio
differs from 1 by more than the larger spread; everything else is "overlap".

| cell | test | before, ops/s | after, ops/s | after / before | spreads | |
|---|---|---:|---:|---:|---:|---|
| 1 core, pipeline 16 | get | 1,908,202 | 1,914,426 | 1.003 | 3.6% / 4.4% | overlap |
| | set | 1,752,433 | 1,771,132 | 1.011 | 0.8% / 0.7% | after ahead |
| | mixed | 1,902,960 | 1,901,097 | 0.999 | 2.2% / 0.7% | overlap |
| | mget16 | 251,134 | 254,312 | 1.013 | 1.4% / 4.5% | overlap |
| 2 cores, pipeline 16 | get | 2,571,756 | 2,567,391 | 0.998 | 1.3% / 1.5% | overlap |
| | set | 2,380,872 | 2,378,900 | 0.999 | 0.6% / 1.1% | overlap |
| | mixed | 2,519,642 | 2,520,862 | 1.000 | 1.6% / 0.3% | overlap |
| | mget16 | 278,814 | 287,178 | 1.030 | 5.3% / 10.4% | overlap |
| 4 cores, pipeline 16 | mget16 | 492,229 † | 500,547 † | 1.017 | 1.9% / 3.6% | overlap |
| | mset16 | 444,023 † | 451,958 † | 1.018 | 2.0% / 3.3% | overlap |

† memtier used 70% or more of its vCPUs in at least one run: client-bound.

**The check has no cost these runs can see.** Nine of ten comparisons overlap, with ratios
of 0.998 to 1.030; no ratio is below 0.998. The tenth, `set` at 1 core, reads 1.011 for the
build with the check, with spreads under 1%; with one core no result comes from another
thread and nothing in the change makes `SET` faster, so it is read as what three runs can
do. A cost of about 5% would have shown in the cells at 1 and 2 cores other than `mget16`
at 2 cores, whose spreads are 5% and 10%; a cost of 1% or 2% would not.

### What these results do not show

- Nothing about a replicated node: every server here ran without `--peers`, and the
  change leaves the path of a replicated node as it was.
- The 4-core cell, where every command is split over the threads and the check runs most
  often, is client-bound for both builds (memtier at 74% to 81% of its vCPUs), and the
  laptop's load average was above 8 in 5 of its 9 one-minute samples. It shows no loss, but
  a server that had become slower could hide behind the load generator there; it needs a
  repeat with the load generator on more vCPUs or on another host. The cell was measured
  again with 5 runs per build, still client-bound, in
  [Two of these measurements repeated](#two-of-these-measurements-repeated-2026-12-31).
- `get`, `set` and `mixed` at 4 cores, and pipeline 1, were not measured.
- The limit itself is checked by the tests of the server, not by these runs: no connection
  here comes near it.
- Nothing beyond 4 cores, and nothing about real Linux hardware.

## Two of these measurements repeated, 2026-12-31

Two results of the sections above were left open: whether the bound on spare batches (#97)
costs `get` throughput with 4096-byte values at 4 cores (0.796, in a cell with wide
spreads), and whether the hard output limit looked at after every reply (#104) costs
anything at 4 cores. Both were measured again on a plain server, with the same four
binaries, 5 runs per build, interleaved, 30 s per test, each run on a fresh server, 150
connections, pipeline 16. Laptop VM figures (Apple M1 Pro, Docker Desktop, 8 vCPUs); they
say nothing about more than 4 cores or about real Linux hardware. The sha256 of the
binaries, conditions and commands are in
[`2026-12-31-docker-desktop-plain-cost-repeat/`](../bench/baselines/2026-12-31-docker-desktop-plain-cost-repeat/README.md);
[`tables.md`](../bench/baselines/2026-12-31-docker-desktop-plain-cost-repeat/tables.md) has
throughput, latency, RSS and CPU of every build and cell.

A ratio is the ratio of the medians of 5 runs; the two percentages after it are the
run-to-run spreads of the build after and the build before ((highest - lowest) / median).
A build is "ahead" only when every run of it is above every run of the other and the ratio
differs from 1 by more than the larger spread; everything else is "overlap".

### The bound on spare batches, again

`ea5c8c3`, the merge of #97, over `9e2a975` before it.

| values | cell | test | before, ops/s | after, ops/s | after / before | spreads | |
|---|---|---|---:|---:|---:|---:|---|
| 4096 bytes | 4 cores | get | 676,810 † | 591,175 † | 0.873 | 3.4% / 2.5% | before ahead |
| | | set | 677,003 | 655,528 | 0.968 | 1.6% / 2.2% | before ahead |
| | | mixed | 703,294 † | 632,926 † | 0.900 | 8.8% / 3.4% | before ahead |
| | | mget16 | 33,789 | 34,600 | 1.024 | 7.0% / 7.2% | overlap |
| | | mset16 | 36,633 | 35,509 | 0.969 | 13.7% / 17.3% | overlap |
| | 2 cores, first | get | 245,170 | 270,464 | 1.103 | 53.3% / 85.5% | overlap |
| | | set | 187,761 | 198,761 | 1.059 | 105.9% / 72.2% | overlap |
| | | mixed | 167,816 | 199,795 | 1.191 | 113.2% / 82.3% | overlap |
| | | mget16 | 4,941 | 5,682 | 1.150 | 77.6% / 14.8% | overlap |
| | | mset16 | 16,118 | 15,168 | 0.941 | 74.8% / 17.2% | overlap |
| | 2 cores, second | get | 344,610 | 340,045 | 0.987 | 21.8% / 36.4% | overlap |
| | | set | 355,044 | 356,232 | 1.003 | 21.8% / 39.2% | overlap |
| | | mixed | 325,950 | 353,847 | 1.086 | 17.2% / 41.1% | overlap |
| | | mget16 | 12,318 | 13,497 | 1.096 | 65.5% / 74.2% | overlap |
| | | mset16 | 16,403 | 17,032 | 1.038 | 83.2% / 36.3% | overlap |
| | 1 core | get | 409,415 | 407,363 | 0.995 | 5.5% / 7.1% | overlap |
| | | set | 291,109 | 287,226 | 0.987 | 8.0% / 5.1% | overlap |
| | | mixed | 422,324 | 425,465 | 1.007 | 11.8% / 13.3% | overlap |
| | | mget16 | 16,360 | 16,675 | 1.019 | 17.0% / 9.3% | overlap |
| 32 bytes | 4 cores | get | 2,761,909 † | 2,850,533 † | 1.032 | 3.1% / 5.4% | overlap |
| | | set | 2,549,278 † | 2,526,600 † | 0.991 | 4.3% / 5.7% | overlap |
| | | mixed | 2,650,520 † | 2,666,116 † | 1.006 | 2.2% / 1.5% | overlap |
| | | mget16 | 493,989 † | 490,790 † | 0.994 | 1.9% / 3.4% | overlap |
| | 2 cores, first | get | 2,054,594 | 2,201,920 | 1.072 | 25.1% / 20.6% | overlap |
| | | set | 2,014,763 | 2,045,200 | 1.015 | 19.7% / 13.2% | overlap |
| | | mixed | 2,145,948 | 2,172,114 | 1.012 | 12.3% / 19.0% | overlap |
| | | mget16 | 248,240 | 233,754 | 0.942 | 16.8% / 31.2% | overlap |
| | 2 cores, second | get | 2,425,125 | 2,411,744 | 0.994 | 4.1% / 3.5% | overlap |
| | | set | 2,240,406 | 2,248,483 | 1.004 | 3.8% / 1.9% | overlap |
| | | mixed | 2,390,889 | 2,355,087 | 0.985 | 4.5% / 5.0% | overlap |
| | | mget16 | 279,201 | 271,108 | 0.971 | 4.5% / 2.5% | overlap |

† memtier used 70% or more of its vCPUs in at least one run: client-bound.

**With 4096-byte values at 4 cores the bound costs throughput, and the earlier 0.796 for
`get` is confirmed as a loss, though not as its size:** the repeat reads 0.873, every run
of the build after is below every run of the build before, and the spreads are 3.4% and
2.5% where they were 12.5% and 8.9%. `mixed` (0.900) and `set` (0.968) are behind in the
same way. How large the loss of the server is stays open: in `get` and `mixed` both builds
are client-bound, the build before more so (memtier at 88% and 86% of its vCPUs, against
75% and 76%).

**With 32-byte values no loss is seen.** At 4 cores all four tests overlap, with ratios of
0.991 to 1.032, but both builds are client-bound (80% to 82%), so a slower server could
hide behind the load generator. At 2 cores, where nothing is client-bound, the first
invocation has spreads of 12% to 31% and decides nothing (the load average of the Mac went
up to 30 in it); the second has 1.9% to 5.0% and overlaps in every test. One of its tests
is close to the line: in `mget16` every run of the build after is below every run of the
build before, by a ratio of 0.971, which is less than the larger spread.

With 4096-byte values at 1 core all four tests overlap, with spreads of 5% to 17%.
**With 4096-byte values at 2 cores nothing is decided**: the cell was measured twice, with
spreads of 15% to 113% and of 17% to 83%, and a loss as large as the one at 4 cores would
not show in either.

Why the loss appears with large values at 4 cores was not investigated here. The cause and
the repair are in
[The bound on spare batches: cause and repair, 2027-01-01](#the-bound-on-spare-batches-cause-and-repair-2027-01-01).

### The hard output limit, again

`7bc82f0`, the merge of #104, over `84fa363` before it. 1,000,000 keys, 32-byte values, 4
cores.

| test | before, ops/s | after, ops/s | after / before | spreads | |
|---|---:|---:|---:|---:|---|
| mget16 | 495,732 † | 494,806 † | 0.998 | 5.1% / 1.6% | overlap |
| mset16 | 457,813 † | 457,587 † | 1.000 | 3.3% / 2.9% | overlap |
| get | 2,351,478 † | 2,375,131 † | 1.010 | 5.8% / 6.6% | overlap |
| set | 2,177,720 † | 2,137,823 † | 0.982 | 2.2% / 4.6% | overlap |

**No cost is seen at 4 cores, and the cell is still client-bound.** All four tests overlap,
for both builds with memtier at 74% to 80% of its vCPUs (medians). The load generator had 4
vCPUs, as before: the VM has 8 and the server uses the other 4. A slower server could still
hide behind it.

### What these results do not show

- The size of the loss with large values: that needs a load generator with room to spare,
  on another host.
- Whether the loss with 4096-byte values exists at 2 cores.
- Value sizes between 32 and 4096 bytes, and other pipeline depths than 16. The earlier
  cell at 4 cores and pipeline 64 was not repeated.
- A quiet laptop: every invocation started with the load average of the Mac below 8, but it
  was above 8 in 47% to 96% of the samples of every invocation except the one at 1 core.
  A 4-core cell brings it there by itself.
- Nothing about a replicated node, nothing beyond 4 cores, and nothing about real Linux
  hardware.

## The bound on spare batches: cause and repair, 2027-01-01

A thread keeps the batches it has emptied to hand them over again. #97 bounded what it
keeps to 4 MiB, and that costs a plain server throughput with 4096-byte values at 4 cores
([measured twice](#the-bound-on-spare-batches-again)). This section says why, and compares
two repairs. Laptop VM figures (Apple M1 Pro, Docker Desktop, 8 vCPUs); they say nothing
about more than 4 cores or about real Linux hardware. Every server ran without `--peers`,
150 connections, pipeline 16, 30 s per test, builds interleaved, a fresh server per run.
Binaries, conditions, commands and all tables are in
[`2027-01-01-docker-desktop-spare-batches/`](../bench/baselines/2027-01-01-docker-desktop-spare-batches/README.md).

The builds differ only in what a thread may keep of emptied batches:

- **old**: 64 batches of up to 1 MiB and no bound in bytes, as before #97;
- **main**: 4 MiB, `63641ef`, before the change;
- **8 MiB** and **16 MiB**: main with only the constant raised;
- **hand-back**: 16 MiB, and a thread gives the batches it was handed beyond those it
  handed over back to the thread they came from. This is the change that was made.

### The cause

A batch keeps the size of the most it has carried, and with 4096-byte values many are of
256 KiB to 1 MiB. A thread that goes round its loop more often than another hands it more
batches than it gets back, so they pile up with the slower thread, which frees what it has
no room for, while the faster one allocates new ones and grows them again. That happens
under every limit, and under 4 MiB more often than under the old one. Each batch that is
grown again is made of pages the kernel has to clear. Counted with an instrumented build on
a machine in use, per 1,000 requests (medians of 5 runs of 8 s, of 2 for hand-back; the
ranges are in the README):

| 4096-byte values | old | main | 16 MiB | hand-back |
|---|---:|---:|---:|---:|
| get: batches freed | 7.4 | 10.0 | 11.0 | 2.9 |
| get: MiB freed with them | 2.2 | 3.0 | 2.6 | 1.5 |
| get: page faults of the server | 240 | 307 | 287 | 200 |
| mixed: batches freed | 7.8 | 9.8 | 9.3 | 2.2 |
| mixed: MiB freed with them | 2.0 | 2.8 | 2.3 | 1.1 |
| mixed: page faults of the server | 113 | 188 | 108 | 98 |

The page faults are higher on main than with the old limit in every run of `get` and
`mixed`; the ranges of the batches freed overlap. The hand-back frees fewer batches and
fewer MiB than main in every run. The counts do not tell main from 16 MiB for `get`, where
the runs of 16 MiB range from 156 to 299 page faults; for that the throughput below is the
evidence. The kernel time of the server, recorded with the
throughput, agrees: per `get` it is 2.75 µs for old, 2.99 µs for main, 2.84 µs for 16 MiB and
2.77 µs for the hand-back in the first invocation, and 2.87 µs for old, 3.20 µs for main,
3.15 µs for 8 MiB and 2.87 µs for the hand-back in the third. The user time differs less and
in no fixed order.

With 32-byte values the bound in bytes is not reached by `get`, `set` and `mixed`: what is
freed there is freed by the number of 64, batches are of under 64 KiB, and the server takes
less than one page fault per 1,000 requests. That is why no loss was seen with them.

### Throughput with 4096-byte values at 4 cores

Three invocations, 250,000 keys. A ratio is the ratio of the medians over main; the
percentages are the spreads of the build and of main. By the rule of the sections above
(every run of one build above every run of the other, and a ratio that differs from 1 by
more than the larger spread) **every one of these comparisons reads "overlap"**: the laptop
was in use, and the spreads are 3% to 57%. In brackets is the number of rounds in which the
build was above main; the runs of one round follow each other within a few minutes, so a
busy quarter of an hour disturbs them alike.

| 4096-byte values, over main | main, ops/s | old | 8 MiB | 16 MiB | hand-back |
|---|---:|---:|---:|---:|---:|
| first, get | 471,586 | 1.099 † (5 of 5) | | 1.085 † (5 of 5) | 1.126 † (5 of 5) |
| first, mixed | 498,893 † | 1.101 † (5 of 5) | | 1.119 † (5 of 5) | 1.071 † (5 of 5) |
| first, set | 515,871 | 1.052 (3 of 5) | | 1.093 (5 of 5) | 1.082 (4 of 5) |
| second, get | 498,810 † | | 1.009 † (3 of 5) | 1.065 † (4 of 5) | |
| second, mixed | 528,998 † | | 1.017 † (5 of 5) | 1.052 † (4 of 5) | |
| second, set | 538,576 | | 1.043 (5 of 5) | 1.010 (2 of 5) | |
| third, get | 447,767 | 1.083 † (6 of 6) | 1.004 † (3 of 6) | | 1.093 † (5 of 6) |
| third, mixed | 463,439 | 1.078 † (6 of 6) | 1.055 † (4 of 6) | | 1.124 † (6 of 6) |

† memtier used 70% or more of its vCPUs in at least one run of the build: client-bound.

- **The loss is there again**: main is below the old limit in all 22 rounds of `get` and
  `mixed`.
- **The bound is the cause.** The build that differs from main only in the constant, at
  16 MiB, is above main in every round of the first invocation and level with the old
  limit there (0.987 for `get`, 1.016 for `mixed`, 1.039 for `set`). In the second it is
  above main in `get` and `mixed` in every round but the first, in which the load of the
  Mac went from 8 to 35 while that build was measured.
- **8 MiB is not enough**: `get` stays at 1.009 and 1.004 of main.
- **The hand-back brings the throughput back**: it is above main in 21 of 22 rounds of
  `get` and `mixed`, and at 0.973 to 1.043 of the old limit.

How large the loss of the server was stays open, as before: the faster builds are
client-bound in `get` and `mixed`.

### Why not only the constant

On a plain server the constant alone would do. On a replicated node it does not: a
connection is handed the replies that one turn of the log releases in one batch per thread,
and these pile up on the connection's thread. The two memory tests of
`crates/shardcoredb/tests/backpressure.rs` on a replicated node of 4 threads, 8 rounds per
build, interleaved, on a busy machine; resident memory grew by:

| MiB, lowest to highest | main | 8 MiB | 16 MiB | hand-back | allowed |
|---|---:|---:|---:|---:|---:|
| clients that did not read have read everything | 13 to 16 | 16 to 18 | 20 to 32 | 13 to 18 | 36 |
| batches kept after clients read large replies | 16 to 19 | 19 to 25 | 30 to 41 | 16 to 19 | 24 |

With 16 MiB alone the first test also failed in a run of the whole suite (39 MiB where 36
were allowed). With the hand-back both hold with the bounds they had.

### Memory

What a thread holds of emptied batches, kept or on their way back, is at most 16 MiB and 64
batches, so **64 MiB at most for a server of 4 threads**, where it was 16 MiB since #97 and
256 MiB before it. It does not grow with the connections or with time. What is kept is not
given back while the server is idle. Resident size of the plain server with 250,000 keys of
4096 bytes, in MiB, the highest under `mixed` and 10 s after the load ended:

| | old | main | 8 MiB | 16 MiB | hand-back |
|---|---:|---:|---:|---:|---:|
| under `mixed` | 1,181 to 1,191 | 1,123 to 1,126 | 1,146 | 1,171 | 1,154 and 1,159 |
| 10 s after the load | 1,166 to 1,177 | 1,120 | 1,140 | 1,160 and 1,166 | 1,151 and 1,156 |

So in this load the repair takes back about 30 to 36 MiB of the 46 to 57 MiB that #97 had
saved for the whole process. (One to three rounds per build, over three sets.)

### What these results do not show

- The size of the loss, or of the gain, with a load generator that has room to spare.
- **Throughput of the repair with 32-byte values: not measured.** Counted, it frees fewer
  batches there than before (0.1 to 0.2 per 1,000 requests), and [no loss was seen from the
  bound itself](#the-bound-on-spare-batches-again).
- 2 cores with 4096-byte values: [two attempts](#the-bound-on-spare-batches-again) had
  spreads of 15% to 113%, and it was not measured again.
- Value sizes between 32 and 4096 bytes, and other pipeline depths than 16.
- The throughput of a replicated node, anything beyond 4 cores, and real Linux hardware.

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
