# Measurement of a release

ShardcoreDB at `558477cab8f3f812da07cc431d4bb8d7b2c410d2`, "before" is `e782384`.

| part | what | cells done | when | minutes | load average of the host: lowest / mean / highest |
|---|---|---|---|---:|---|
| `build` | Builds | 2 of 2 | 2027-01-02 04:45 to 2027-01-02 04:47 | 1 | 5.9 / 7.0 / 7.8 |
| `before-after` | e782384 against this commit, atomic and split | 12 of 12 | 2027-01-02 04:48 to 2027-01-02 05:48 | 60 | 3.5 / 7.7 / 12.4 |
| `headline` | Against Valkey, and memory per key | 12 of 12 | 2027-01-02 05:49 to 2027-01-02 06:31 | 41 | 3.7 / 6.6 / 12.5 |
| `hotkey-50` | Latency with a hot key at 50% of the peak | 6 of 6 | 2027-01-02 06:32 to 2027-01-02 07:08 | 36 | 3.4 / 8.0 / 16.6 |
| `snapshot` | A snapshot under load | 6 of 6 | 2027-01-02 07:10 to 2027-01-02 07:35 | 25 | 4.3 / 8.5 / 12.0 |
| `hotkey-80` | Latency with a hot key at 80% of the peak | 6 of 6 | 2027-01-02 07:36 to 2027-01-02 08:13 | 37 | 3.9 / 6.9 / 10.9 |

**Missing:** nothing.

Binaries (sha256):

- `docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1`: `16a7c224463d083e618bb083e2d4fc15fab6b2566ee8a0f526c5aa1b0679bced`
- `scbench-shardcoredb-base:local`: `572523f955769ce568d629b3afc78f20f8ba83b86f30f325a75e2fc5cd0f3040`
- `scbench-shardcoredb-split:local`: `292a65cedd5b1800afe8a99b02679043866551c1d8eadd02bb65da4d9c65df91`
- `scbench-shardcoredb:local`: `292a65cedd5b1800afe8a99b02679043866551c1d8eadd02bb65da4d9c65df91`
- `valkey/valkey:9.2.2`: `3ff5103e04a53e6b5d01345fc7d0b35e8a2354dfc0d2783a2084ff906f3b233a`

Notes of the run:

- 2027-01-02 04:46 build/dragonfly: FAILED: memory.sh ended with status 1; error: preflight failed

## Before and after, atomic and split

ops/s, median over the runs [lowest..highest]. "Before" is `e782384`. † marks a side with a run in which memtier used 70% or more of its CPUs: a lower bound. A cell is called slower or faster only if the runs do not overlap and the ratio differs from 1 by more than the spread of the runs.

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

- Slower, `atomic` against before: `mget16` at 2 cores, pipeline 1 (0.84), `mset16` at 2 cores, pipeline 1 (0.72), `mset16` at 4 cores, pipeline 1 (0.88).
- Slower, `split` against before: `mset16` at 2 cores, pipeline 1 (0.90).
- Slower, `atomic` against `split`: `mget16` at 2 cores, pipeline 1 (0.81), `mset16` at 2 cores, pipeline 1 (0.80), `mget16` at 4 cores, pipeline 1 (0.86), `mset16` at 4 cores, pipeline 1 (0.88).

## Against Valkey, pipeline 1

| cores | test | `shardcoredb` | `valkey` | `shardcoredb` / `valkey` | |
|---:|---|---:|---:|---:|---|
| 1 | get | 197,741 | 130,564 | 1.51 | ahead |
| 1 | set | 194,147 | 123,132 | 1.58 | ahead |
| 1 | mixed | 194,482 | 136,221 | 1.43 | ahead |
| 2 | get | 344,474 † | 154,134 | 2.23 | ahead |
| 2 | set | 346,872 † | 148,402 | 2.34 | ahead |
| 2 | mixed | 346,540 † | 155,178 | 2.23 | ahead |
| 4 | get | 349,217 † | 271,737 † | 1.29 | ahead |
| 4 | set | 346,572 † | 268,424 † | 1.29 | ahead |
| 4 | mixed | 352,110 † | 271,390 † | 1.30 | ahead |

### In full

Throughput, ops/s (commands per second), median [min..max] over the runs:

| cores | conns | pipeline | value B | test | rate | `shardcoredb` ops/s | other | other ops/s | `shardcoredb` / other | ranked | keys/s `shardcoredb` | keys/s other |
|---:|---:|---:|---:|---|---:|---:|---|---:|---:|---|---:|---:|
| 1 | 150 | 1 | 32 | get |  | 197,741 [181,948..199,482] | `valkey-io1` | 130,564 [130,551..134,550] | 1.51 | `shardcoredb` |  |  |
| 1 | 150 | 1 | 32 | mixed |  | 194,482 [189,892..195,302] | `valkey-io1` | 136,221 [130,984..136,454] | 1.43 | `shardcoredb` |  |  |
| 1 | 150 | 1 | 32 | set |  | 194,147 [187,792..196,324] | `valkey-io1` | 123,132 [119,749..123,435] | 1.58 | `shardcoredb` |  |  |
| 2 | 150 | 1 | 32 | get |  | 344,474 [343,556..347,811] † | `valkey-io2` | 154,134 [153,580..154,823] | 2.23 | `shardcoredb` (one †) |  |  |
| 2 | 150 | 1 | 32 | mixed |  | 346,540 [341,999..352,773] † | `valkey-io2` | 155,178 [152,635..157,419] | 2.23 | `shardcoredb` (one †) |  |  |
| 2 | 150 | 1 | 32 | set |  | 346,872 [342,547..347,000] † | `valkey-io2` | 148,402 [148,102..149,664] | 2.34 | `shardcoredb` (one †) |  |  |
| 4 | 150 | 1 | 32 | get |  | 349,217 [348,920..351,765] † | `valkey-io3` | 271,737 [269,353..275,357] † | 1.29 | `shardcoredb` (both †) |  |  |
| 4 | 150 | 1 | 32 | mixed |  | 352,110 [348,405..358,232] † | `valkey-io3` | 271,390 [265,602..277,170] † | 1.30 | `shardcoredb` (both †) |  |  |
| 4 | 150 | 1 | 32 | set |  | 346,572 [342,222..356,464] † | `valkey-io3` | 268,424 [257,708..269,371] † | 1.29 | `shardcoredb` (both †) |  |  |

Latency, memory and CPU, median [min..max] over the runs:

| cores | conns | pipeline | value B | test | rate | server | runs | ops/s | p50 ms | p99 ms | p99.9 ms | RSS MB | server CPU (cores) | client CPU, median (max) |
|---:|---:|---:|---:|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 150 | 1 | 32 | get |  | `shardcoredb` | 3 | 197,741 | 0.743 [0.735..0.799] | 1.447 [1.375..1.583] | 3.695 [2.367..4.703] | 80 | 0.98 | 28% (28%) |
| 1 | 150 | 1 | 32 | get |  | `valkey-io1` | 3 | 130,564 | 1.087 [1.071..1.103] | 2.223 [2.143..2.223] | 3.839 [2.815..8.255] | 128 | 0.98 | 24% (24%) |
| 1 | 150 | 1 | 32 | mixed |  | `shardcoredb` | 3 | 194,482 | 0.743 [0.743..0.759] | 1.447 [1.447..1.471] | 5.215 [3.951..5.695] | 80 | 0.98 | 28% (28%) |
| 1 | 150 | 1 | 32 | mixed |  | `valkey-io1` | 3 | 136,221 | 1.055 [1.047..1.103] | 2.127 [2.095..2.207] | 2.911 [2.863..3.551] | 128 | 0.99 | 24% (24%) |
| 1 | 150 | 1 | 32 | set |  | `shardcoredb` | 3 | 194,147 | 0.759 [0.743..0.775] | 1.479 [1.375..1.495] | 2.943 [2.063..3.455] | 80 | 0.99 | 28% (28%) |
| 1 | 150 | 1 | 32 | set |  | `valkey-io1` | 3 | 123,132 | 1.159 [1.151..1.191] | 2.351 [2.335..2.431] | 9.343 [3.951..9.407] | 128 | 0.98 | 22% (23%) |
| 2 | 150 | 1 | 32 | get |  | `shardcoredb` | 3 | 344,474 | 0.431 [0.423..0.439] | 0.975 [0.911..0.975] | 2.639 [1.735..3.311] | 86 | 1.94 | 77% (78%) † |
| 2 | 150 | 1 | 32 | get |  | `valkey-io2` | 3 | 154,134 | 0.959 [0.951..0.959] | 1.327 [1.263..1.335] | 2.863 [2.431..3.119] | 129 | 1.99 | 27% (28%) |
| 2 | 150 | 1 | 32 | mixed |  | `shardcoredb` | 3 | 346,540 | 0.431 [0.431..0.439] | 0.919 [0.911..0.943] | 2.335 [1.799..2.831] | 86 | 1.96 | 77% (78%) † |
| 2 | 150 | 1 | 32 | mixed |  | `valkey-io2` | 3 | 155,178 | 0.951 [0.943..0.959] | 1.271 [1.271..1.527] | 2.751 [2.719..5.983] | 129 | 1.98 | 26% (27%) |
| 2 | 150 | 1 | 32 | set |  | `shardcoredb` | 3 | 346,872 | 0.431 [0.431..0.439] | 0.967 [0.951..0.967] | 2.047 [1.967..2.063] | 86 | 1.96 | 77% (78%) † |
| 2 | 150 | 1 | 32 | set |  | `valkey-io2` | 3 | 148,402 | 0.983 [0.983..0.991] | 1.343 [1.335..1.415] | 5.151 [2.831..6.879] | 129 | 1.99 | 26% (27%) |
| 4 | 150 | 1 | 32 | get |  | `shardcoredb` | 3 | 349,217 | 0.335 [0.327..0.335] | 1.719 [1.663..1.767] | 3.679 [3.647..3.791] | 94 | 3.25 | 92% (92%) † |
| 4 | 150 | 1 | 32 | get |  | `valkey-io3` | 3 | 271,737 | 0.535 [0.527..0.543] | 1.063 [1.063..1.191] | 4.223 [3.631..5.439] | 129 | 2.98 | 75% (76%) † |
| 4 | 150 | 1 | 32 | mixed |  | `shardcoredb` | 3 | 352,110 | 0.335 [0.327..0.335] | 1.663 [1.623..1.671] | 3.231 [2.943..3.343] | 94 | 3.28 | 93% (93%) † |
| 4 | 150 | 1 | 32 | mixed |  | `valkey-io3` | 3 | 271,390 | 0.527 [0.527..0.535] | 1.079 [0.951..1.255] | 4.671 [3.503..5.023] | 129 | 2.98 | 75% (76%) † |
| 4 | 150 | 1 | 32 | set |  | `shardcoredb` | 3 | 346,572 | 0.335 [0.319..0.335] | 1.767 [1.743..1.871] | 3.727 [3.295..4.319] | 94 | 3.21 | 92% (93%) † |
| 4 | 150 | 1 | 32 | set |  | `valkey-io3` | 3 | 268,424 | 0.543 [0.527..0.543] | 1.327 [1.143..1.807] | 5.535 [4.063..5.791] | 129 | 2.97 | 75% (75%) † |

Memory after the load of the main key set:

| cores | value B | keys | server | runs | RSS after load, MB | RSS empty, MB | bytes per key (RSS) |
|---:|---:|---:|---|---:|---:|---:|---:|
| 1 | 32 | 1,000,000 | `shardcoredb` | 3 | 80 [80..80] | 2.1 | 82.1 [81.9..82.2] |
| 1 | 32 | 1,000,000 | `valkey-io1` | 3 | 130 [130..130] | 11.6 | 123.8 [123.8..123.8] |
| 2 | 32 | 1,000,000 | `shardcoredb` | 3 | 85 [85..85] | 2.1 | 87.3 [87.3..87.3] |
| 2 | 32 | 1,000,000 | `valkey-io2` | 3 | 131 [131..131] | 12.5 | 124.4 [124.3..124.4] |
| 4 | 32 | 1,000,000 | `shardcoredb` | 3 | 94 [94..94] | 2.1 | 96.4 [95.9..96.5] |
| 4 | 32 | 1,000,000 | `valkey-io3` | 3 | 132 [131..132] | 12.8 | 124.6 [124.2..124.7] |

## Memory per key

# Memory release-558477c/headline/memory-run1 + release-558477c/headline/memory-run2 + release-558477c/headline/memory-run3

Up to 3 repeat(s) per cell, each in a fresh server; keys are 16B; loaded over 100 connections, every key written once. Values are the median over repeats; spread = half-range as ±%, with the full (max-min)/mean in parentheses.

Value content: random (`random` = random bytes, `repeat` = one repeated byte). Baseline for relative cost: `shardcoredb` (recorded with the results).

- payload = key bytes + value bytes of every key stored.
- memory (RSS) = RSS after the load - RSS of the empty server; memory (used_memory) = the same from the server's own `INFO` figure.
- bytes/key = memory / keys; overhead B/key = bytes/key (RSS) - payload per key; ratio = bytes/key (RSS) / payload per key.
- efficiency = payload / memory: the share of the server's memory that is the user's data. Above 100% the server stores the values in less than their size.
- overhead % = (memory - payload) / payload.
- vs `shardcoredb` = memory (RSS) / memory (RSS) of `shardcoredb` in the same cell - 1.
- MB = 2^20 bytes.

## memory: efficiency (payload / memory by RSS)

| keys | value B | content | TTL | dragonfly | shardcoredb | valkey |
|---|---|---|---|---|---|---|
| 1,000,000 | 8 | random | yes | 24.0% | 38.4% | 26.1% |
| 1,000,000 | 32 | random | yes | 36.4% | 55.2% | 38.7% |
| 1,000,000 | 128 | random | yes | 63.0% | 78.8% | 56.9% |
| 1,000,000 | 1024 | random | yes | 92.4% | 96.2% | 75.6% |
| 1,000,000 | mixed | random | yes | 59.2% | 76.7% | 61.0% |

## memory: cost relative to shardcoredb (memory by RSS)

| keys | value B | content | TTL | dragonfly | valkey |
|---|---|---|---|---|---|
| 1,000,000 | 8 | random | yes | +59.9% | +47.3% |
| 1,000,000 | 32 | random | yes | +51.9% | +42.7% |
| 1,000,000 | 128 | random | yes | +24.9% | +38.4% |
| 1,000,000 | 1024 | random | yes | +4.2% | +27.3% |
| 1,000,000 | mixed | random | yes | +29.5% | +25.6% |

## memory: bytes per key (RSS)

| keys | value B | content | TTL | dragonfly | shardcoredb | valkey |
|---|---|---|---|---|---|---|
| 1,000,000 | 8 | random | yes | 100 | 63 | 92 |
| 1,000,000 | 32 | random | yes | 132 | 87 | 124 |
| 1,000,000 | 128 | random | yes | 228 | 183 | 253 |
| 1,000,000 | 1024 | random | yes | 1,126 | 1,081 | 1,376 |
| 1,000,000 | mixed | random | yes | 217 | 168 | 211 |

## memory: static cells

| keys | value B | content | TTL | target | RSS empty MB | RSS loaded MB | bytes/key (RSS) | spread | bytes/key (used_memory) | payload B/key | overhead B/key | ratio to payload | load ops/s | repeats |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1,000,000 | 8 | random | yes | dragonfly | 13.9 | 109.3 | 100.0 | ±0.1% (0.2%) | 98.6 | 24.0 | 76.0 | 4.17 | 232,570 | 3 |
| 1,000,000 | 8 | random | yes | shardcoredb | 2.1 | 61.8 | 62.5 | ±0.3% (0.6%) | 53.1 | 24.0 | 38.5 | 2.60 | 354,734 | 3 |
| 1,000,000 | 8 | random | yes | valkey | 12.5 | 100.3 | 92.1 | ±0.3% (0.5%) | 92.0 | 24.0 | 68.1 | 3.84 | 152,789 | 3 |
| 1,000,000 | 32 | random | yes | dragonfly | 14.0 | 139.9 | 132.0 | ±0.1% (0.1%) | 130.6 | 48.0 | 84.0 | 2.75 | 232,358 | 3 |
| 1,000,000 | 32 | random | yes | shardcoredb | 2.1 | 85.0 | 86.9 | ±0.1% (0.3%) | 76.1 | 48.0 | 38.9 | 1.81 | 346,759 | 3 |
| 1,000,000 | 32 | random | yes | valkey | 12.5 | 130.8 | 124.0 | ±0.1% (0.1%) | 124.0 | 48.0 | 76.0 | 2.58 | 150,810 | 3 |
| 1,000,000 | 128 | random | yes | dragonfly | 14.0 | 231.8 | 228.4 | ±0.0% (0.0%) | 226.6 | 144.0 | 84.4 | 1.59 | 223,507 | 3 |
| 1,000,000 | 128 | random | yes | shardcoredb | 2.1 | 176.5 | 182.8 | ±0.0% (0.1%) | 172.6 | 144.0 | 38.9 | 1.27 | 350,748 | 3 |
| 1,000,000 | 128 | random | yes | valkey | 12.5 | 253.8 | 253.0 | ±0.0% (0.1%) | 252.1 | 144.0 | 109.0 | 1.76 | 143,280 | 3 |
| 1,000,000 | 1024 | random | yes | dragonfly | 14.0 | 1,087.7 | 1,125.9 | ±0.0% (0.0%) | 1,122.6 | 1,040.0 | 85.9 | 1.08 | 189,165 | 3 |
| 1,000,000 | 1024 | random | yes | shardcoredb | 2.1 | 1,033.0 | 1,081.0 | ±0.0% (0.1%) | 1,069.2 | 1,040.0 | 41.0 | 1.04 | 273,681 | 3 |
| 1,000,000 | 1024 | random | yes | valkey | 12.5 | 1,324.7 | 1,375.9 | ±0.0% (0.0%) | 1,371.8 | 1,040.0 | 335.9 | 1.32 | 117,705 | 3 |
| 1,000,000 | mixed | random | yes | dragonfly | 14.0 | 221.1 | 217.2 | ±0.0% (0.1%) | 214.6 | 128.5 | 88.7 | 1.69 | 223,443 | 3 |
| 1,000,000 | mixed | random | yes | shardcoredb | 2.1 | 162.0 | 167.6 | ±0.0% (0.1%) | 155.8 | 128.5 | 39.1 | 1.30 | 330,504 | 3 |
| 1,000,000 | mixed | random | yes | valkey | 12.5 | 213.3 | 210.5 | ±0.0% (0.1%) | 210.5 | 128.5 | 82.0 | 1.64 | 145,728 | 3 |

## memory: static cells, in percent

| keys | value B | content | TTL | target | payload MB | memory MB (RSS) | memory MB (used_memory) | efficiency (RSS) | efficiency (used_memory) | overhead (RSS) | overhead (used_memory) | vs shardcoredb (RSS) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1,000,000 | 8 | random | yes | dragonfly | 22.9 | 95.3 | 94.0 | 24.0% | 24.3% | 316.6% | 310.8% | +59.9% |
| 1,000,000 | 8 | random | yes | shardcoredb | 22.9 | 59.6 | 50.6 | 38.4% | 45.2% | 160.5% | 121.1% | +0.0% |
| 1,000,000 | 8 | random | yes | valkey | 22.9 | 87.8 | 87.7 | 26.1% | 26.1% | 283.8% | 283.4% | +47.3% |
| 1,000,000 | 32 | random | yes | dragonfly | 45.8 | 125.9 | 124.6 | 36.4% | 36.8% | 174.9% | 172.1% | +51.9% |
| 1,000,000 | 32 | random | yes | shardcoredb | 45.8 | 82.9 | 72.6 | 55.2% | 63.0% | 81.0% | 58.6% | +0.0% |
| 1,000,000 | 32 | random | yes | valkey | 45.8 | 118.3 | 118.3 | 38.7% | 38.7% | 158.4% | 158.4% | +42.7% |
| 1,000,000 | 128 | random | yes | dragonfly | 137.3 | 217.8 | 216.1 | 63.0% | 63.5% | 58.6% | 57.4% | +24.9% |
| 1,000,000 | 128 | random | yes | shardcoredb | 137.3 | 174.4 | 164.6 | 78.8% | 83.4% | 27.0% | 19.9% | +0.0% |
| 1,000,000 | 128 | random | yes | valkey | 137.3 | 241.3 | 240.4 | 56.9% | 57.1% | 75.7% | 75.1% | +38.4% |
| 1,000,000 | 1024 | random | yes | dragonfly | 991.8 | 1,073.7 | 1,070.6 | 92.4% | 92.6% | 8.3% | 7.9% | +4.2% |
| 1,000,000 | 1024 | random | yes | shardcoredb | 991.8 | 1,030.9 | 1,019.7 | 96.2% | 97.3% | 3.9% | 2.8% | +0.0% |
| 1,000,000 | 1024 | random | yes | valkey | 991.8 | 1,312.2 | 1,308.2 | 75.6% | 75.8% | 32.3% | 31.9% | +27.3% |
| 1,000,000 | mixed | random | yes | dragonfly | 122.5 | 207.1 | 204.7 | 59.2% | 59.9% | 69.0% | 67.0% | +29.5% |
| 1,000,000 | mixed | random | yes | shardcoredb | 122.5 | 159.9 | 148.6 | 76.7% | 82.5% | 30.5% | 21.3% | +0.0% |
| 1,000,000 | mixed | random | yes | valkey | 122.5 | 200.8 | 200.7 | 61.0% | 61.0% | 63.8% | 63.8% | +25.6% |

## environment

```
run_id=release-558477c/headline/memory-run1
suite=memory
date_utc=2027-01-01T23:27:09Z
host_os=Darwin 23.5.0 arm64
docker_server=24.0.6
docker_os=Docker Desktop
docker_kernel=6.4.16-linuxkit
docker_ncpu=8
docker_mem_bytes=8232906752
host_cpu=Apple M1 Pro
thp=always [madvise] never
memtier=memtier_benchmark v=2.6.2 sha=00000000:0 bits=64 libevent=2.1.12-stable openssl=OpenSSL 3.0.2 15 Mar 2022 prometheus=yes
server_cpus=0-1 client_cpus=2-7
targets: shardcoredb valkey dragonfly
parts: static (repeats=1)
static: key_counts=1000000 cells=8:ttl 32:ttl 128:ttl 1024:ttl mixed:ttl
mixed value sizes (memtier --data-size-list): 20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 (mean 112.5000 bytes)
value content: random
baseline for relative cost: shardcoredb
load: memtier threads=4 clients=25 conns=100 pipeline=1 key_bytes=16 ttl_seconds=3600 key pattern P, every key written once
pipeline part: cell=32:ttl keys=1000000 pipelines=1,16
churn: cells=32:ttl mixed:ttl keys=1000000 delete_pct=90 seed=1 reload_value_bytes=100 reclaim_rows=1
settle: window=10s pct=1 max=180s
headroom_mb=2048
source: 558477cab8f3f812da07cc431d4bb8d7b2c410d2
server source last changed in: 31c91c1f6da2f8d2c2353e3d0e18f53e5a19bfa1
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-hotkey:local sha256:e9d13e06c3a088c218ecc854b44259f8200dc42f2c39df04b80adc1a97f4e45f
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb-base2:local not pulled
  scbench-shardcoredb-base3:local not pulled
  scbench-shardcoredb-base:local sha256:8a2782546b2d4e89a91dd63c1814cb098dc0eb5c189d4093fc86a206904883f7
  scbench-shardcoredb-features:local not pulled
  scbench-shardcoredb-split:local sha256:c2bd4b1ebb4151ca9b8cfe0252fdfe175f6ec9cd4105c2ee80507ac2dfc3d543
  scbench-shardcoredb:local sha256:2d5a85d58aff48341144224b7025fb5c39e5ecd08da6b2ffb17fb81b34079112
  scbench-tools:local sha256:c5b6da6b2fbe3c659e356c8f1fa537f46cd0bee77a63266d5a4663aa0374c100
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
server command lines and settings changed at run time:
  dragonfly: docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 ["dragonfly","--logtostderr","--port=7381","--bind=127.0.0.1","--proactor_threads=2","--dbfilename=","--version_check=false"]
  shardcoredb: scbench-shardcoredb:local ["shardcoredb","--port","7383","--bind","127.0.0.1","--threads","2","--exact-queue-size"]
  valkey: valkey/valkey:9.2.2 ["valkey-server","--port","7380","--bind","127.0.0.1","--save","","--appendonly","no","--io-threads","2","--maxclients","10000","--latency-tracking","no","--protected-mode","no"]
machine state at start:
  load_average=7.66 8.39 7.63
  docker_host_mem_available_mb=7106
  container scbench-client cpu=0.00% mem=264KiB / 7.667GiB
  container (other work) cpu=0.00% mem=900KiB / 7.667GiB
  container (other work) cpu=0.00% mem=349.7MiB / 3GiB
machine state at end:
  load_average=6.47 8.00 7.59
  docker_host_mem_available_mb=7085
  container scbench-client cpu=0.00% mem=352KiB / 7.667GiB
  container (other work) cpu=0.00% mem=900KiB / 7.667GiB
  container (other work) cpu=0.00% mem=349.7MiB / 3GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=5.04 4.92 4.55 1/682 20
    swap_total_kb=1048572 swap_used_kb=465140 swap_pages_in_sample=0 (2 s)
      (465140 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7281072 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    container (other work, exited): not part of this harness, not touched
    container (other work, exited): not part of this harness, not touched
    container (other work, exited): not part of this harness, not touched
    container (other work, paused): not part of this harness, not touched
    container (other work, exited): not part of this harness, not touched
    container (other work, paused): not part of this harness, not touched
    container (other work, exited): not part of this harness, not touched
    container (other work, exited): not part of this harness, not touched
    container (other work, exited): not part of this harness, not touched
    container (other work, exited): not part of this harness, not touched
  warnings: 0
memory of the docker host before each cell:
  23:25:18Z static/k1000000-v8-ttl/shardcoredb/rep1: available=7106MB estimated_need=125MB headroom=2048MB; other containers: 2
  23:25:23Z static/k1000000-v8-ttl/valkey/rep1: available=7106MB estimated_need=125MB headroom=2048MB; other containers: 2
  23:25:31Z static/k1000000-v8-ttl/dragonfly/rep1: available=7098MB estimated_need=125MB headroom=2048MB; other containers: 2
  23:25:38Z static/k1000000-v32-ttl/shardcoredb/rep1: available=7096MB estimated_need=154MB headroom=2048MB; other containers: 2
  23:25:42Z static/k1000000-v32-ttl/valkey/rep1: available=7096MB estimated_need=154MB headroom=2048MB; other containers: 2
  23:25:51Z static/k1000000-v32-ttl/dragonfly/rep1: available=7097MB estimated_need=154MB headroom=2048MB; other containers: 2
  23:25:57Z static/k1000000-v128-ttl/shardcoredb/rep1: available=7086MB estimated_need=273MB headroom=2048MB; other containers: 2
  23:26:02Z static/k1000000-v128-ttl/valkey/rep1: available=7091MB estimated_need=273MB headroom=2048MB; other containers: 2
  23:26:10Z static/k1000000-v128-ttl/dragonfly/rep1: available=7087MB estimated_need=273MB headroom=2048MB; other containers: 2
  23:26:17Z static/k1000000-v1024-ttl/shardcoredb/rep1: available=7084MB estimated_need=1384MB headroom=2048MB; other containers: 2
  23:26:27Z static/k1000000-v1024-ttl/valkey/rep1: available=7086MB estimated_need=1384MB headroom=2048MB; other containers: 2
  23:26:39Z static/k1000000-v1024-ttl/dragonfly/rep1: available=7089MB estimated_need=1384MB headroom=2048MB; other containers: 2
  23:26:47Z static/k1000000-vmixed-ttl/shardcoredb/rep1: available=7088MB estimated_need=254MB headroom=2048MB; other containers: 2
  23:26:52Z static/k1000000-vmixed-ttl/valkey/rep1: available=7084MB estimated_need=254MB headroom=2048MB; other containers: 2
  23:27:01Z static/k1000000-vmixed-ttl/dragonfly/rep1: available=7080MB estimated_need=254MB headroom=2048MB; other containers: 2
```


## Latency with a hot key, 50% of the peak of the slower server

**2 server cores, 74,000 requests/s in all, hot key only read**, latency in ms:

| to the hot key | server | requests for | p50 | p99 | p99.9 |
|---:|---|---|---:|---:|---:|
| 0% | `shardcoredb` | other keys of its shard | 0.12 [0.12..0.17] | 0.71 [0.63..3.66] | 19.85 [9.90..33.54] |
| 0% | `shardcoredb` | other shards, connections of other threads | 0.10 [0.10..0.13] | 0.56 [0.54..3.14] | 19.07 [8.34..28.78] |
| 0% | `shardcoredb` | other shards, connections of the hot key's thread | 0.15 [0.14..0.22] | 0.79 [0.78..4.59] | 23.17 [11.36..42.40] |
| 0% | `shardcoredb` | all other keys | 0.12 [0.12..0.17] | 0.69 [0.66..3.76] | 20.72 [9.81..34.08] |
| 0% | `valkey-io2` | all other keys | 0.15 [0.13..0.23] | 9.94 [2.34..220.38] | 57.44 [24.11..324.93] |
| 25% | `shardcoredb` | the hot key | 0.10 [0.10..0.13] | 0.55 [0.27..51.73] | 27.06 [9.69..136.80] |
| 25% | `shardcoredb` | other keys of its shard | 0.12 [0.12..0.18] | 0.88 [0.33..72.39] | 51.48 [9.11..173.44] |
| 25% | `shardcoredb` | other shards, connections of other threads | 0.10 [0.10..0.13] | 0.88 [0.27..44.78] | 34.34 [9.20..137.18] |
| 25% | `shardcoredb` | other shards, connections of the hot key's thread | 0.14 [0.14..0.23] | 1.11 [0.41..94.21] | 44.51 [10.35..216.90] |
| 25% | `shardcoredb` | all other keys | 0.12 [0.12..0.18] | 0.94 [0.34..68.93] | 43.88 [9.40..186.99] |
| 25% | `valkey-io2` | the hot key | 0.25 [0.14..0.27] | 1.12 [1.01..183.70] | 4.65 [3.81..320.85] |
| 25% | `valkey-io2` | all other keys | 0.24 [0.14..0.27] | 1.12 [1.02..177.06] | 5.08 [4.03..319.52] |
| 50% | `shardcoredb` | the hot key | 0.12 [0.12..0.18] | 0.58 [0.28..4.01] | 14.20 [3.02..40.58] |
| 50% | `shardcoredb` | other keys of its shard | 0.13 [0.12..0.18] | 0.60 [0.28..4.02] | 13.40 [2.89..40.02] |
| 50% | `shardcoredb` | other shards, connections of other threads | 0.10 [0.10..0.12] | 0.61 [0.22..2.92] | 12.70 [2.36..41.28] |
| 50% | `shardcoredb` | other shards, connections of the hot key's thread | 0.15 [0.15..0.23] | 1.00 [0.31..4.78] | 21.11 [3.33..50.77] |
| 50% | `shardcoredb` | all other keys | 0.13 [0.12..0.18] | 0.70 [0.28..3.97] | 15.95 [2.82..44.02] |
| 50% | `valkey-io2` | the hot key | 0.22 [0.14..0.27] | 2.35 [1.74..4.23] | 39.31 [9.58..67.71] |
| 50% | `valkey-io2` | all other keys | 0.22 [0.14..0.27] | 2.42 [1.75..4.67] | 39.54 [9.40..69.46] |
| 75% | `shardcoredb` | the hot key | 0.11 [0.10..0.15] | 0.28 [0.25..26.72] | 2.62 [2.12..58.54] |
| 75% | `shardcoredb` | other keys of its shard | 0.13 [0.12..0.18] | 0.32 [0.30..35.80] | 3.10 [2.45..74.04] |
| 75% | `shardcoredb` | other shards, connections of other threads | 0.10 [0.10..0.13] | 0.26 [0.22..27.13] | 2.63 [1.35..71.75] |
| 75% | `shardcoredb` | other shards, connections of the hot key's thread | 0.15 [0.15..0.24] | 0.35 [0.34..42.92] | 3.98 [2.75..82.73] |
| 75% | `shardcoredb` | all other keys | 0.13 [0.12..0.18] | 0.32 [0.30..35.96] | 2.96 [2.63..75.85] |
| 75% | `valkey-io2` | the hot key | 0.33 [0.14..0.37] | 93.88 [4.35..176.81] | 280.95 [87.64..543.92] |
| 75% | `valkey-io2` | all other keys | 0.33 [0.14..0.37] | 105.41 [3.92..174.76] | 273.30 [87.39..552.75] |
| 90% | `shardcoredb` | the hot key | 0.13 [0.13..0.18] | 2.53 [0.65..4.41] | 42.06 [5.59..59.03] |
| 90% | `shardcoredb` | other keys of its shard | 0.13 [0.13..0.18] | 2.92 [0.64..4.69] | 42.67 [5.45..59.96] |
| 90% | `shardcoredb` | other shards, connections of other threads | 0.10 [0.10..0.12] | 1.77 [0.42..3.89] | 27.33 [5.35..33.88] |
| 90% | `shardcoredb` | other shards, connections of the hot key's thread | 0.16 [0.16..0.24] | 3.14 [0.80..5.01] | 45.25 [6.31..69.90] |
| 90% | `shardcoredb` | all other keys | 0.13 [0.13..0.18] | 2.58 [0.63..4.43] | 40.24 [5.72..57.72] |
| 90% | `valkey-io2` | the hot key | 0.13 [0.10..0.35] | 0.92 [0.51..4.62] | 23.98 [4.49..37.11] |
| 90% | `valkey-io2` | all other keys | 0.13 [0.10..0.35] | 0.88 [0.52..4.84] | 24.73 [4.55..36.88] |

**2 server cores, 74,000 requests/s in all, hot key only written**, latency in ms:

| to the hot key | server | requests for | p50 | p99 | p99.9 |
|---:|---|---|---:|---:|---:|
| 0% | `shardcoredb` | other keys of its shard | 0.12 [0.12..0.17] | 0.71 [0.63..3.66] | 19.85 [9.90..33.54] |
| 0% | `shardcoredb` | other shards, connections of other threads | 0.10 [0.10..0.13] | 0.56 [0.54..3.14] | 19.07 [8.34..28.78] |
| 0% | `shardcoredb` | other shards, connections of the hot key's thread | 0.15 [0.14..0.22] | 0.79 [0.78..4.59] | 23.17 [11.36..42.40] |
| 0% | `shardcoredb` | all other keys | 0.12 [0.12..0.17] | 0.69 [0.66..3.76] | 20.72 [9.81..34.08] |
| 0% | `valkey-io2` | all other keys | 0.15 [0.13..0.23] | 9.94 [2.34..220.38] | 57.44 [24.11..324.93] |
| 25% | `shardcoredb` | the hot key | 0.12 [0.12..0.16] | 0.58 [0.31..43.98] | 4.08 [2.73..124.61] |
| 25% | `shardcoredb` | other keys of its shard | 0.12 [0.12..0.17] | 0.59 [0.32..45.28] | 4.63 [2.63..123.89] |
| 25% | `shardcoredb` | other shards, connections of other threads | 0.10 [0.10..0.12] | 0.42 [0.25..27.99] | 6.11 [2.05..80.24] |
| 25% | `shardcoredb` | other shards, connections of the hot key's thread | 0.15 [0.15..0.22] | 0.74 [0.39..64.49] | 6.65 [3.18..130.39] |
| 25% | `shardcoredb` | all other keys | 0.12 [0.12..0.17] | 0.59 [0.32..46.01] | 5.36 [2.66..120.65] |
| 25% | `valkey-io2` | the hot key | 0.27 [0.13..0.31] | 1.70 [0.77..2.22] | 28.93 [15.15..83.71] |
| 25% | `valkey-io2` | all other keys | 0.27 [0.13..0.31] | 1.66 [0.78..2.31] | 29.97 [15.70..77.68] |
| 50% | `shardcoredb` | the hot key | 0.12 [0.12..0.17] | 0.39 [0.38..0.54] | 9.68 [5.92..36.92] |
| 50% | `shardcoredb` | other keys of its shard | 0.13 [0.13..0.17] | 0.40 [0.38..0.55] | 9.61 [6.44..37.79] |
| 50% | `shardcoredb` | other shards, connections of other threads | 0.10 [0.10..0.12] | 0.38 [0.31..0.38] | 9.76 [5.06..25.87] |
| 50% | `shardcoredb` | other shards, connections of the hot key's thread | 0.15 [0.15..0.22] | 0.48 [0.46..0.65] | 11.43 [6.89..42.31] |
| 50% | `shardcoredb` | all other keys | 0.13 [0.12..0.17] | 0.40 [0.40..0.55] | 10.25 [6.35..36.60] |
| 50% | `valkey-io2` | the hot key | 0.30 [0.14..0.31] | 1.52 [1.43..4.52] | 44.12 [36.20..46.06] |
| 50% | `valkey-io2` | all other keys | 0.30 [0.14..0.31] | 1.49 [1.45..4.63] | 44.64 [37.74..46.77] |
| 75% | `shardcoredb` | the hot key | 0.13 [0.13..0.18] | 5.32 [1.81..6.17] | 58.66 [31.70..60.49] |
| 75% | `shardcoredb` | other keys of its shard | 0.13 [0.13..0.18] | 5.22 [1.85..6.97] | 57.76 [30.55..62.48] |
| 75% | `shardcoredb` | other shards, connections of other threads | 0.10 [0.10..0.12] | 4.19 [1.34..6.98] | 48.69 [20.48..51.80] |
| 75% | `shardcoredb` | other shards, connections of the hot key's thread | 0.16 [0.16..0.24] | 7.98 [2.37..9.51] | 56.77 [28.47..67.92] |
| 75% | `shardcoredb` | all other keys | 0.13 [0.13..0.18] | 5.90 [1.86..7.22] | 55.57 [27.92..60.33] |
| 75% | `valkey-io2` | the hot key | 0.15 [0.10..0.36] | 1.77 [1.20..81.08] | 19.89 [5.45..151.54] |
| 75% | `valkey-io2` | all other keys | 0.15 [0.10..0.36] | 1.88 [1.21..82.89] | 20.02 [5.50..157.24] |
| 90% | `shardcoredb` | the hot key | 0.14 [0.13..0.16] | 1.20 [0.51..61.00] | 59.14 [57.53..123.84] |
| 90% | `shardcoredb` | other keys of its shard | 0.14 [0.14..0.18] | 1.07 [0.57..58.01] | 61.82 [60.64..100.13] |
| 90% | `shardcoredb` | other shards, connections of other threads | 0.10 [0.10..0.11] | 0.64 [0.38..27.80] | 57.25 [33.41..88.96] |
| 90% | `shardcoredb` | other shards, connections of the hot key's thread | 0.17 [0.16..0.21] | 1.31 [0.61..86.36] | 69.62 [62.53..148.23] |
| 90% | `shardcoredb` | all other keys | 0.14 [0.13..0.17] | 0.99 [0.56..58.69] | 60.83 [60.24..123.53] |
| 90% | `valkey-io2` | the hot key | 0.14 [0.11..0.41] | 3.71 [0.59..116.04] | 42.47 [35.10..196.53] |
| 90% | `valkey-io2` | all other keys | 0.14 [0.11..0.41] | 3.79 [0.61..116.18] | 47.01 [35.97..201.50] |

Conditions of these steps. "Sent late" is the part of the latency that is the client's own: from the moment a request was due to the moment it was sent, over all requests.

| hot key | share | server | rate reached | sent late p50 / p99 / p99.9, ms | client CPU, cores | server CPU, cores | busiest server thread | errors | no reply |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|
| none | 0% | `shardcoredb` | 73,996 | 0.04 / 0.18 / 10.79 | 1.27 [1.17..1.31] | 1.21 [1.20..1.50] | 0.62 [0.61..0.76] | 0 | 0 |
| none | 0% | `valkey-io2` | 73,996 | 0.04 / 2.50 / 42.59 | 1.14 [1.11..1.16] | 1.90 [1.89..1.94] | 1.00 [1.00..1.00] | 0 | 0 |
| read | 25% | `shardcoredb` | 74,025 | 0.04 / 0.16 / 6.88 | 1.25 [1.22..1.26] | 1.20 [1.16..1.49] | 0.61 [0.59..0.75] | 0 | 0 |
| read | 25% | `valkey-io2` | 74,026 | 0.04 / 0.19 / 2.41 | 1.05 [1.02..1.18] | 1.95 [1.91..1.97] | 1.00 [1.00..1.00] | 0 | 0 |
| read | 50% | `shardcoredb` | 74,070 | 0.04 / 0.17 / 3.30 | 1.21 [1.13..1.23] | 1.21 [1.18..1.48] | 0.61 [0.60..0.76] | 0 | 0 |
| read | 50% | `valkey-io2` | 74,074 | 0.04 / 0.57 / 15.81 | 1.05 [1.04..1.10] | 1.93 [1.91..1.94] | 1.00 [1.00..1.00] | 0 | 0 |
| read | 75% | `shardcoredb` | 74,054 | 0.04 / 0.13 / 0.81 | 1.20 [1.16..1.23] | 1.17 [1.13..1.45] | 0.59 [0.58..0.73] | 0 | 0 |
| read | 75% | `valkey-io2` | 74,061 | 0.04 / 11.80 / 60.30 | 1.05 [1.04..1.11] | 1.91 [1.91..1.97] | 1.00 [1.00..1.00] | 0 | 0 |
| read | 90% | `shardcoredb` | 74,058 | 0.04 / 0.22 / 15.83 | 1.21 [1.10..1.21] | 1.23 [1.20..1.44] | 0.63 [0.62..0.76] | 0 | 0 |
| read | 90% | `valkey-io2` | 74,052 | 0.03 / 0.18 / 9.18 | 1.09 [1.09..1.17] | 1.89 [1.81..1.94] | 1.00 [1.00..1.00] | 0 | 0 |
| write | 25% | `shardcoredb` | 74,025 | 0.04 / 0.16 / 1.90 | 1.23 [1.14..1.29] | 1.22 [1.21..1.45] | 0.62 [0.61..0.73] | 0 | 0 |
| write | 25% | `valkey-io2` | 74,026 | 0.04 / 0.33 / 6.98 | 1.02 [1.00..1.13] | 1.96 [1.88..1.97] | 1.00 [1.00..1.00] | 0 | 0 |
| write | 50% | `shardcoredb` | 74,070 | 0.04 / 0.15 / 4.61 | 1.22 [1.12..1.22] | 1.24 [1.21..1.47] | 0.62 [0.61..0.74] | 0 | 0 |
| write | 50% | `valkey-io2` | 74,074 | 0.04 / 0.30 / 18.99 | 1.03 [1.02..1.11] | 1.95 [1.91..1.96] | 1.00 [1.00..1.00] | 0 | 0 |
| write | 75% | `shardcoredb` | 74,054 | 0.04 / 0.61 / 15.41 | 1.21 [1.11..1.21] | 1.25 [1.24..1.45] | 0.64 [0.64..0.76] | 0 | 0 |
| write | 75% | `valkey-io2` | 74,061 | 0.04 / 0.31 / 5.66 | 1.12 [0.98..1.18] | 1.92 [1.82..1.96] | 1.00 [1.00..1.00] | 0 | 0 |
| write | 90% | `shardcoredb` | 74,058 | 0.04 / 0.26 / 22.78 | 1.19 [1.09..1.23] | 1.27 [1.25..1.46] | 0.66 [0.65..0.76] | 0 | 0 |
| write | 90% | `valkey-io2` | 74,052 | 0.03 / 0.51 / 7.72 | 1.08 [1.01..1.17] | 1.91 [1.84..1.96] | 1.00 [1.00..1.00] | 0 | 0 |

**4 server cores, 134,000 requests/s in all, hot key only read**, latency in ms:

| to the hot key | server | requests for | p50 | p99 | p99.9 |
|---:|---|---|---:|---:|---:|
| 0% | `shardcoredb` | other keys of its shard | 0.19 [0.19..0.22] | 2.76 [1.01..141.85] | 41.69 [12.94..236.58] |
| 0% | `shardcoredb` | other shards, connections of other threads | 0.18 [0.18..0.21] | 3.34 [1.03..160.93] | 45.57 [15.88..250.15] |
| 0% | `shardcoredb` | other shards, connections of the hot key's thread | 0.20 [0.20..0.24] | 3.45 [1.11..176.48] | 49.38 [16.23..264.95] |
| 0% | `shardcoredb` | all other keys | 0.19 [0.19..0.22] | 3.22 [1.04..158.49] | 45.57 [15.27..252.27] |
| 0% | `valkey-io3` | all other keys | 0.18 [0.12..0.22] | 7.92 [0.74..216.07] | 45.57 [26.42..300.63] |
| 25% | `shardcoredb` | the hot key | 0.13 [0.13..0.14] | 2.40 [2.16..6.13] | 34.45 [22.40..50.90] |
| 25% | `shardcoredb` | other keys of its shard | 0.19 [0.18..0.22] | 3.03 [2.77..7.25] | 42.47 [29.46..59.42] |
| 25% | `shardcoredb` | other shards, connections of other threads | 0.18 [0.18..0.21] | 3.39 [2.97..8.84] | 44.83 [34.97..61.12] |
| 25% | `shardcoredb` | other shards, connections of the hot key's thread | 0.21 [0.20..0.24] | 3.24 [3.06..8.87] | 44.44 [29.95..63.35] |
| 25% | `shardcoredb` | all other keys | 0.19 [0.18..0.22] | 3.28 [2.93..8.34] | 44.10 [32.85..61.43] |
| 25% | `valkey-io3` | the hot key | 0.17 [0.12..0.23] | 1.86 [0.49..2.16] | 8.05 [5.13..14.88] |
| 25% | `valkey-io3` | all other keys | 0.17 [0.12..0.22] | 2.05 [0.49..2.25] | 8.40 [5.13..15.96] |
| 50% | `shardcoredb` | the hot key | 0.19 [0.19..0.23] | 7.04 [3.24..9.21] | 68.16 [9.86..85.46] |
| 50% | `shardcoredb` | other keys of its shard | 0.19 [0.19..0.24] | 6.98 [3.40..9.08] | 67.16 [9.93..87.21] |
| 50% | `shardcoredb` | other shards, connections of other threads | 0.18 [0.18..0.22] | 7.88 [2.97..9.35] | 68.27 [9.51..74.43] |
| 50% | `shardcoredb` | other shards, connections of the hot key's thread | 0.21 [0.21..0.26] | 8.61 [3.71..9.18] | 75.06 [10.15..100.25] |
| 50% | `shardcoredb` | all other keys | 0.19 [0.19..0.23] | 7.80 [3.22..9.25] | 72.74 [9.79..79.62] |
| 50% | `valkey-io3` | the hot key | 0.18 [0.13..0.23] | 2.68 [2.59..4.81] | 30.93 [8.77..52.17] |
| 50% | `valkey-io3` | all other keys | 0.18 [0.13..0.23] | 2.68 [2.64..4.82] | 29.68 [8.87..52.77] |
| 75% | `shardcoredb` | the hot key | 0.13 [0.13..0.15] | 1.24 [0.56..135.48] | 7.35 [7.05..236.20] |
| 75% | `shardcoredb` | other keys of its shard | 0.20 [0.19..0.22] | 1.79 [0.80..160.23] | 8.06 [8.00..264.46] |
| 75% | `shardcoredb` | other shards, connections of other threads | 0.19 [0.19..0.21] | 2.19 [0.83..179.23] | 8.13 [7.57..293.11] |
| 75% | `shardcoredb` | other shards, connections of the hot key's thread | 0.22 [0.21..0.25] | 2.14 [0.95..178.13] | 8.13 [7.80..282.33] |
| 75% | `shardcoredb` | all other keys | 0.20 [0.19..0.22] | 2.08 [0.84..174.06] | 8.10 [7.74..286.09] |
| 75% | `valkey-io3` | the hot key | 0.19 [0.14..0.24] | 5.16 [2.94..261.97] | 46.85 [30.32..400.95] |
| 75% | `valkey-io3` | all other keys | 0.19 [0.14..0.24] | 5.41 [2.94..258.48] | 47.14 [29.83..385.97] |
| 90% | `shardcoredb` | the hot key | 0.20 [0.19..0.22] | 4.49 [1.70..218.38] | 35.00 [8.95..322.93] |
| 90% | `shardcoredb` | other keys of its shard | 0.21 [0.20..0.23] | 4.36 [1.96..229.47] | 40.66 [9.16..321.88] |
| 90% | `shardcoredb` | other shards, connections of other threads | 0.19 [0.18..0.21] | 4.83 [1.20..225.86] | 44.69 [8.53..333.55] |
| 90% | `shardcoredb` | other shards, connections of the hot key's thread | 0.24 [0.23..0.26] | 5.20 [1.88..227.72] | 43.80 [9.29..318.08] |
| 90% | `shardcoredb` | all other keys | 0.20 [0.19..0.22] | 4.79 [1.48..227.48] | 43.49 [8.80..328.55] |
| 90% | `valkey-io3` | the hot key | 0.19 [0.15..0.24] | 1.82 [1.47..220.48] | 19.41 [9.85..344.18] |
| 90% | `valkey-io3` | all other keys | 0.19 [0.15..0.24] | 1.71 [1.42..221.63] | 19.07 [9.80..347.12] |

**4 server cores, 134,000 requests/s in all, hot key only written**, latency in ms:

| to the hot key | server | requests for | p50 | p99 | p99.9 |
|---:|---|---|---:|---:|---:|
| 0% | `shardcoredb` | other keys of its shard | 0.19 [0.19..0.22] | 2.76 [1.01..141.85] | 41.69 [12.94..236.58] |
| 0% | `shardcoredb` | other shards, connections of other threads | 0.18 [0.18..0.21] | 3.34 [1.03..160.93] | 45.57 [15.88..250.15] |
| 0% | `shardcoredb` | other shards, connections of the hot key's thread | 0.20 [0.20..0.24] | 3.45 [1.11..176.48] | 49.38 [16.23..264.95] |
| 0% | `shardcoredb` | all other keys | 0.19 [0.19..0.22] | 3.22 [1.04..158.49] | 45.57 [15.27..252.27] |
| 0% | `valkey-io3` | all other keys | 0.18 [0.12..0.22] | 7.92 [0.74..216.07] | 45.57 [26.42..300.63] |
| 25% | `shardcoredb` | the hot key | 0.19 [0.18..0.23] | 3.14 [1.38..247.42] | 10.43 [8.78..356.73] |
| 25% | `shardcoredb` | other keys of its shard | 0.19 [0.18..0.22] | 3.27 [1.29..256.65] | 10.80 [8.81..360.16] |
| 25% | `shardcoredb` | other shards, connections of other threads | 0.19 [0.18..0.21] | 4.25 [2.08..274.47] | 11.39 [9.12..384.35] |
| 25% | `shardcoredb` | other shards, connections of the hot key's thread | 0.21 [0.20..0.25] | 4.23 [1.74..280.77] | 11.24 [8.48..374.45] |
| 25% | `shardcoredb` | all other keys | 0.19 [0.18..0.22] | 4.01 [1.81..271.49] | 11.20 [8.92..378.72] |
| 25% | `valkey-io3` | the hot key | 0.18 [0.13..0.23] | 2.04 [1.05..246.88] | 10.47 [5.56..341.03] |
| 25% | `valkey-io3` | all other keys | 0.18 [0.13..0.23] | 1.84 [1.12..249.16] | 8.61 [5.79..337.69] |
| 50% | `shardcoredb` | the hot key | 0.19 [0.19..0.23] | 4.53 [3.09..342.86] | 34.96 [25.88..506.88] |
| 50% | `shardcoredb` | other keys of its shard | 0.20 [0.19..0.24] | 4.77 [3.08..355.50] | 34.88 [25.99..501.08] |
| 50% | `shardcoredb` | other shards, connections of other threads | 0.18 [0.18..0.22] | 5.82 [3.69..387.50] | 26.75 [26.73..518.41] |
| 50% | `shardcoredb` | other shards, connections of the hot key's thread | 0.22 [0.21..0.26] | 5.31 [4.01..381.19] | 39.19 [29.17..508.30] |
| 50% | `shardcoredb` | all other keys | 0.19 [0.19..0.23] | 5.50 [3.56..379.12] | 30.89 [27.08..513.55] |
| 50% | `valkey-io3` | the hot key | 0.19 [0.13..0.24] | 3.84 [3.76..158.47] | 38.92 [36.42..236.63] |
| 50% | `valkey-io3` | all other keys | 0.19 [0.13..0.24] | 3.87 [3.78..164.75] | 39.60 [36.45..237.98] |
| 75% | `shardcoredb` | the hot key | 0.20 [0.20..0.23] | 4.32 [2.28..6.29] | 40.10 [24.61..73.62] |
| 75% | `shardcoredb` | other keys of its shard | 0.20 [0.20..0.24] | 4.28 [2.29..6.59] | 41.13 [20.67..74.17] |
| 75% | `shardcoredb` | other shards, connections of other threads | 0.18 [0.18..0.21] | 3.96 [2.40..5.43] | 40.02 [19.82..78.01] |
| 75% | `shardcoredb` | other shards, connections of the hot key's thread | 0.23 [0.23..0.27] | 4.68 [2.71..6.96] | 48.62 [25.31..69.81] |
| 75% | `shardcoredb` | all other keys | 0.20 [0.20..0.23] | 4.16 [2.42..5.96] | 42.38 [21.93..74.83] |
| 75% | `valkey-io3` | the hot key | 0.19 [0.14..0.24] | 3.10 [0.55..9.60] | 37.60 [2.13..63.17] |
| 75% | `valkey-io3` | all other keys | 0.19 [0.14..0.24] | 3.25 [0.55..9.41] | 37.61 [2.14..63.02] |
| 90% | `shardcoredb` | the hot key | 0.26 [0.25..0.29] | 3.77 [2.09..10.65] | 43.94 [10.13..106.06] |
| 90% | `shardcoredb` | other keys of its shard | 0.21 [0.20..0.24] | 2.83 [2.06..8.46] | 31.41 [9.87..95.50] |
| 90% | `shardcoredb` | other shards, connections of other threads | 0.19 [0.18..0.21] | 3.12 [2.24..6.37] | 34.46 [10.21..38.31] |
| 90% | `shardcoredb` | other shards, connections of the hot key's thread | 0.24 [0.23..0.27] | 3.40 [2.02..8.92] | 32.22 [10.52..107.03] |
| 90% | `shardcoredb` | all other keys | 0.20 [0.19..0.22] | 3.10 [2.15..7.22] | 33.65 [10.15..72.58] |
| 90% | `valkey-io3` | the hot key | 0.20 [0.15..0.25] | 1.01 [0.75..2.45] | 5.05 [4.89..39.79] |
| 90% | `valkey-io3` | all other keys | 0.20 [0.15..0.25] | 0.99 [0.75..2.42] | 5.02 [4.73..41.17] |

Conditions of these steps. "Sent late" is the part of the latency that is the client's own: from the moment a request was due to the moment it was sent, over all requests.

| hot key | share | server | rate reached | sent late p50 / p99 / p99.9, ms | client CPU, cores | server CPU, cores | busiest server thread | errors | no reply |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|
| none | 0% | `shardcoredb` | 133,851 | 0.04 / 0.77 / 32.35 | 1.86 [1.80..1.92] | 2.64 [2.59..2.88] | 0.67 [0.66..0.73] | 0 | 0 |
| none | 0% | `valkey-io3` | 133,859 | 0.04 / 5.23 / 37.52 | 1.73 [1.58..1.74] | 2.98 [2.93..2.99] | 1.00 [1.00..1.00] | 0 | 0 |
| read | 25% | `shardcoredb` | 133,929 | 0.04 / 0.87 / 27.25 | 1.79 [1.73..1.85] | 2.63 [2.61..2.82] | 0.66 [0.66..0.72] | 0 | 0 |
| read | 25% | `valkey-io3` | 133,928 | 0.04 / 0.53 / 5.81 | 1.58 [1.57..1.74] | 2.99 [2.93..2.99] | 1.00 [1.00..1.00] | 0 | 0 |
| read | 50% | `shardcoredb` | 134,005 | 0.04 / 3.27 / 46.32 | 1.75 [1.71..1.82] | 2.60 [2.59..2.82] | 0.72 [0.69..0.75] | 0 | 0 |
| read | 50% | `valkey-io3` | 134,008 | 0.04 / 1.33 / 15.47 | 1.51 [1.51..1.75] | 2.99 [2.94..2.99] | 1.00 [1.00..1.00] | 0 | 0 |
| read | 75% | `shardcoredb` | 134,033 | 0.04 / 0.33 / 5.21 | 1.78 [1.75..1.83] | 2.52 [2.49..2.68] | 0.65 [0.64..0.69] | 0 | 0 |
| read | 75% | `valkey-io3` | 134,041 | 0.04 / 2.50 / 31.15 | 1.67 [1.54..1.71] | 2.98 [2.96..2.99] | 1.00 [1.00..1.00] | 0 | 0 |
| read | 90% | `shardcoredb` | 134,058 | 0.04 / 0.68 / 29.69 | 1.69 [1.68..1.83] | 2.55 [2.49..2.74] | 0.75 [0.74..0.76] | 0 | 0 |
| read | 90% | `valkey-io3` | 134,061 | 0.04 / 0.62 / 12.46 | 1.54 [1.52..1.66] | 2.99 [2.96..2.99] | 1.00 [1.00..1.00] | 0 | 0 |
| write | 25% | `shardcoredb` | 133,929 | 0.04 / 0.54 / 8.81 | 1.82 [1.75..1.88] | 2.61 [2.58..2.87] | 0.69 [0.67..0.75] | 0 | 0 |
| write | 25% | `valkey-io3` | 133,928 | 0.04 / 0.83 / 7.48 | 1.57 [1.56..1.82] | 2.98 [2.94..2.99] | 1.00 [1.00..1.00] | 0 | 0 |
| write | 50% | `shardcoredb` | 134,005 | 0.04 / 0.50 / 18.46 | 1.76 [1.76..1.82] | 2.59 [2.58..2.88] | 0.73 [0.71..0.76] | 0 | 0 |
| write | 50% | `valkey-io3` | 134,008 | 0.04 / 1.96 / 32.19 | 1.67 [1.64..1.76] | 2.98 [2.95..2.99] | 1.00 [1.00..1.00] | 0 | 0 |
| write | 75% | `shardcoredb` | 134,033 | 0.04 / 0.88 / 20.07 | 1.67 [1.66..1.78] | 2.63 [2.61..2.79] | 0.76 [0.75..0.76] | 0 | 0 |
| write | 75% | `valkey-io3` | 134,041 | 0.04 / 1.23 / 20.62 | 1.53 [1.47..1.63] | 2.99 [2.97..2.99] | 1.00 [1.00..1.00] | 0 | 0 |
| write | 90% | `shardcoredb` | 134,058 | 0.04 / 0.37 / 6.12 | 1.65 [1.63..1.74] | 2.59 [2.56..2.69] | 0.78 [0.78..0.79] | 0 | 0 |
| write | 90% | `valkey-io3` | 134,061 | 0.04 / 0.45 / 4.14 | 1.50 [1.44..1.54] | 2.99 [2.97..2.99] | 1.00 [1.00..1.00] | 0 | 0 |


## Latency with a hot key, 80% of the peak of the slower server

**2 server cores, 118,500 requests/s in all, hot key only read**, latency in ms:

| to the hot key | server | requests for | p50 | p99 | p99.9 |
|---:|---|---|---:|---:|---:|
| 0% | `shardcoredb` | other keys of its shard | 0.28 [0.11..0.39] | 1.14 [0.60..230.02] | 23.54 [21.89..350.16] |
| 0% | `shardcoredb` | other shards, connections of other threads | 0.20 [0.09..0.27] | 0.71 [0.44..192.58] | 20.31 [18.41..301.62] |
| 0% | `shardcoredb` | other shards, connections of the hot key's thread | 0.41 [0.13..0.57] | 1.31 [0.75..257.90] | 23.86 [21.31..377.34] |
| 0% | `shardcoredb` | all other keys | 0.28 [0.11..0.39] | 1.13 [0.59..222.43] | 22.25 [20.81..359.86] |
| 0% | `valkey-io2` | all other keys | 0.47 [0.37..1.21] | 8.75 [1.26..235.07] | 48.27 [4.01..333.42] |
| 25% | `shardcoredb` | the hot key | 0.09 [0.09..0.23] | 55.32 [23.40..136.21] | 230.98 [53.42..284.34] |
| 25% | `shardcoredb` | other keys of its shard | 0.11 [0.11..0.33] | 28.65 [25.89..173.73] | 267.61 [61.90..292.19] |
| 25% | `shardcoredb` | other shards, connections of other threads | 0.09 [0.09..0.23] | 26.60 [25.66..116.84] | 207.63 [61.75..252.65] |
| 25% | `shardcoredb` | other shards, connections of the hot key's thread | 0.14 [0.14..0.47] | 50.91 [29.51..205.02] | 283.62 [64.30..333.24] |
| 25% | `shardcoredb` | all other keys | 0.11 [0.11..0.33] | 33.78 [26.77..162.06] | 270.15 [62.52..303.44] |
| 25% | `valkey-io2` | the hot key | 0.51 [0.34..1.31] | 4.70 [2.42..219.03] | 74.02 [27.02..347.76] |
| 25% | `valkey-io2` | all other keys | 0.51 [0.35..1.30] | 4.96 [2.47..225.55] | 75.13 [28.24..346.12] |
| 50% | `shardcoredb` | the hot key | 0.11 [0.11..0.29] | 2.68 [0.79..327.76] | 35.75 [28.60..487.94] |
| 50% | `shardcoredb` | other keys of its shard | 0.12 [0.12..0.31] | 3.17 [0.89..334.51] | 35.41 [29.40..486.77] |
| 50% | `shardcoredb` | other shards, connections of other threads | 0.09 [0.09..0.19] | 1.99 [0.60..272.22] | 32.95 [24.18..394.84] |
| 50% | `shardcoredb` | other shards, connections of the hot key's thread | 0.14 [0.14..0.47] | 3.70 [1.22..318.82] | 41.51 [39.91..452.22] |
| 50% | `shardcoredb` | all other keys | 0.12 [0.12..0.31] | 3.01 [0.89..315.14] | 35.60 [29.57..469.90] |
| 50% | `valkey-io2` | the hot key | 0.52 [0.47..1.44] | 3.78 [3.62..308.13] | 94.87 [79.27..422.25] |
| 50% | `valkey-io2` | all other keys | 0.52 [0.47..1.44] | 3.79 [3.76..313.47] | 94.56 [81.37..424.27] |
| 75% | `shardcoredb` | the hot key | 0.12 [0.12..0.28] | 1.34 [0.48..80.17] | 6.09 [4.98..288.67] |
| 75% | `shardcoredb` | other keys of its shard | 0.13 [0.13..0.30] | 1.47 [0.50..80.09] | 6.08 [5.29..285.56] |
| 75% | `shardcoredb` | other shards, connections of other threads | 0.09 [0.09..0.18] | 0.85 [0.32..72.98] | 4.54 [3.80..185.40] |
| 75% | `shardcoredb` | other shards, connections of the hot key's thread | 0.16 [0.15..0.44] | 1.92 [0.63..154.26] | 7.16 [6.06..248.05] |
| 75% | `shardcoredb` | all other keys | 0.13 [0.12..0.29] | 1.43 [0.49..92.29] | 6.05 [5.42..262.97] |
| 75% | `valkey-io2` | the hot key | 0.66 [0.60..1.27] | 4.38 [1.58..226.33] | 46.48 [32.92..360.32] |
| 75% | `valkey-io2` | all other keys | 0.66 [0.60..1.27] | 4.38 [1.58..226.57] | 45.75 [32.09..349.07] |
| 90% | `shardcoredb` | the hot key | 0.13 [0.12..0.27] | 0.54 [0.31..1.55] | 4.11 [1.52..30.78] |
| 90% | `shardcoredb` | other keys of its shard | 0.14 [0.13..0.30] | 0.53 [0.32..1.79] | 3.97 [1.92..30.42] |
| 90% | `shardcoredb` | other shards, connections of other threads | 0.10 [0.09..0.15] | 0.47 [0.22..0.76] | 3.73 [1.31..28.78] |
| 90% | `shardcoredb` | other shards, connections of the hot key's thread | 0.17 [0.16..0.42] | 0.67 [0.35..2.15] | 4.96 [1.65..34.63] |
| 90% | `shardcoredb` | all other keys | 0.14 [0.12..0.28] | 0.56 [0.32..1.57] | 4.07 [1.69..30.93] |
| 90% | `valkey-io2` | the hot key | 0.68 [0.63..1.39] | 1.91 [1.40..2.73] | 15.82 [2.05..27.39] |
| 90% | `valkey-io2` | all other keys | 0.68 [0.63..1.39] | 1.93 [1.41..2.71] | 15.58 [2.05..27.77] |

**2 server cores, 118,500 requests/s in all, hot key only written**, latency in ms:

| to the hot key | server | requests for | p50 | p99 | p99.9 |
|---:|---|---|---:|---:|---:|
| 0% | `shardcoredb` | other keys of its shard | 0.28 [0.11..0.39] | 1.14 [0.60..230.02] | 23.54 [21.89..350.16] |
| 0% | `shardcoredb` | other shards, connections of other threads | 0.20 [0.09..0.27] | 0.71 [0.44..192.58] | 20.31 [18.41..301.62] |
| 0% | `shardcoredb` | other shards, connections of the hot key's thread | 0.41 [0.13..0.57] | 1.31 [0.75..257.90] | 23.86 [21.31..377.34] |
| 0% | `shardcoredb` | all other keys | 0.28 [0.11..0.39] | 1.13 [0.59..222.43] | 22.25 [20.81..359.86] |
| 0% | `valkey-io2` | all other keys | 0.47 [0.37..1.21] | 8.75 [1.26..235.07] | 48.27 [4.01..333.42] |
| 25% | `shardcoredb` | the hot key | 0.12 [0.11..0.30] | 3.59 [0.48..16.49] | 29.87 [4.19..89.05] |
| 25% | `shardcoredb` | other keys of its shard | 0.12 [0.12..0.31] | 3.69 [0.54..17.59] | 29.83 [4.45..87.26] |
| 25% | `shardcoredb` | other shards, connections of other threads | 0.09 [0.09..0.20] | 2.78 [0.28..15.71] | 14.51 [2.82..85.41] |
| 25% | `shardcoredb` | other shards, connections of the hot key's thread | 0.14 [0.14..0.47] | 4.70 [0.71..20.73] | 31.59 [5.10..98.57] |
| 25% | `shardcoredb` | all other keys | 0.12 [0.11..0.31] | 3.66 [0.50..18.02] | 26.76 [4.23..89.02] |
| 25% | `valkey-io2` | the hot key | 0.55 [0.33..1.29] | 3.37 [2.36..33.47] | 49.19 [25.52..122.68] |
| 25% | `valkey-io2` | all other keys | 0.55 [0.33..1.29] | 3.42 [2.31..32.15] | 48.54 [25.53..129.30] |
| 50% | `shardcoredb` | the hot key | 0.12 [0.12..0.29] | 1.05 [0.67..11.09] | 21.59 [7.51..73.94] |
| 50% | `shardcoredb` | other keys of its shard | 0.12 [0.12..0.29] | 1.06 [0.67..10.65] | 22.73 [7.60..73.47] |
| 50% | `shardcoredb` | other shards, connections of other threads | 0.09 [0.09..0.19] | 0.61 [0.53..7.73] | 17.86 [5.02..60.26] |
| 50% | `shardcoredb` | other shards, connections of the hot key's thread | 0.15 [0.15..0.43] | 1.35 [0.86..16.07] | 24.47 [7.84..65.89] |
| 50% | `shardcoredb` | all other keys | 0.12 [0.12..0.29] | 1.08 [0.68..10.68] | 21.53 [7.29..66.29] |
| 50% | `valkey-io2` | the hot key | 0.62 [0.56..1.18] | 1.64 [1.38..2.86] | 28.30 [8.22..34.62] |
| 50% | `valkey-io2` | all other keys | 0.62 [0.56..1.18] | 1.65 [1.38..2.91] | 28.79 [7.74..33.66] |
| 75% | `shardcoredb` | the hot key | 0.13 [0.12..0.31] | 5.42 [2.25..229.30] | 74.20 [42.57..400.72] |
| 75% | `shardcoredb` | other keys of its shard | 0.13 [0.13..0.31] | 4.88 [2.63..254.90] | 74.33 [43.39..396.92] |
| 75% | `shardcoredb` | other shards, connections of other threads | 0.10 [0.09..0.17] | 5.38 [1.75..225.46] | 72.83 [41.27..336.19] |
| 75% | `shardcoredb` | other shards, connections of the hot key's thread | 0.16 [0.15..0.47] | 5.93 [2.90..172.28] | 56.99 [46.02..259.40] |
| 75% | `shardcoredb` | all other keys | 0.13 [0.12..0.30] | 5.21 [2.43..212.29] | 69.49 [43.62..369.44] |
| 75% | `valkey-io2` | the hot key | 0.75 [0.65..1.25] | 2.72 [1.81..273.32] | 72.82 [7.24..390.61] |
| 75% | `valkey-io2` | all other keys | 0.75 [0.65..1.24] | 2.71 [1.80..282.80] | 74.18 [7.49..395.76] |
| 90% | `shardcoredb` | the hot key | 0.14 [0.13..0.30] | 20.97 [1.92..98.53] | 85.69 [15.30..206.52] |
| 90% | `shardcoredb` | other keys of its shard | 0.14 [0.14..0.33] | 24.84 [1.57..100.29] | 91.69 [14.84..204.44] |
| 90% | `shardcoredb` | other shards, connections of other threads | 0.10 [0.10..0.16] | 27.39 [1.83..83.20] | 60.85 [16.61..124.71] |
| 90% | `shardcoredb` | other shards, connections of the hot key's thread | 0.17 [0.16..0.47] | 29.27 [2.73..110.88] | 70.96 [18.40..179.29] |
| 90% | `shardcoredb` | all other keys | 0.14 [0.13..0.31] | 27.29 [1.93..98.58] | 80.32 [16.35..188.23] |
| 90% | `valkey-io2` | the hot key | 0.76 [0.72..1.67] | 2.41 [1.74..157.39] | 42.71 [20.72..276.43] |
| 90% | `valkey-io2` | all other keys | 0.76 [0.72..1.66] | 2.41 [1.74..158.18] | 42.05 [18.77..292.13] |

Conditions of these steps. "Sent late" is the part of the latency that is the client's own: from the moment a request was due to the moment it was sent, over all requests.

| hot key | share | server | rate reached | sent late p50 / p99 / p99.9, ms | client CPU, cores | server CPU, cores | busiest server thread | errors | no reply |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|
| none | 0% | `shardcoredb` | 118,357 | 0.03 / 0.21 / 9.28 | 1.45 [1.44..1.68] | 1.84 [1.44..1.88] | 0.93 [0.73..0.95] | 0 | 0 |
| none | 0% | `valkey-io2` | 118,356 | 0.03 / 2.21 / 20.47 | 1.47 [1.32..1.59] | 1.99 [1.98..1.99] | 1.00 [1.00..1.00] | 0 | 0 |
| read | 25% | `shardcoredb` | 118,427 | 0.03 / 33.49 / 182.31 | 1.69 [1.52..1.74] | 1.45 [1.39..1.82] | 0.73 [0.71..0.92] | 0 | 0 |
| read | 25% | `valkey-io2` | 118,427 | 0.03 / 1.07 / 15.84 | 1.46 [1.24..1.49] | 1.99 [1.99..2.00] | 1.00 [1.00..1.00] | 0 | 0 |
| read | 50% | `shardcoredb` | 118,503 | 0.03 / 1.02 / 20.78 | 1.62 [1.48..1.70] | 1.48 [1.46..1.83] | 0.75 [0.73..0.94] | 0 | 0 |
| read | 50% | `valkey-io2` | 118,505 | 0.03 / 0.98 / 31.78 | 1.41 [1.31..1.42] | 1.99 [1.99..2.00] | 1.00 [1.00..1.00] | 0 | 0 |
| read | 75% | `shardcoredb` | 118,502 | 0.03 / 0.20 / 2.58 | 1.55 [1.37..1.64] | 1.50 [1.46..1.82] | 0.78 [0.74..0.93] | 0 | 0 |
| read | 75% | `valkey-io2` | 118,510 | 0.03 / 1.54 / 32.27 | 1.35 [1.27..1.49] | 2.00 [1.99..2.00] | 1.00 [1.00..1.00] | 0 | 0 |
| read | 90% | `shardcoredb` | 118,506 | 0.03 / 0.13 / 1.81 | 1.57 [1.36..1.57] | 1.53 [1.48..1.75] | 0.80 [0.77..0.91] | 0 | 0 |
| read | 90% | `valkey-io2` | 118,507 | 0.03 / 0.24 / 8.88 | 1.36 [1.19..1.36] | 1.99 [1.99..2.00] | 1.00 [1.00..1.00] | 0 | 0 |
| write | 25% | `shardcoredb` | 118,427 | 0.03 / 0.77 / 9.22 | 1.64 [1.39..1.66] | 1.49 [1.44..1.84] | 0.75 [0.72..0.94] | 0 | 0 |
| write | 25% | `valkey-io2` | 118,427 | 0.03 / 0.50 / 20.49 | 1.44 [1.27..1.46] | 1.99 [1.99..2.00] | 1.00 [1.00..1.00] | 0 | 0 |
| write | 50% | `shardcoredb` | 118,503 | 0.03 / 0.18 / 15.62 | 1.62 [1.36..1.62] | 1.53 [1.47..1.83] | 0.78 [0.74..0.93] | 0 | 0 |
| write | 50% | `valkey-io2` | 118,505 | 0.03 / 0.18 / 16.67 | 1.40 [1.30..1.42] | 1.99 [1.99..2.00] | 1.00 [1.00..1.00] | 0 | 0 |
| write | 75% | `shardcoredb` | 118,502 | 0.03 / 1.43 / 32.66 | 1.60 [1.35..1.65] | 1.52 [1.50..1.81] | 0.78 [0.78..0.94] | 0 | 0 |
| write | 75% | `valkey-io2` | 118,510 | 0.03 / 0.24 / 44.86 | 1.39 [1.22..1.46] | 2.00 [1.99..2.00] | 1.00 [1.00..1.00] | 0 | 0 |
| write | 90% | `shardcoredb` | 118,506 | 0.03 / 4.80 / 32.63 | 1.53 [1.41..1.57] | 1.53 [1.49..1.78] | 0.80 [0.78..0.94] | 0 | 0 |
| write | 90% | `valkey-io2` | 118,507 | 0.03 / 0.31 / 24.43 | 1.32 [1.21..1.37] | 2.00 [1.99..2.00] | 1.00 [1.00..1.00] | 0 | 0 |

**4 server cores, 214,500 requests/s in all, hot key only read**, latency in ms:

| to the hot key | server | requests for | p50 | p99 | p99.9 |
|---:|---|---|---:|---:|---:|
| 0% | `shardcoredb` | other keys of its shard | 0.23 [0.21..0.31] | 9.88 [1.11..280.24] | 45.27 [6.23..366.21] |
| 0% | `shardcoredb` | other shards, connections of other threads | 0.23 [0.20..0.31] | 10.10 [1.31..286.35] | 54.81 [7.17..373.06] |
| 0% | `shardcoredb` | other shards, connections of the hot key's thread | 0.26 [0.24..0.35] | 12.10 [1.41..284.41] | 59.36 [7.74..358.89] |
| 0% | `shardcoredb` | all other keys | 0.24 [0.21..0.32] | 10.44 [1.27..284.05] | 53.79 [7.03..368.97] |
| 0% | `valkey-io3` | all other keys | 0.34 [0.33..0.48] | 6.70 [2.20..226.37] | 54.13 [9.54..340.74] |
| 25% | `shardcoredb` | the hot key | 0.14 [0.14..0.19] | 6.45 [3.03..8.87] | 49.55 [11.91..69.05] |
| 25% | `shardcoredb` | other keys of its shard | 0.21 [0.21..0.31] | 7.87 [4.37..10.31] | 69.88 [16.03..71.10] |
| 25% | `shardcoredb` | other shards, connections of other threads | 0.21 [0.21..0.30] | 7.10 [4.30..15.00] | 75.28 [16.68..77.35] |
| 25% | `shardcoredb` | other shards, connections of the hot key's thread | 0.24 [0.23..0.35] | 8.91 [4.76..14.57] | 72.50 [16.60..76.15] |
| 25% | `shardcoredb` | all other keys | 0.22 [0.21..0.31] | 7.73 [4.42..13.48] | 73.57 [16.53..75.43] |
| 25% | `valkey-io3` | the hot key | 0.35 [0.35..0.51] | 3.17 [2.08..4.30] | 41.23 [11.35..44.88] |
| 25% | `valkey-io3` | all other keys | 0.35 [0.35..0.51] | 3.21 [2.11..4.42] | 44.33 [10.63..45.48] |
| 50% | `shardcoredb` | the hot key | 0.19 [0.19..0.25] | 29.18 [8.92..220.18] | 104.93 [41.81..297.76] |
| 50% | `shardcoredb` | other keys of its shard | 0.23 [0.22..0.31] | 31.14 [10.13..231.42] | 103.37 [42.18..324.29] |
| 50% | `shardcoredb` | other shards, connections of other threads | 0.22 [0.21..0.29] | 32.61 [8.70..265.07] | 100.40 [44.91..348.57] |
| 50% | `shardcoredb` | other shards, connections of the hot key's thread | 0.25 [0.24..0.34] | 30.61 [11.05..256.59] | 104.13 [43.64..344.01] |
| 50% | `shardcoredb` | all other keys | 0.23 [0.22..0.30] | 31.86 [9.61..255.50] | 101.46 [43.96..344.63] |
| 50% | `valkey-io3` | the hot key | 0.41 [0.38..0.55] | 8.90 [2.46..282.54] | 66.88 [14.90..347.59] |
| 50% | `valkey-io3` | all other keys | 0.41 [0.38..0.55] | 8.79 [2.53..281.78] | 66.06 [14.93..346.89] |
| 75% | `shardcoredb` | the hot key | 0.19 [0.18..0.25] | 4.86 [3.47..261.89] | 42.30 [17.29..333.16] |
| 75% | `shardcoredb` | other keys of its shard | 0.23 [0.23..0.30] | 6.50 [3.84..261.28] | 47.00 [20.40..344.23] |
| 75% | `shardcoredb` | other shards, connections of other threads | 0.22 [0.21..0.29] | 7.18 [3.81..264.64] | 48.83 [20.13..337.95] |
| 75% | `shardcoredb` | other shards, connections of the hot key's thread | 0.26 [0.25..0.33] | 8.31 [4.43..284.97] | 43.72 [22.39..377.34] |
| 75% | `shardcoredb` | all other keys | 0.23 [0.22..0.30] | 7.24 [3.94..266.81] | 47.88 [20.57..354.11] |
| 75% | `valkey-io3` | the hot key | 0.48 [0.46..0.61] | 15.14 [7.32..260.04] | 93.02 [55.05..320.55] |
| 75% | `valkey-io3` | all other keys | 0.48 [0.46..0.61] | 15.37 [7.61..261.83] | 92.59 [54.08..323.84] |
| 90% | `shardcoredb` | the hot key | 0.18 [0.18..0.24] | 6.45 [5.12..6.52] | 40.12 [27.41..65.94] |
| 90% | `shardcoredb` | other keys of its shard | 0.22 [0.22..0.30] | 6.53 [5.16..7.54] | 40.14 [32.75..65.45] |
| 90% | `shardcoredb` | other shards, connections of other threads | 0.21 [0.21..0.29] | 6.56 [6.03..6.93] | 43.74 [33.59..58.71] |
| 90% | `shardcoredb` | other shards, connections of the hot key's thread | 0.25 [0.24..0.33] | 7.30 [5.30..8.07] | 42.91 [29.98..81.29] |
| 90% | `shardcoredb` | all other keys | 0.22 [0.22..0.29] | 6.66 [5.75..7.25] | 42.80 [32.86..60.81] |
| 90% | `valkey-io3` | the hot key | 0.48 [0.46..0.62] | 11.01 [1.54..300.10] | 62.78 [9.18..373.43] |
| 90% | `valkey-io3` | all other keys | 0.47 [0.46..0.62] | 10.96 [1.55..299.75] | 61.96 [8.89..371.52] |

**4 server cores, 214,500 requests/s in all, hot key only written**, latency in ms:

| to the hot key | server | requests for | p50 | p99 | p99.9 |
|---:|---|---|---:|---:|---:|
| 0% | `shardcoredb` | other keys of its shard | 0.23 [0.21..0.31] | 9.88 [1.11..280.24] | 45.27 [6.23..366.21] |
| 0% | `shardcoredb` | other shards, connections of other threads | 0.23 [0.20..0.31] | 10.10 [1.31..286.35] | 54.81 [7.17..373.06] |
| 0% | `shardcoredb` | other shards, connections of the hot key's thread | 0.26 [0.24..0.35] | 12.10 [1.41..284.41] | 59.36 [7.74..358.89] |
| 0% | `shardcoredb` | all other keys | 0.24 [0.21..0.32] | 10.44 [1.27..284.05] | 53.79 [7.03..368.97] |
| 0% | `valkey-io3` | all other keys | 0.34 [0.33..0.48] | 6.70 [2.20..226.37] | 54.13 [9.54..340.74] |
| 25% | `shardcoredb` | the hot key | 0.22 [0.21..0.32] | 14.95 [9.08..231.32] | 58.83 [43.70..306.45] |
| 25% | `shardcoredb` | other keys of its shard | 0.22 [0.22..0.32] | 14.72 [9.09..245.26] | 61.30 [42.92..316.90] |
| 25% | `shardcoredb` | other shards, connections of other threads | 0.21 [0.21..0.31] | 15.99 [8.91..240.46] | 60.72 [43.90..319.82] |
| 25% | `shardcoredb` | other shards, connections of the hot key's thread | 0.24 [0.24..0.36] | 17.40 [10.07..254.05] | 63.60 [45.67..320.67] |
| 25% | `shardcoredb` | all other keys | 0.22 [0.22..0.32] | 15.97 [9.22..244.96] | 61.50 [44.12..319.54] |
| 25% | `valkey-io3` | the hot key | 0.39 [0.37..0.56] | 6.85 [4.47..236.03] | 64.62 [25.11..296.97] |
| 25% | `valkey-io3` | all other keys | 0.38 [0.37..0.55] | 6.49 [4.37..232.11] | 59.27 [24.89..297.28] |
| 50% | `shardcoredb` | the hot key | 0.22 [0.22..0.31] | 10.10 [6.78..10.95] | 50.54 [41.05..56.16] |
| 50% | `shardcoredb` | other keys of its shard | 0.22 [0.22..0.32] | 10.36 [6.72..11.28] | 52.20 [41.71..56.18] |
| 50% | `shardcoredb` | other shards, connections of other threads | 0.21 [0.21..0.29] | 8.64 [7.30..11.64] | 49.40 [44.85..53.21] |
| 50% | `shardcoredb` | other shards, connections of the hot key's thread | 0.25 [0.24..0.35] | 11.38 [7.29..13.99] | 56.54 [40.83..61.64] |
| 50% | `shardcoredb` | all other keys | 0.22 [0.22..0.31] | 9.99 [7.16..11.23] | 52.50 [43.25..53.70] |
| 50% | `valkey-io3` | the hot key | 0.44 [0.42..0.55] | 3.67 [1.38..8.86] | 41.30 [5.11..51.33] |
| 50% | `valkey-io3` | all other keys | 0.43 [0.42..0.55] | 3.67 [1.37..8.99] | 41.12 [4.75..52.32] |
| 75% | `shardcoredb` | the hot key | 0.23 [0.23..0.31] | 4.63 [3.58..17.03] | 19.53 [9.52..67.54] |
| 75% | `shardcoredb` | other keys of its shard | 0.23 [0.23..0.32] | 4.60 [3.56..18.75] | 18.71 [9.88..68.17] |
| 75% | `shardcoredb` | other shards, connections of other threads | 0.22 [0.21..0.29] | 5.61 [2.84..14.54] | 18.42 [9.97..67.87] |
| 75% | `shardcoredb` | other shards, connections of the hot key's thread | 0.26 [0.26..0.35] | 5.34 [5.21..19.99] | 21.43 [11.29..74.31] |
| 75% | `shardcoredb` | all other keys | 0.23 [0.22..0.31] | 5.31 [3.46..16.25] | 18.81 [10.26..69.77] |
| 75% | `valkey-io3` | the hot key | 0.52 [0.47..0.61] | 9.62 [2.15..51.31] | 73.98 [52.32..95.57] |
| 75% | `valkey-io3` | all other keys | 0.53 [0.47..0.61] | 9.75 [2.17..53.26] | 74.45 [51.07..96.71] |
| 90% | `shardcoredb` | the hot key | 0.27 [0.26..0.35] | 5.17 [3.12..252.69] | 29.11 [16.08..318.69] |
| 90% | `shardcoredb` | other keys of its shard | 0.24 [0.23..0.33] | 4.60 [2.74..257.43] | 27.62 [15.59..321.34] |
| 90% | `shardcoredb` | other shards, connections of other threads | 0.23 [0.22..0.30] | 3.46 [2.96..276.99] | 26.99 [10.52..359.80] |
| 90% | `shardcoredb` | other shards, connections of the hot key's thread | 0.27 [0.27..0.38] | 5.74 [3.82..254.01] | 29.56 [27.54..315.92] |
| 90% | `shardcoredb` | all other keys | 0.24 [0.23..0.32] | 3.70 [3.31..268.62] | 27.66 [14.35..344.60] |
| 90% | `valkey-io3` | the hot key | 0.52 [0.51..0.62] | 4.08 [1.85..266.88] | 37.65 [15.98..326.11] |
| 90% | `valkey-io3` | all other keys | 0.51 [0.51..0.62] | 3.97 [1.91..264.94] | 36.96 [15.72..326.24] |

Conditions of these steps. "Sent late" is the part of the latency that is the client's own: from the moment a request was due to the moment it was sent, over all requests.

| hot key | share | server | rate reached | sent late p50 / p99 / p99.9, ms | client CPU, cores | server CPU, cores | busiest server thread | errors | no reply |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|
| none | 0% | `shardcoredb` | 214,272 | 0.05 / 5.02 / 48.49 | 2.42 [2.40..2.48] | 3.00 [2.93..3.20] | 0.76 [0.74..0.82] | 0 | 0 |
| none | 0% | `valkey-io3` | 214,286 | 0.04 / 4.02 / 49.56 | 2.18 [2.14..2.26] | 3.00 [2.99..3.00] | 1.00 [1.00..1.00] | 0 | 0 |
| read | 25% | `shardcoredb` | 214,336 | 0.04 / 3.05 / 25.80 | 2.37 [2.27..2.37] | 2.98 [2.94..3.18] | 0.76 [0.75..0.82] | 0 | 0 |
| read | 25% | `valkey-io3` | 214,335 | 0.04 / 1.61 / 33.83 | 2.11 [2.10..2.17] | 3.00 [3.00..3.00] | 1.00 [1.00..1.00] | 0 | 0 |
| read | 50% | `shardcoredb` | 214,484 | 0.05 / 24.05 / 89.72 | 2.36 [2.36..2.42] | 2.93 [2.78..3.16] | 0.75 [0.71..0.82] | 0 | 0 |
| read | 50% | `valkey-io3` | 214,497 | 0.04 / 6.49 / 62.99 | 2.09 [2.06..2.12] | 3.00 [3.00..3.00] | 1.00 [1.00..1.00] | 0 | 0 |
| read | 75% | `shardcoredb` | 214,506 | 0.05 / 2.40 / 38.89 | 2.32 [2.16..2.37] | 2.91 [2.87..3.04] | 0.76 [0.75..0.80] | 0 | 0 |
| read | 75% | `valkey-io3` | 214,498 | 0.04 / 9.56 / 76.90 | 2.04 [2.02..2.13] | 3.00 [2.99..3.00] | 1.00 [1.00..1.00] | 0 | 0 |
| read | 90% | `shardcoredb` | 214,591 | 0.04 / 2.17 / 33.08 | 2.28 [2.21..2.31] | 2.84 [2.79..2.98] | 0.76 [0.72..0.78] | 0 | 0 |
| read | 90% | `valkey-io3` | 214,589 | 0.04 / 6.46 / 54.56 | 2.10 [2.04..2.11] | 2.99 [2.99..3.00] | 1.00 [1.00..1.00] | 0 | 0 |
| write | 25% | `shardcoredb` | 214,336 | 0.05 / 6.30 / 51.66 | 2.40 [2.39..2.41] | 2.97 [2.93..3.20] | 0.77 [0.75..0.83] | 0 | 0 |
| write | 25% | `valkey-io3` | 214,335 | 0.04 / 3.09 / 57.07 | 2.15 [2.15..2.18] | 2.99 [2.99..3.00] | 1.00 [1.00..1.00] | 0 | 0 |
| write | 50% | `shardcoredb` | 214,484 | 0.05 / 3.54 / 36.51 | 2.31 [2.29..2.38] | 2.95 [2.91..3.21] | 0.79 [0.75..0.84] | 0 | 0 |
| write | 50% | `valkey-io3` | 214,497 | 0.04 / 1.78 / 36.56 | 2.02 [2.01..2.11] | 3.00 [3.00..3.00] | 1.00 [1.00..1.00] | 0 | 0 |
| write | 75% | `shardcoredb` | 214,506 | 0.04 / 0.99 / 10.80 | 2.31 [2.30..2.31] | 2.96 [2.92..3.16] | 0.81 [0.78..0.81] | 0 | 0 |
| write | 75% | `valkey-io3` | 214,498 | 0.04 / 6.81 / 54.92 | 2.01 [1.98..2.08] | 3.00 [2.99..3.00] | 1.00 [1.00..1.00] | 0 | 0 |
| write | 90% | `shardcoredb` | 214,591 | 0.05 / 0.72 / 22.44 | 2.24 [2.22..2.34] | 2.94 [2.91..3.17] | 0.81 [0.80..0.81] | 0 | 0 |
| write | 90% | `valkey-io3` | 214,589 | 0.04 / 1.83 / 30.15 | 2.01 [1.93..2.12] | 3.00 [3.00..3.00] | 1.00 [1.00..1.00] | 0 | 0 |


## A snapshot under load: `mixed`

Per run:

| target | run | snapshot s | size MB | ops/s before | during | after | change | worst second | p99 ms before | max during | after | RSS MB before | max during | change | anon MB before | max during | change | complete |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `shardcoredb` | release-558477c/snapshot/mixed-run1/1 | 25.6 | 650 | 201,901 | 181,371 | 208,984 | -10.2% | -26.2% | 1.73 | 8.06 | 1.70 | 749 | 752 | +0.4% | 747 | 750 | +0.4% | yes |
| `shardcoredb` | release-558477c/snapshot/mixed-run2/1 | 25.9 | 650 | 195,513 | 180,584 | 207,952 | -7.6% | -30.0% | 1.78 | 12.73 | 1.61 | 749 | 751 | +0.4% | 747 | 749 | +0.3% | yes |
| `shardcoredb` | release-558477c/snapshot/mixed-run3/1 | 26.5 | 650 | 321,934 | 273,960 | 325,799 | -14.9% | -61.2% | 1.10 | 5.54 | 1.03 | 749 | 752 | +0.4% | 747 | 750 | +0.4% | yes |

Median over the runs [lowest..highest]:

| target | runs | snapshot s | size MB | ops/s before | ops change during | worst second | worst second ops/s | requests lost | p99 ms before | p99 max during | p99 ms after | RSS change | anon change |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `shardcoredb` | 3 | 25.9 [25.6..26.5] | 650 [650..650] | 201,901 [195,513..321,934] | -10.2% [-14.9%..-7.6%] | -30.0% [-61.2%..-26.2%] | 136,804 [124,929..148,985] | 533,781 [388,151..1,295,297] | 1.73 [1.10..1.78] | 8.06 [5.54..12.73] | 1.61 [1.03..1.70] | +0.4% [+0.4%..+0.4%] | +0.4% [+0.3%..+0.4%] |

Longest time a client got nothing, in ms: median over the runs [lowest..highest]. `write holds` and `waits in place` are counted by ShardcoreDB (`INFO persistence`), since its start:

| load | target | runs | snapshot s | before the snapshot | during it | write holds | waits in place |
|---|---|---:|---:|---:|---:|---:|---:|
| mixed | `shardcoredb` | 3 | 25.9 [25.6..26.5] | 170.6 [60.6..234.0] | 92.1 [71.4..215.1] | 0 [0..0] | 0 [0..0] |

## A snapshot under load: `set`

Per run:

| target | run | snapshot s | size MB | ops/s before | during | after | change | worst second | p99 ms before | max during | after | RSS MB before | max during | change | anon MB before | max during | change | complete |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `shardcoredb` | release-558477c/snapshot/set-run1/1 | 25.7 | 650 | 207,727 | 182,958 | 208,405 | -11.9% | -64.8% | 1.73 | 38.66 | 1.77 | 749 | 751 | +0.3% | 747 | 750 | +0.3% | yes |
| `shardcoredb` | release-558477c/snapshot/set-run2/1 | 24.7 | 650 | 325,637 | 275,289 | 323,447 | -15.5% | -47.3% | 1.07 | 4.22 | 1.03 | 749 | 752 | +0.4% | 747 | 750 | +0.4% | yes |
| `shardcoredb` | release-558477c/snapshot/set-run3/1 | 24.7 | 650 | 314,617 | 284,502 | 317,054 | -9.6% | -29.7% | 1.07 | 3.36 | 0.99 | 748 | 750 | +0.3% | 746 | 748 | +0.3% | yes |

Median over the runs [lowest..highest]:

| target | runs | snapshot s | size MB | ops/s before | ops change during | worst second | worst second ops/s | requests lost | p99 ms before | p99 max during | p99 ms after | RSS change | anon change |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `shardcoredb` | 3 | 24.7 [24.7..25.7] | 650 [650..650] | 314,617 [207,727..325,637] | -11.9% [-15.5%..-9.6%] | -47.3% [-64.8%..-29.7%] | 171,535 [73,215..221,221] | 752,897 [643,978..1,258,700] | 1.07 [1.07..1.73] | 4.22 [3.36..38.66] | 1.03 [0.99..1.77] | +0.3% [+0.3%..+0.4%] | +0.3% [+0.3%..+0.4%] |

Longest time a client got nothing, in ms: median over the runs [lowest..highest]. `write holds` and `waits in place` are counted by ShardcoreDB (`INFO persistence`), since its start:

| load | target | runs | snapshot s | before the snapshot | during it | write holds | waits in place |
|---|---|---:|---:|---:|---:|---:|---:|
| set | `shardcoredb` | 3 | 24.7 [24.7..25.7] | 50.9 [37.7..96.0] | 114.8 [75.9..146.0] | 0 [0..0] | 0 [0..0] |
