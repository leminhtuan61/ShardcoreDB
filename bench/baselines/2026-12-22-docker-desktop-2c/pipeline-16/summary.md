# Baseline p16-get-r1-log + p16-get-r2-log + p16-get-r3-log + p16-set-r1-log + p16-set-r2-log + p16-set-r3-log + p16-mixed-r1-log + p16-mixed-r2-log + p16-mixed-r3-log + p16-incr-r1-log + p16-incr-r2-log + p16-incr-r3-log + p16-setnx-r1-log + p16-setnx-r2-log + p16-setnx-r3-log + p16-overwrite-r1-log + p16-overwrite-r2-log + p16-overwrite-r3-log + p16-get-r1-slab + p16-get-r2-slab + p16-get-r3-slab + p16-set-r1-slab + p16-set-r2-slab + p16-set-r3-slab + p16-mixed-r1-slab + p16-mixed-r2-slab + p16-mixed-r3-slab + p16-incr-r1-slab + p16-incr-r2-slab + p16-incr-r3-slab + p16-setnx-r1-slab + p16-setnx-r2-slab + p16-setnx-r3-slab + p16-overwrite-r1-slab + p16-overwrite-r2-slab + p16-overwrite-r3-slab + p16-get-r1-valkey + p16-get-r2-valkey + p16-get-r3-valkey + p16-set-r1-valkey + p16-set-r2-valkey + p16-set-r3-valkey + p16-mixed-r1-valkey + p16-mixed-r2-valkey + p16-mixed-r3-valkey + p16-incr-r1-valkey + p16-incr-r2-valkey + p16-incr-r3-valkey + p16-setnx-r1-valkey + p16-setnx-r2-valkey + p16-setnx-r3-valkey + p16-overwrite-r1-valkey + p16-overwrite-r2-valkey + p16-overwrite-r3-valkey + p16-get-r1-dragonfly + p16-get-r2-dragonfly + p16-get-r3-dragonfly + p16-set-r1-dragonfly + p16-set-r2-dragonfly + p16-set-r3-dragonfly + p16-mixed-r1-dragonfly + p16-mixed-r2-dragonfly + p16-mixed-r3-dragonfly + p16-incr-r1-dragonfly + p16-incr-r2-dragonfly + p16-incr-r3-dragonfly + p16-setnx-r1-dragonfly + p16-setnx-r2-dragonfly + p16-setnx-r3-dragonfly + p16-overwrite-r1-dragonfly + p16-overwrite-r2-dragonfly + p16-overwrite-r3-dragonfly

72 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 2,082,159 | 1,041,079 | ±11.8% (23.7%) | 1.087 | 3.007 | 6.015 | ±27.5% (55.0%) | 99 | 1.84 | 61% |
| overkilldb-previous | 0-1 | 2 | 1,790,863 | 895,431 | ±9.7% (19.5%) | 1.143 | 5.183 | 12.159 | ±44.5% (88.9%) | 96 | 1.76 | 58% |
| valkey | 0-1 | 2 | 1,719,962 | 859,981 | ±8.0% (16.1%) | 1.335 | 3.167 | 6.463 | ±32.8% (65.7%) | 130 | 1.97 | 33% |
| dragonfly | 0-1 | 2 | 1,322,327 | 661,163 | ±9.2% (18.4%) | 1.663 | 4.287 | 9.407 | ±27.0% (54.1%) | 142 | 1.92 | 30% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 1,789,393 | 894,696 | ±5.3% (10.5%) | 1.255 | 3.839 | 8.127 | ±44.9% (89.9%) | 98 | 1.78 | 60% |
| overkilldb-previous | 0-1 | 2 | 1,951,018 | 975,509 | ±11.0% (22.0%) | 1.151 | 3.375 | 10.879 | ±56.2% (112.5%) | 98 | 1.83 | 64% |
| valkey | 0-1 | 2 | 1,423,955 | 711,978 | ±0.3% (0.6%) | 1.607 | 3.295 | 8.383 | ±9.1% (18.3%) | 130 | 1.97 | 31% |
| dragonfly | 0-1 | 2 | 1,083,019 | 541,509 | ±1.4% (2.9%) | 2.095 | 4.479 | 9.343 | ±25.3% (50.6%) | 142 | 1.95 | 27% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 1,915,952 | 957,976 | ±10.1% (20.1%) | 1.183 | 2.991 | 8.383 | ±83.1% (166.2%) | 98 | 1.83 | 57% |
| overkilldb-previous | 0-1 | 2 | 2,115,467 | 1,057,733 | ±1.9% (3.8%) | 1.103 | 2.255 | 3.663 | ±19.4% (38.8%) | 95 | 1.90 | 68% |
| valkey | 0-1 | 2 | 1,711,424 | 855,712 | ±0.9% (1.7%) | 1.383 | 1.903 | 3.855 | ±17.5% (35.0%) | 130 | 1.98 | 36% |
| dragonfly | 0-1 | 2 | 1,344,958 | 672,479 | ±2.0% (3.9%) | 1.679 | 3.343 | 6.143 | ±23.7% (47.4%) | 142 | 1.96 | 32% |

## incr

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 2,179,357 | 1,089,678 | ±0.5% (1.1%) | 1.063 | 2.223 | 5.247 | ±13.5% (27.1%) | 94 | 1.87 | 65% |
| overkilldb-previous | 0-1 | 2 | 2,217,777 | 1,108,888 | ±0.6% (1.1%) | 1.039 | 2.191 | 6.303 | ±25.7% (51.5%) | 95 | 1.89 | 68% |
| valkey | 0-1 | 2 | 1,772,472 | 886,236 | ±1.4% (2.7%) | 1.327 | 1.919 | 4.735 | ±40.3% (80.6%) | 130 | 1.98 | 34% |
| dragonfly | 0-1 | 2 | 1,489,084 | 744,542 | ±0.5% (1.0%) | 1.519 | 3.007 | 4.991 | ±12.3% (24.6%) | 142 | 1.96 | 32% |

## setnx

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 1,524,650 | 762,325 | ±1.2% (2.3%) | 1.527 | 3.199 | 6.367 | ±12.0% (24.0%) | 828 | 1.90 | 51% |
| overkilldb-previous | 0-1 | 2 | 1,533,902 | 766,951 | ±2.8% (5.6%) | 1.511 | 3.279 | 6.591 | ±5.4% (10.8%) | 827 | 1.90 | 53% |
| valkey | 0-1 | 2 | 785,798 | 392,899 | ±5.2% (10.4%) | 2.495 | 13.183 | 36.863 | ±12.6% (25.2%) | 1166 | 1.98 | 19% |
| dragonfly | 0-1 | 2 | 833,317 | 416,658 | ±3.9% (7.8%) | 2.575 | 7.807 | 19.199 | ±31.1% (62.1%) | 1203 | 1.95 | 22% |

## overwrite

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 1,617,979 | 808,990 | ±23.5% (47.0%) | 1.439 | 3.023 | 6.879 | ±75.5% (151.1%) | 214 | 1.90 | 56% |
| overkilldb-previous | 0-1 | 2 | 1,511,076 | 755,538 | ±27.2% (54.4%) | 1.559 | 3.263 | 6.687 | ±114.3% (228.5%) | 198 | 1.87 | 51% |
| valkey | 0-1 | 2 | 1,194,318 | 597,159 | ±1.7% (3.4%) | 1.959 | 3.279 | 8.127 | ±18.7% (37.4%) | 238 | 1.98 | 27% |
| dragonfly | 0-1 | 2 | 916,126 | 458,063 | ±0.6% (1.3%) | 2.463 | 5.215 | 11.391 | ±20.0% (40.0%) | 234 | 1.95 | 24% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| overkilldb | 1.8 | 92.5 | 95 | ±1.8% (3.5%) | 1,637,479 |
| overkilldb-previous | 1.8 | 91.6 | 94 | ±2.0% (3.9%) | 1,592,535 |
| valkey | 12.6 | 131.8 | 125 | ±0.3% (0.5%) | 755,905 |
| dragonfly | 14.0 | 141.3 | 133 | ±0.1% (0.2%) | 889,173 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## warnings

- overkilldb-previous/get: 3 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- dragonfly/get: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- overkilldb-previous/set: 3 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- dragonfly/set: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- overkilldb/mixed: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- overkilldb-previous/mixed: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey/mixed: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- overkilldb/incr: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- overkilldb-previous/incr: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- overkilldb/setnx: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- overkilldb-previous/setnx: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- overkilldb-previous/overwrite: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
# 72 invocations of bench/run.sh, one per test, run and row (RUNS=1 each): 6 tests x 3 runs x 4 rows.
# The lines common to all invocations come first, then one block per invocation.
# Row overkilldb-previous: the invocations with a run_id ending in -slab, made in a checkout
# of 970aa877 with the bench/ directory of the harness commit; see README.md.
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
threads: valkey_io=2 dragonfly=2 overkilldb=2 memtier=6
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=16 duration=15 warmup=5 runs=1
tests: one per invocation (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1)
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  okbench-overkilldb:local (overkilldb) sha256:def1f2bbe3072918989055f3862459b4fef9f7c7a6136453d76953dff411e1ed
  okbench-overkilldb:local (overkilldb-previous) sha256:d7b92eb9d37027202bf70b0e4b87fb5c292369f9dc234b0ec710030bc41aa1b2
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d

Date, harness commit, load average, container CPU and host swap of every invocation: env.txt.
```
