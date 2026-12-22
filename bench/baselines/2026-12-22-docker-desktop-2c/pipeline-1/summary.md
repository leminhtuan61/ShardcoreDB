# Baseline p1-get-r1-log + p1-get-r2-log + p1-get-r3-log + p1-set-r1-log + p1-set-r2-log + p1-set-r3-log + p1-mixed-r1-log + p1-mixed-r2-log + p1-mixed-r3-log + p1-incr-r1-log + p1-incr-r2-log + p1-incr-r3-log + p1-setnx-r1-log + p1-setnx-r2-log + p1-setnx-r3-log + p1-overwrite-r1-log + p1-overwrite-r2-log + p1-overwrite-r3-log + p1-get-r1-slab + p1-get-r2-slab + p1-get-r3-slab + p1-set-r1-slab + p1-set-r2-slab + p1-set-r3-slab + p1-mixed-r1-slab + p1-mixed-r2-slab + p1-mixed-r3-slab + p1-incr-r1-slab + p1-incr-r2-slab + p1-incr-r3-slab + p1-setnx-r1-slab + p1-setnx-r2-slab + p1-setnx-r3-slab + p1-overwrite-r1-slab + p1-overwrite-r2-slab + p1-overwrite-r3-slab + p1-get-r1-valkey + p1-get-r2-valkey + p1-get-r3-valkey + p1-set-r1-valkey + p1-set-r2-valkey + p1-set-r3-valkey + p1-mixed-r1-valkey + p1-mixed-r2-valkey + p1-mixed-r3-valkey + p1-incr-r1-valkey + p1-incr-r2-valkey + p1-incr-r3-valkey + p1-setnx-r1-valkey + p1-setnx-r2-valkey + p1-setnx-r3-valkey + p1-overwrite-r1-valkey + p1-overwrite-r2-valkey + p1-overwrite-r3-valkey + p1-get-r1-dragonfly + p1-get-r2-dragonfly + p1-get-r3-dragonfly + p1-set-r1-dragonfly + p1-set-r2-dragonfly + p1-set-r3-dragonfly + p1-mixed-r1-dragonfly + p1-mixed-r2-dragonfly + p1-mixed-r3-dragonfly + p1-incr-r1-dragonfly + p1-incr-r2-dragonfly + p1-incr-r3-dragonfly + p1-setnx-r1-dragonfly + p1-setnx-r2-dragonfly + p1-setnx-r3-dragonfly + p1-overwrite-r1-dragonfly + p1-overwrite-r2-dragonfly + p1-overwrite-r3-dragonfly

72 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 338,831 | 169,415 | ±11.1% (22.3%) | 0.407 | 1.231 | 3.807 | ±50.8% (101.6%) | 85 | 1.91 | 74% |
| overkilldb-previous | 0-1 | 2 | 326,757 | 163,379 | ±7.7% (15.5%) | 0.423 | 1.527 | 5.183 | ±30.6% (61.2%) | 86 | 1.88 | 74% |
| valkey | 0-1 | 2 | 145,709 | 72,854 | ±6.7% (13.4%) | 0.983 | 1.951 | 7.231 | ±55.2% (110.5%) | 129 | 1.98 | 28% |
| dragonfly | 0-1 | 2 | 243,369 | 121,684 | ±1.1% (2.2%) | 0.607 | 1.191 | 2.239 | ±19.5% (39.1%) | 140 | 1.97 | 55% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 316,048 | 158,024 | ±3.6% (7.2%) | 0.431 | 1.487 | 4.351 | ±24.9% (49.8%) | 85 | 1.89 | 73% |
| overkilldb-previous | 0-1 | 2 | 331,266 | 165,633 | ±6.7% (13.4%) | 0.415 | 1.343 | 3.439 | ±36.6% (73.1%) | 85 | 1.89 | 73% |
| valkey | 0-1 | 2 | 140,742 | 70,371 | ±2.0% (4.1%) | 1.007 | 2.239 | 8.319 | ±7.2% (14.4%) | 129 | 1.98 | 28% |
| dragonfly | 0-1 | 2 | 208,501 | 104,250 | ±3.4% (6.9%) | 0.663 | 1.967 | 7.615 | ±5.1% (10.3%) | 140 | 1.91 | 50% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 338,015 | 169,007 | ±2.9% (5.8%) | 0.407 | 1.351 | 3.391 | ±24.9% (49.8%) | 85 | 1.90 | 74% |
| overkilldb-previous | 0-1 | 2 | 344,351 | 172,176 | ±3.1% (6.3%) | 0.407 | 1.279 | 3.071 | ±34.2% (68.3%) | 85 | 1.92 | 76% |
| valkey | 0-1 | 2 | 148,148 | 74,074 | ±1.0% (1.9%) | 0.991 | 1.495 | 3.599 | ±12.0% (24.0%) | 129 | 1.99 | 28% |
| dragonfly | 0-1 | 2 | 239,187 | 119,593 | ±4.1% (8.3%) | 0.599 | 1.471 | 3.647 | ±41.1% (82.3%) | 140 | 1.94 | 55% |

## incr

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 347,289 | 173,644 | ±1.4% (2.7%) | 0.407 | 1.151 | 2.511 | ±8.9% (17.8%) | 85 | 1.92 | 76% |
| overkilldb-previous | 0-1 | 2 | 347,849 | 173,924 | ±1.2% (2.3%) | 0.407 | 1.207 | 2.671 | ±5.3% (10.7%) | 85 | 1.93 | 76% |
| valkey | 0-1 | 2 | 151,106 | 75,553 | ±1.8% (3.5%) | 0.967 | 1.495 | 4.191 | ±54.0% (108.0%) | 129 | 1.98 | 28% |
| dragonfly | 0-1 | 2 | 241,823 | 120,912 | ±1.3% (2.5%) | 0.591 | 1.303 | 3.231 | ±9.4% (18.8%) | 140 | 1.95 | 54% |

## setnx

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 293,070 | 146,535 | ±4.4% (8.7%) | 0.471 | 1.415 | 3.967 | ±29.6% (59.1%) | 728 | 1.93 | 68% |
| overkilldb-previous | 0-1 | 2 | 301,330 | 150,665 | ±2.3% (4.5%) | 0.471 | 1.263 | 3.007 | ±18.6% (37.3%) | 753 | 1.94 | 70% |
| valkey | 0-1 | 2 | 144,074 | 72,037 | ±0.4% (0.9%) | 1.007 | 1.871 | 5.183 | ±21.2% (42.4%) | 576 | 1.99 | 27% |
| dragonfly | 0-1 | 2 | 197,495 | 98,748 | ±2.1% (4.1%) | 0.719 | 1.791 | 4.159 | ±20.7% (41.4%) | 887 | 1.96 | 47% |

## overwrite

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 315,397 | 157,698 | ±0.8% (1.6%) | 0.455 | 1.175 | 2.799 | ±6.8% (13.6%) | 199 | 1.94 | 71% |
| overkilldb-previous | 0-1 | 2 | 320,870 | 160,435 | ±1.5% (3.1%) | 0.447 | 1.215 | 2.767 | ±3.2% (6.4%) | 180 | 1.93 | 73% |
| valkey | 0-1 | 2 | 141,204 | 70,602 | ±0.4% (0.8%) | 1.039 | 1.695 | 4.351 | ±6.4% (12.8%) | 216 | 1.99 | 27% |
| dragonfly | 0-1 | 2 | 208,955 | 104,477 | ±2.8% (5.5%) | 0.695 | 1.487 | 3.503 | ±22.2% (44.5%) | 231 | 1.96 | 48% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| overkilldb | 1.8 | 85.2 | 87 | ±0.4% (0.7%) | 320,240 |
| overkilldb-previous | 1.8 | 85.2 | 87 | ±0.4% (0.8%) | 329,113 |
| valkey | 12.6 | 131.2 | 124 | ±0.4% (0.8%) | 145,404 |
| dragonfly | 14.0 | 140.0 | 132 | ±0.2% (0.3%) | 210,260 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## warnings

- overkilldb-previous/get: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- dragonfly/get: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- overkilldb/set: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- overkilldb-previous/set: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- dragonfly/set: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- overkilldb-previous/mixed: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- dragonfly/mixed: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- overkilldb/incr: 3 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- dragonfly/incr: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- overkilldb/setnx: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- overkilldb-previous/setnx: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- dragonfly/setnx: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey/overwrite: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- dragonfly/overwrite: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=1 duration=30 warmup=5 runs=1
tests: one per invocation (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1)
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  okbench-overkilldb:local (overkilldb) sha256:def1f2bbe3072918989055f3862459b4fef9f7c7a6136453d76953dff411e1ed
  okbench-overkilldb:local (overkilldb-previous) sha256:d7b92eb9d37027202bf70b0e4b87fb5c292369f9dc234b0ec710030bc41aa1b2
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d

Date, harness commit, load average, container CPU and host swap of every invocation: env.txt.
```
