# Baseline baseline-a + baseline-b + baseline-c + baseline-d

8 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, proactor threads for Dragonfly).

Values are the mean over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 228,533 | 114,267 | ±6.0% (11.9%) | 0.608 | 1.814 | 6.805 | ±69.9% (139.9%) | 140 | 1.91 | 53% |
| redis | 0-1 | 3 | 236,825 | 118,413 | ±5.3% (10.7%) | 0.573 | 1.580 | 4.849 | ±61.0% (122.1%) | 137 | 1.92 | 51% |
| valkey | 0-1 | 2 | 144,977 | 72,488 | ±9.2% (18.4%) | 0.982 | 2.161 | 7.853 | ±131.7% (263.4%) | 129 | 1.98 | 28% |
| redis-1t | 0 | 1 | 142,454 | 142,454 | ±1.8% (3.5%) | 1.005 | 2.089 | 5.335 | ±42.3% (84.6%) | 136 | 0.98 | 30% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 215,579 | 107,790 | ±3.2% (6.3%) | 0.642 | 1.957 | 6.523 | ±26.7% (53.5%) | 140 | 1.92 | 50% |
| redis | 0-1 | 3 | 205,240 | 102,620 | ±5.7% (11.4%) | 0.636 | 1.977 | 6.479 | ±56.4% (112.9%) | 137 | 1.93 | 46% |
| valkey | 0-1 | 2 | 142,294 | 71,147 | ±9.4% (18.8%) | 0.998 | 2.273 | 8.235 | ±117.0% (233.9%) | 129 | 1.98 | 28% |
| redis-1t | 0 | 1 | 131,203 | 131,203 | ±3.9% (7.7%) | 1.067 | 2.423 | 9.647 | ±62.9% (125.7%) | 136 | 0.98 | 28% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 224,037 | 112,018 | ±8.3% (16.6%) | 0.620 | 1.902 | 6.613 | ±70.5% (141.1%) | 140 | 1.92 | 50% |
| redis | 0-1 | 3 | 229,299 | 114,650 | ±5.7% (11.3%) | 0.585 | 1.724 | 5.597 | ±46.9% (93.8%) | 137 | 1.92 | 50% |
| valkey | 0-1 | 2 | 146,223 | 73,111 | ±4.1% (8.3%) | 0.978 | 2.029 | 6.061 | ±42.4% (84.7%) | 129 | 1.98 | 28% |
| redis-1t | 0 | 1 | 140,316 | 140,316 | ±4.5% (8.9%) | 1.009 | 2.243 | 6.539 | ±63.7% (127.5%) | 136 | 0.98 | 29% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| dragonfly | 14.0 | 139.7 | 132 | ±0.1% (0.2%) | 207,409 |
| redis | 23.9 | 136.6 | 118 | ±0.1% (0.3%) | 202,290 |
| valkey | 12.6 | 131.1 | 124 | ±0.4% (0.8%) | 139,599 |
| redis-1t | 23.8 | 135.6 | 117 | ±0.0% (0.0%) | 122,586 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## warnings

- dragonfly/get: 1 of 8 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- redis/get: 3 of 8 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- dragonfly/set: 2 of 8 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- redis/set: 2 of 8 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey/set: 1 of 8 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- dragonfly/mixed: 1 of 8 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- redis/mixed: 2 of 8 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- redis-1t/mixed: 1 of 4 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=baseline-a
date_utc=2026-12-20T13:35:16Z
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
threads: redis_io=3 valkey_io=2 dragonfly=2 memtier=6
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_range=3600-7200 conns=150 pipeline=1 duration=30 warmup=5 runs=2
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  valkey/valkey:9.2.2 valkey/valkey@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91
```

