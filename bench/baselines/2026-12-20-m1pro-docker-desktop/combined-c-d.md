# Baseline baseline-c + baseline-d

4 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, proactor threads for Dragonfly).

Values are the mean over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 232,748 | 116,374 | ±5.0% (10.0%) | 0.601 | 1.735 | 5.395 | ±43.7% (87.5%) | 140 | 1.92 | 53% |
| redis | 0-1 | 3 | 239,493 | 119,747 | ±2.7% (5.5%) | 0.571 | 1.499 | 4.055 | ±19.7% (39.5%) | 137 | 1.93 | 51% |
| redis-1t | 0 | 1 | 142,454 | 142,454 | ±1.8% (3.5%) | 1.005 | 2.089 | 5.335 | ±42.3% (84.6%) | 136 | 0.98 | 30% |
| valkey | 0-1 | 2 | 147,280 | 73,640 | ±1.3% (2.6%) | 0.981 | 1.829 | 5.663 | ±24.3% (48.6%) | 129 | 1.98 | 28% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 214,175 | 107,087 | ±2.3% (4.6%) | 0.643 | 2.009 | 6.967 | ±21.1% (42.3%) | 140 | 1.92 | 50% |
| redis | 0-1 | 3 | 205,570 | 102,785 | ±4.5% (9.0%) | 0.633 | 1.927 | 6.931 | ±49.7% (99.5%) | 137 | 1.92 | 46% |
| redis-1t | 0 | 1 | 131,203 | 131,203 | ±3.9% (7.7%) | 1.067 | 2.423 | 9.647 | ±62.9% (125.7%) | 136 | 0.98 | 28% |
| valkey | 0-1 | 2 | 146,206 | 73,103 | ±2.2% (4.4%) | 0.993 | 1.849 | 5.479 | ±24.8% (49.6%) | 129 | 1.98 | 28% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 222,093 | 111,047 | ±7.2% (14.4%) | 0.621 | 2.005 | 7.095 | ±60.0% (120.0%) | 140 | 1.92 | 49% |
| redis | 0-1 | 3 | 229,740 | 114,870 | ±2.8% (5.5%) | 0.583 | 1.693 | 5.759 | ±24.7% (49.5%) | 137 | 1.92 | 50% |
| redis-1t | 0 | 1 | 140,316 | 140,316 | ±4.5% (8.9%) | 1.009 | 2.243 | 6.539 | ±63.7% (127.5%) | 136 | 0.98 | 29% |
| valkey | 0-1 | 2 | 146,644 | 73,322 | ±2.3% (4.6%) | 0.979 | 2.027 | 5.871 | ±34.9% (69.8%) | 129 | 1.98 | 28% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| dragonfly | 14.0 | 139.6 | 132 | ±0.0% (0.1%) | 201,021 |
| redis | 23.9 | 136.6 | 118 | ±0.1% (0.3%) | 208,121 |
| redis-1t | 23.8 | 135.6 | 117 | ±0.0% (0.0%) | 122,586 |
| valkey | 12.6 | 131.0 | 124 | ±0.3% (0.7%) | 135,886 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## warnings

- dragonfly/get: 1 of 4 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- redis/get: 2 of 4 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- redis/set: 1 of 4 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- redis/mixed: 1 of 4 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- redis-1t/mixed: 1 of 4 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=baseline-c
date_utc=2026-12-20T14:02:00Z
host_os=Darwin 23.5.0 arm64
docker_server=24.0.6
docker_os=Docker Desktop
docker_kernel=6.4.16-linuxkit
docker_ncpu=8
docker_mem_bytes=8232906752
host_cpu=Apple M1 Pro
thp=always [madvise] never
memtier=memtier_benchmark v=2.6.2 sha=00000000:0 bits=64 libevent=2.1.12-stable openssl=OpenSSL 3.0.2 15 Mar 2022 prometheus=yes
server_cpus=0-1 client_cpus=2-7 single_cpu(redis-1t)=0
threads: redis-1t_io=1 redis_io=3 valkey_io=2 dragonfly=2 memtier=6
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_range=3600-7200 conns=150 pipeline=1 duration=30 warmup=5 runs=2
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  valkey/valkey:9.2.2 valkey/valkey@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91
```

