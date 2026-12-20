# Baseline baseline-d

2 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, proactor threads for Dragonfly).

Values are the mean over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 227,201 | 113,600 | ±4.7% (9.4%) | 0.611 | 1.931 | 6.415 | ±31.7% (63.4%) | 140 | 1.90 | 54% |
| redis | 0-1 | 3 | 242,055 | 121,027 | ±1.0% (2.0%) | 0.567 | 1.471 | 3.871 | ±13.2% (26.5%) | 137 | 1.93 | 52% |
| redis-1t | 0 | 1 | 144,490 | 144,490 | ±0.4% (0.7%) | 1.007 | 2.035 | 3.167 | ±1.0% (2.0%) | 136 | 0.99 | 29% |
| valkey | 0-1 | 2 | 147,401 | 73,701 | ±1.3% (2.5%) | 0.979 | 1.851 | 5.055 | ±7.0% (13.9%) | 129 | 1.98 | 28% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 211,626 | 105,813 | ±1.6% (3.2%) | 0.647 | 2.067 | 7.839 | ±5.3% (10.6%) | 140 | 1.91 | 48% |
| redis | 0-1 | 3 | 204,665 | 102,332 | ±4.5% (9.1%) | 0.635 | 2.019 | 6.983 | ±49.4% (98.8%) | 137 | 1.92 | 46% |
| redis-1t | 0 | 1 | 134,392 | 134,392 | ±1.6% (3.2%) | 1.063 | 2.207 | 5.855 | ±16.4% (32.8%) | 136 | 0.98 | 28% |
| valkey | 0-1 | 2 | 146,507 | 73,254 | ±2.2% (4.4%) | 0.991 | 1.883 | 5.519 | ±24.6% (49.3%) | 129 | 1.98 | 28% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 226,827 | 113,414 | ±4.2% (8.3%) | 0.615 | 1.859 | 5.279 | ±26.1% (52.1%) | 140 | 1.92 | 48% |
| redis | 0-1 | 3 | 234,158 | 117,079 | ±0.3% (0.6%) | 0.579 | 1.591 | 4.719 | ±5.8% (11.5%) | 137 | 1.93 | 51% |
| redis-1t | 0 | 1 | 138,292 | 138,292 | ±4.5% (9.1%) | 1.015 | 2.391 | 7.799 | ±53.4% (106.9%) | 136 | 0.98 | 29% |
| valkey | 0-1 | 2 | 146,517 | 73,258 | ±1.7% (3.4%) | 0.979 | 2.067 | 5.343 | ±1.8% (3.6%) | 129 | 1.98 | 28% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| dragonfly | 14.0 | 139.6 | 132 | ±0.0% (0.1%) | 218,334 |
| redis | 23.9 | 136.7 | 118 | ±0.1% (0.2%) | 208,199 |
| redis-1t | 23.8 | 135.6 | 117 | ±0.0% (0.0%) | 121,869 |
| valkey | 12.6 | 131.1 | 124 | ±0.1% (0.3%) | 137,919 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## warnings

- redis/get: 1 of 2 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- redis/mixed: 1 of 2 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=baseline-d
date_utc=2026-12-20T14:16:41Z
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
