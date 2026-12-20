# Baseline baseline-c

2 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, proactor threads for Dragonfly).

Values are the mean over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 238,294 | 119,147 | ±0.6% (1.2%) | 0.591 | 1.539 | 4.375 | ±14.8% (29.6%) | 140 | 1.92 | 53% |
| redis | 0-1 | 3 | 236,932 | 118,466 | ±2.3% (4.7%) | 0.575 | 1.527 | 4.239 | ±17.0% (34.0%) | 137 | 1.94 | 50% |
| redis-1t | 0 | 1 | 140,418 | 140,418 | ±0.3% (0.6%) | 1.003 | 2.143 | 7.503 | ±1.9% (3.8%) | 136 | 0.98 | 30% |
| valkey | 0-1 | 2 | 147,159 | 73,579 | ±0.2% (0.4%) | 0.983 | 1.807 | 6.271 | ±18.9% (37.8%) | 129 | 1.98 | 28% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 216,723 | 108,362 | ±0.6% (1.2%) | 0.639 | 1.951 | 6.095 | ±12.9% (25.7%) | 140 | 1.92 | 51% |
| redis | 0-1 | 3 | 206,476 | 103,238 | ±2.4% (4.7%) | 0.631 | 1.835 | 6.879 | ±9.3% (18.6%) | 137 | 1.92 | 47% |
| redis-1t | 0 | 1 | 128,014 | 128,014 | ±1.2% (2.5%) | 1.071 | 2.639 | 13.439 | ±26.7% (53.3%) | 136 | 0.98 | 29% |
| valkey | 0-1 | 2 | 145,905 | 72,952 | ±1.0% (2.1%) | 0.995 | 1.815 | 5.439 | ±20.6% (41.2%) | 129 | 1.98 | 28% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 217,359 | 108,680 | ±6.1% (12.1%) | 0.627 | 2.151 | 8.911 | ±39.3% (78.6%) | 140 | 1.92 | 51% |
| redis | 0-1 | 3 | 225,322 | 112,661 | ±1.4% (2.8%) | 0.587 | 1.795 | 6.799 | ±7.3% (14.6%) | 137 | 1.92 | 50% |
| redis-1t | 0 | 1 | 142,340 | 142,340 | ±0.4% (0.8%) | 1.003 | 2.095 | 5.279 | ±1.8% (3.6%) | 136 | 0.98 | 29% |
| valkey | 0-1 | 2 | 146,770 | 73,385 | ±2.3% (4.6%) | 0.979 | 1.987 | 6.399 | ±32.0% (64.0%) | 129 | 1.98 | 28% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| dragonfly | 14.1 | 139.6 | 132 | ±0.0% (0.0%) | 183,707 |
| redis | 23.9 | 136.6 | 118 | ±0.1% (0.2%) | 208,043 |
| redis-1t | 23.8 | 135.6 | 117 | ±0.0% (0.0%) | 123,302 |
| valkey | 12.6 | 130.9 | 124 | ±0.3% (0.7%) | 133,852 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## warnings

- dragonfly/get: 1 of 2 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- redis/get: 1 of 2 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- redis/set: 1 of 2 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- redis-1t/mixed: 1 of 2 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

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
