# Baseline baseline-b

2 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, proactor threads for Dragonfly).

Values are the mean over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 220,370 | 110,185 | ±3.6% (7.2%) | 0.619 | 1.955 | 9.343 | ±41.8% (83.6%) | 140 | 1.90 | 52% |
| redis | 0-1 | 3 | 239,316 | 119,658 | ±0.6% (1.2%) | 0.571 | 1.447 | 4.623 | ±1.0% (2.1%) | 137 | 1.90 | 50% |
| valkey | 0-1 | 2 | 149,727 | 74,863 | ±1.5% (2.9%) | 0.975 | 1.679 | 4.615 | ±26.9% (53.7%) | 129 | 1.98 | 27% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 219,984 | 109,992 | ±0.9% (1.8%) | 0.639 | 1.767 | 5.151 | ±7.5% (14.9%) | 140 | 1.93 | 51% |
| redis | 0-1 | 3 | 201,999 | 101,000 | ±4.5% (9.0%) | 0.639 | 2.171 | 7.007 | ±27.9% (55.7%) | 137 | 1.92 | 46% |
| valkey | 0-1 | 2 | 144,542 | 72,271 | ±0.5% (1.1%) | 0.999 | 1.899 | 6.191 | ±17.8% (35.7%) | 129 | 1.98 | 28% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 225,230 | 112,615 | ±7.2% (14.3%) | 0.619 | 1.843 | 6.151 | ±49.8% (99.6%) | 140 | 1.92 | 50% |
| redis | 0-1 | 3 | 226,449 | 113,224 | ±5.7% (11.5%) | 0.587 | 1.923 | 6.199 | ±38.3% (76.7%) | 137 | 1.92 | 50% |
| valkey | 0-1 | 2 | 143,186 | 71,593 | ±2.5% (5.1%) | 0.979 | 2.075 | 7.007 | ±27.9% (55.7%) | 129 | 1.96 | 28% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| dragonfly | 14.0 | 139.7 | 132 | ±0.1% (0.2%) | 213,717 |
| redis | 23.9 | 136.6 | 118 | ±0.0% (0.1%) | 181,665 |
| valkey | 12.6 | 131.0 | 124 | ±0.2% (0.3%) | 139,408 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## warnings

- redis/get: 1 of 2 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- dragonfly/set: 1 of 2 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey/set: 1 of 2 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=baseline-b
date_utc=2026-12-20T13:46:03Z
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
