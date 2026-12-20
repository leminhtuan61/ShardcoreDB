# Baseline baseline-a

2 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, proactor threads for Dragonfly).

Values are the mean over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 228,267 | 114,134 | ±3.2% (6.4%) | 0.611 | 1.831 | 7.087 | ±38.2% (76.3%) | 140 | 1.91 | 51% |
| redis | 0-1 | 3 | 228,998 | 114,499 | ±4.2% (8.5%) | 0.579 | 1.875 | 6.663 | ±39.3% (78.5%) | 137 | 1.92 | 50% |
| valkey | 0-1 | 2 | 135,621 | 67,810 | ±7.7% (15.3%) | 0.991 | 3.307 | 15.471 | ±55.5% (111.1%) | 129 | 1.98 | 28% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 213,984 | 106,992 | ±0.9% (1.8%) | 0.643 | 2.043 | 7.007 | ±5.9% (11.9%) | 140 | 1.92 | 49% |
| redis | 0-1 | 3 | 207,818 | 103,909 | ±4.1% (8.2%) | 0.639 | 1.883 | 5.047 | ±38.2% (76.4%) | 137 | 1.94 | 46% |
| valkey | 0-1 | 2 | 132,220 | 66,110 | ±7.0% (14.1%) | 1.007 | 3.495 | 15.791 | ±48.3% (96.7%) | 129 | 1.98 | 29% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 226,730 | 113,365 | ±1.9% (3.7%) | 0.619 | 1.755 | 6.111 | ±7.9% (15.7%) | 140 | 1.92 | 51% |
| redis | 0-1 | 3 | 231,268 | 115,634 | ±2.4% (4.8%) | 0.587 | 1.587 | 4.671 | ±28.8% (57.5%) | 137 | 1.94 | 50% |
| valkey | 0-1 | 2 | 148,417 | 74,209 | ±2.2% (4.3%) | 0.975 | 1.987 | 5.495 | ±30.4% (60.9%) | 129 | 1.98 | 27% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| dragonfly | 14.1 | 139.7 | 132 | ±0.0% (0.1%) | 213,878 |
| redis | 23.9 | 136.5 | 118 | ±0.0% (0.0%) | 211,252 |
| valkey | 12.6 | 131.3 | 124 | ±0.1% (0.2%) | 147,219 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## warnings

- dragonfly/set: 1 of 2 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- redis/set: 1 of 2 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- dragonfly/mixed: 1 of 2 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- redis/mixed: 1 of 2 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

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
