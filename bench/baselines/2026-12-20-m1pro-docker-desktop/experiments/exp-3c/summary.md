# Baseline exp-3c

1 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 125 connections (5 threads x 25), pipeline 1; client cpus 3-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, proactor threads for Dragonfly).

Values are the mean over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-2 | 3 | 292,781 | 97,594 | n/a | 0.319 | 1.775 | 3.759 | n/a | 124 | 2.71 | 74% |
| redis | 0-2 | 4 | 266,187 | 88,729 | n/a | 0.375 | 1.767 | 3.151 | n/a | 138 | 2.36 | 66% |
| valkey | 0-2 | 3 | 225,648 | 75,216 | n/a | 0.455 | 2.191 | 9.151 | n/a | 130 | 2.89 | 62% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| dragonfly | 14.3 | 123.9 | 115 | n/a | 258,245 |
| redis | 23.9 | 136.9 | 118 | n/a | 223,752 |
| valkey | 12.9 | 130.7 | 124 | n/a | 241,718 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## warnings

- dragonfly/get: 1 of 1 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=exp-3c
date_utc=2026-12-20T13:58:57Z
host_os=Darwin 23.5.0 arm64
docker_server=24.0.6
docker_os=Docker Desktop
docker_kernel=6.4.16-linuxkit
docker_ncpu=8
docker_mem_bytes=8232906752
host_cpu=Apple M1 Pro
thp=always [madvise] never
memtier=memtier_benchmark v=2.6.2 sha=00000000:0 bits=64 libevent=2.1.12-stable openssl=OpenSSL 3.0.2 15 Mar 2022 prometheus=yes
server_cpus=0-2 client_cpus=3-7
threads: redis_io=4 valkey_io=3 dragonfly=3 memtier=5
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_range=3600-7200 conns=125 pipeline=1 duration=15 warmup=3 runs=1
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  valkey/valkey:9.2.2 valkey/valkey@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91
```
