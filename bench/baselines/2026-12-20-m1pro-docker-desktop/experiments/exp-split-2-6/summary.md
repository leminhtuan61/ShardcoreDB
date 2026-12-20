# Baseline exp-split-2-6

1 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, proactor threads for Dragonfly).

Values are the mean over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 240,592 | 120,296 | n/a | 0.599 | 1.343 | 2.687 | n/a | 140 | 1.92 | 52% |
| redis | 0-1 | 2 | 127,218 | 63,609 | n/a | 1.015 | 2.223 | 2.959 | n/a | 137 | 1.10 | 31% |
| valkey | 0-1 | 2 | 146,150 | 73,075 | n/a | 0.975 | 2.623 | 7.007 | n/a | 129 | 1.96 | 28% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-1 | 2 | 226,198 | 113,099 | n/a | 0.607 | 2.079 | 7.583 | n/a | 140 | 1.87 | 52% |
| redis | 0-1 | 2 | 122,674 | 61,337 | n/a | 1.031 | 2.319 | 6.015 | n/a | 137 | 1.10 | 31% |
| valkey | 0-1 | 2 | 144,549 | 72,275 | n/a | 0.983 | 2.255 | 8.511 | n/a | 129 | 1.97 | 29% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| dragonfly | 14.0 | 139.7 | 132 | n/a | 204,864 |
| redis | 24.0 | 136.2 | 118 | n/a | 118,710 |
| valkey | 12.6 | 130.3 | 123 | n/a | 142,182 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## environment

```
run_id=exp-split-2-6
date_utc=2026-12-20T13:28:14Z
host_os=Darwin 23.5.0 arm64
docker_server=24.0.6
docker_os=Docker Desktop
docker_kernel=6.4.16-linuxkit
docker_ncpu=8
docker_mem_bytes=8232906752
cpu_model=CPU part : 0x000
thp=always [madvise] never
memtier=memtier_benchmark v=2.6.2 sha=00000000:0 bits=64 libevent=2.1.12-stable openssl=OpenSSL 3.0.2 15 Mar 2022 prometheus=yes
server_cpus=0-1 client_cpus=2-7
threads: redis_io=2 valkey_io=2 dragonfly=2 memtier=6
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_range=3600-7200 conns=150 pipeline=1 duration=10 warmup=3 runs=1
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  valkey/valkey:9.2.2 valkey/valkey@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91
```
