# Baseline smoke

1 run(s); key 16B, value 32B, 200,000 keys with TTL; 100 connections (4 threads x 25), pipeline 1; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, proactor threads for Dragonfly).

Values are the mean over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-3 | 4 | 142,021 | 35,505 | n/a | 0.447 | 5.087 | 35.839 | n/a | 37 | 2.24 | 56% |
| redis | 0-3 | 4 | 264,453 | 66,113 | n/a | 0.359 | 0.871 | 1.927 | n/a | 49 | 2.54 | 72% |
| valkey | 0-3 | 4 | 189,070 | 47,268 | n/a | 0.319 | 3.039 | 14.655 | n/a | 34 | 3.72 | 68% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-3 | 4 | 239,267 | 59,817 | n/a | 0.343 | 1.559 | 5.055 | n/a | 37 | 2.96 | 73% |
| redis | 0-3 | 4 | 241,484 | 60,371 | n/a | 0.383 | 1.111 | 2.687 | n/a | 50 | 2.57 | 69% |
| valkey | 0-3 | 4 | 221,404 | 55,351 | n/a | 0.319 | 2.031 | 6.623 | n/a | 34 | 3.80 | 77% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dragonfly | 0-3 | 4 | 270,356 | 67,589 | n/a | 0.335 | 1.079 | 2.159 | n/a | 37 | 3.10 | 78% |
| redis | 0-3 | 4 | 256,693 | 64,173 | n/a | 0.367 | 0.887 | 2.735 | n/a | 50 | 2.58 | 73% |
| valkey | 0-3 | 4 | 240,721 | 60,180 | n/a | 0.271 | 1.903 | 4.447 | n/a | 34 | 3.81 | 81% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| dragonfly | 14.9 | 36.0 | 111 | n/a | 266,350 |
| redis | 23.9 | 49.8 | 136 | n/a | 198,724 |
| valkey | 13.1 | 34.3 | 111 | n/a | 182,270 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## environment

```
run_id=smoke
date_utc=2026-12-20T13:24:39Z
host_os=Darwin 23.5.0 arm64
docker_server=24.0.6
docker_os=Docker Desktop
docker_kernel=6.4.16-linuxkit
docker_ncpu=8
docker_mem_bytes=8232906752
cpu_model=CPU part : 0x000
thp=always [madvise] never
memtier=memtier_benchmark v=2.6.2 sha=00000000:0 bits=64 libevent=2.1.12-stable openssl=OpenSSL 3.0.2 15 Mar 2022 prometheus=yes
server_cpus=0-3 client_cpus=4-7
threads: redis_io=4 valkey_io=4 dragonfly=4 memtier=4
workload: keys=200000 key_bytes=16 value_bytes=32 ttl_range=3600-7200 conns=100 pipeline=1 duration=5 warmup=2 runs=1
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  valkey/valkey:9.2.2 valkey/valkey@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91
```
