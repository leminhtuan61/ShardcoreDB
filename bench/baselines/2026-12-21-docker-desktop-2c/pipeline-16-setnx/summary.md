# Baseline p16c2x-r1-overkilldb + p16c2x-r1-valkey + p16c2x-r1-dragonfly + p16c2x-r2-overkilldb + p16c2x-r2-valkey + p16c2x-r2-dragonfly

6 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## setnx

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 1,640,942 | 820,471 | ±0.1% (0.3%) | 1.447 | 2.775 | 4.735 | ±6.8% (13.5%) | 826 | 1.88 | 55% |
| valkey | 0-1 | 2 | 932,201 | 466,101 | ±0.2% (0.3%) | 2.255 | 9.247 | 23.615 | ±0.8% (1.6%) | 1166 | 1.98 | 21% |
| dragonfly | 0-1 | 2 | 917,696 | 458,848 | ±0.2% (0.4%) | 2.423 | 6.255 | 9.471 | ±2.7% (5.4%) | 1203 | 1.96 | 23% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| overkilldb | 1.6 | 90.1 | 93 | ±0.1% (0.2%) | 1,936,844 |
| valkey | 12.6 | 131.8 | 125 | ±0.1% (0.3%) | 833,280 |
| dragonfly | 14.2 | 141.1 | 133 | ±0.1% (0.2%) | 873,376 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## environment

```
# 6 invocations of bench/run.sh, one per run and target (RUNS=1 each): 2 runs x 3 targets.
# Lines for harness targets that are not part of this baseline are left out. The image id of
# okbench-overkilldb:local is the one recorded by the overkilldb invocations.
# Common to every invocation:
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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=16 duration=15 warmup=5 runs=1
tests: setnx (incr_keys=1000 setnx_keys=10000000 setnx_px=60000)
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  valkey/valkey:9.2.2 valkey/valkey@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91
  okbench-overkilldb:local sha256:8635ca0b760767aaa8eb5977c99bbc77fdd330d85169e05b3ab7ae94e0a84cf0

# Per invocation (machine state as written by run.sh at its start and end):

run_id=p16c2x-r1-overkilldb
  date_utc=2026-12-20T21:47:09Z
  targets: overkilldb
  source: 3df1493fc190fc6c41968e40e0a941673c60f6b6
  machine state at start:
  load_average=2.09 3.15 3.65
  container okbench-client cpu=0.00% mem=248KiB / 7.667GiB
  machine state at end:
  load_average=3.39 3.34 3.69
  container okbench-client cpu=0.00% mem=296KiB / 7.667GiB

run_id=p16c2x-r1-valkey
  date_utc=2026-12-20T21:49:47Z
  targets: valkey
  source: 3df1493fc190fc6c41968e40e0a941673c60f6b6
  machine state at start:
  load_average=3.81 3.61 3.75
  container okbench-client cpu=0.00% mem=256KiB / 7.667GiB
  machine state at end:
  load_average=4.22 3.73 3.79
  container okbench-client cpu=0.00% mem=300KiB / 7.667GiB

run_id=p16c2x-r1-dragonfly
  date_utc=2026-12-20T21:50:40Z
  targets: dragonfly
  source: 3df1493fc190fc6c41968e40e0a941673c60f6b6
  machine state at start:
  load_average=3.64 3.64 3.75
  container okbench-client cpu=0.00% mem=256KiB / 7.667GiB
  machine state at end:
  load_average=4.68 3.88 3.84
  container okbench-client cpu=0.00% mem=296KiB / 7.667GiB

run_id=p16c2x-r2-overkilldb
  date_utc=2026-12-20T22:01:22Z
  targets: overkilldb
  source: 3df1493fc190fc6c41968e40e0a941673c60f6b6
  machine state at start:
  load_average=2.72 3.16 3.57
  container okbench-client cpu=0.00% mem=256KiB / 7.667GiB
  machine state at end:
  load_average=4.16 3.45 3.66
  container okbench-client cpu=0.00% mem=300KiB / 7.667GiB

run_id=p16c2x-r2-valkey
  date_utc=2026-12-20T22:03:59Z
  targets: valkey
  source: 3df1493fc190fc6c41968e40e0a941673c60f6b6
  machine state at start:
  load_average=4.52 3.82 3.77
  container okbench-client cpu=0.00% mem=256KiB / 7.667GiB
  machine state at end:
  load_average=4.78 3.96 3.82
  container okbench-client cpu=0.00% mem=300KiB / 7.667GiB

run_id=p16c2x-r2-dragonfly
  date_utc=2026-12-20T22:04:52Z
  targets: dragonfly
  source: 3df1493fc190fc6c41968e40e0a941673c60f6b6
  machine state at start:
  load_average=5.06 4.07 3.86
  container okbench-client cpu=0.00% mem=256KiB / 7.667GiB
  machine state at end:
  load_average=6.17 4.48 4.02
  container okbench-client cpu=0.00% mem=292KiB / 7.667GiB
```
