# Baseline p1c2x-r1-overkilldb + p1c2x-r1-valkey + p1c2x-r1-dragonfly + p1c2x-r2-overkilldb + p1c2x-r2-valkey + p1c2x-r2-dragonfly + p1c2x-r3-overkilldb + p1c2x-r3-valkey + p1c2x-r3-dragonfly

9 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## setnx

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 326,105 | 163,053 | ±1.8% (3.7%) | 0.439 | 1.047 | 2.463 | ±13.3% (26.7%) | 789 | 1.96 | 73% |
| valkey | 0-1 | 2 | 150,803 | 75,402 | ±0.5% (0.9%) | 0.983 | 1.423 | 2.655 | ±17.7% (35.4%) | 591 | 1.99 | 26% |
| dragonfly | 0-1 | 2 | 207,053 | 103,527 | ±0.6% (1.3%) | 0.703 | 1.543 | 2.815 | ±8.0% (16.0%) | 960 | 1.97 | 49% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| overkilldb | 1.6 | 85.0 | 87 | ±0.1% (0.1%) | 355,439 |
| valkey | 12.6 | 131.2 | 124 | ±0.1% (0.2%) | 150,969 |
| dragonfly | 14.0 | 139.8 | 132 | ±0.0% (0.1%) | 219,506 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## warnings

- overkilldb/setnx: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- dragonfly/setnx: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
# 9 invocations of bench/run.sh, one per run and target (RUNS=1 each): 3 runs x 3 targets.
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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=1 duration=30 warmup=5 runs=1
tests: setnx (incr_keys=1000 setnx_keys=10000000 setnx_px=60000)
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  valkey/valkey:9.2.2 valkey/valkey@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91
  okbench-overkilldb:local sha256:8635ca0b760767aaa8eb5977c99bbc77fdd330d85169e05b3ab7ae94e0a84cf0

# Per invocation (machine state as written by run.sh at its start and end):

run_id=p1c2x-r1-overkilldb
  date_utc=2026-12-20T20:57:16Z
  targets: overkilldb
  source: 3df1493fc190fc6c41968e40e0a941673c60f6b6
  machine state at start:
  load_average=1.81 3.47 4.21
  container okbench-client cpu=0.00% mem=248KiB / 7.667GiB
  machine state at end:
  load_average=5.39 4.17 4.42
  container okbench-client cpu=0.00% mem=292KiB / 7.667GiB

run_id=p1c2x-r1-valkey
  date_utc=2026-12-20T21:00:54Z
  targets: valkey
  source: 3df1493fc190fc6c41968e40e0a941673c60f6b6
  machine state at start:
  load_average=4.41 4.27 4.41
  container okbench-client cpu=0.00% mem=256KiB / 7.667GiB
  machine state at end:
  load_average=4.99 4.44 4.47
  container okbench-client cpu=0.00% mem=304KiB / 7.667GiB

run_id=p1c2x-r1-dragonfly
  date_utc=2026-12-20T21:02:05Z
  targets: dragonfly
  source: 3df1493fc190fc6c41968e40e0a941673c60f6b6
  machine state at start:
  load_average=4.40 4.34 4.43
  container okbench-client cpu=0.00% mem=248KiB / 7.667GiB
  machine state at end:
  load_average=5.94 4.76 4.57
  container okbench-client cpu=0.00% mem=296KiB / 7.667GiB

run_id=p1c2x-r2-overkilldb
  date_utc=2026-12-20T21:13:18Z
  targets: overkilldb
  source: 3df1493fc190fc6c41968e40e0a941673c60f6b6
  machine state at start:
  load_average=1.93 2.95 3.75
  container okbench-client cpu=0.00% mem=256KiB / 7.667GiB
  machine state at end:
  load_average=5.11 3.60 3.94
  container okbench-client cpu=0.00% mem=300KiB / 7.667GiB

run_id=p1c2x-r2-valkey
  date_utc=2026-12-20T21:16:57Z
  targets: valkey
  source: 3df1493fc190fc6c41968e40e0a941673c60f6b6
  machine state at start:
  load_average=6.45 4.59 4.27
  container okbench-client cpu=0.00% mem=248KiB / 7.667GiB
  machine state at end:
  load_average=5.24 4.56 4.28
  container okbench-client cpu=0.00% mem=292KiB / 7.667GiB

run_id=p1c2x-r2-dragonfly
  date_utc=2026-12-20T21:18:08Z
  targets: dragonfly
  source: 3df1493fc190fc6c41968e40e0a941673c60f6b6
  machine state at start:
  load_average=4.59 4.45 4.25
  container okbench-client cpu=0.00% mem=268KiB / 7.667GiB
  machine state at end:
  load_average=6.49 4.94 4.44
  container okbench-client cpu=0.00% mem=304KiB / 7.667GiB

run_id=p1c2x-r3-overkilldb
  date_utc=2026-12-20T21:34:40Z
  targets: overkilldb
  source: 3df1493fc190fc6c41968e40e0a941673c60f6b6
  machine state at start:
  load_average=2.34 2.92 3.54
  container okbench-client cpu=0.00% mem=256KiB / 7.667GiB
  machine state at end:
  load_average=5.17 3.58 3.75
  container okbench-client cpu=0.00% mem=308KiB / 7.667GiB

run_id=p1c2x-r3-valkey
  date_utc=2026-12-20T21:38:18Z
  targets: valkey
  source: 3df1493fc190fc6c41968e40e0a941673c60f6b6
  machine state at start:
  load_average=4.89 4.21 3.98
  container okbench-client cpu=0.00% mem=256KiB / 7.667GiB
  machine state at end:
  load_average=5.21 4.47 4.09
  container okbench-client cpu=0.00% mem=300KiB / 7.667GiB

run_id=p1c2x-r3-dragonfly
  date_utc=2026-12-20T21:39:29Z
  targets: dragonfly
  source: 3df1493fc190fc6c41968e40e0a941673c60f6b6
  machine state at start:
  load_average=4.62 4.38 4.06
  container okbench-client cpu=0.00% mem=248KiB / 7.667GiB
  machine state at end:
  load_average=5.15 4.57 4.15
  container okbench-client cpu=0.00% mem=292KiB / 7.667GiB
```
