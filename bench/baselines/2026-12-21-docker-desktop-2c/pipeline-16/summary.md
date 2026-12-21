# Baseline p16c2-r1-overkilldb + p16c2-r1-valkey + p16c2-r1-dragonfly + p16c2-r2-overkilldb + p16c2-r2-valkey + p16c2-r2-dragonfly

6 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 2,364,989 | 1,182,494 | ±2.9% (5.8%) | 0.999 | 1.819 | 3.207 | ±8.2% (16.5%) | 93 | 1.94 | 71% |
| valkey | 0-1 | 2 | 1,795,818 | 897,909 | ±0.4% (0.7%) | 1.327 | 1.619 | 3.343 | ±12.0% (23.9%) | 130 | 1.98 | 34% |
| dragonfly | 0-1 | 2 | 1,448,329 | 724,164 | ±0.3% (0.6%) | 1.563 | 3.063 | 4.655 | ±4.5% (8.9%) | 142 | 1.97 | 32% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 2,205,749 | 1,102,875 | ±1.5% (2.9%) | 1.071 | 1.995 | 3.415 | ±9.1% (18.3%) | 94 | 1.92 | 73% |
| valkey | 0-1 | 2 | 1,470,876 | 735,438 | ±0.7% (1.3%) | 1.611 | 2.023 | 5.007 | ±25.9% (51.8%) | 130 | 1.98 | 32% |
| dragonfly | 0-1 | 2 | 1,145,853 | 572,927 | ±1.9% (3.9%) | 1.987 | 3.751 | 6.143 | ±11.5% (22.9%) | 142 | 1.96 | 28% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 2,321,392 | 1,160,696 | ±1.3% (2.6%) | 1.019 | 1.911 | 3.223 | ±1.2% (2.5%) | 94 | 1.94 | 73% |
| valkey | 0-1 | 2 | 1,693,830 | 846,915 | ±1.0% (2.0%) | 1.399 | 2.011 | 5.007 | ±50.2% (100.3%) | 130 | 1.98 | 34% |
| dragonfly | 0-1 | 2 | 1,358,895 | 679,447 | ±1.2% (2.4%) | 1.671 | 3.215 | 4.927 | ±13.6% (27.3%) | 142 | 1.96 | 31% |

## incr

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 2,373,025 | 1,186,513 | ±1.7% (3.3%) | 0.999 | 1.791 | 3.135 | ±0.5% (1.0%) | 94 | 1.92 | 71% |
| valkey | 0-1 | 2 | 1,777,146 | 888,573 | ±0.4% (0.8%) | 1.339 | 1.947 | 4.015 | ±20.3% (40.6%) | 130 | 1.98 | 33% |
| dragonfly | 0-1 | 2 | 1,505,686 | 752,843 | ±0.1% (0.2%) | 1.503 | 2.911 | 4.599 | ±20.4% (40.7%) | 142 | 1.96 | 32% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| overkilldb | 1.6 | 89.0 | 92 | ±1.1% (2.3%) | 1,887,564 |
| valkey | 12.6 | 131.6 | 125 | ±0.0% (0.1%) | 830,580 |
| dragonfly | 13.9 | 141.1 | 133 | ±0.0% (0.0%) | 956,544 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## warnings

- dragonfly/set: 1 of 2 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- overkilldb/incr: 1 of 2 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- dragonfly/incr: 1 of 2 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
# 6 invocations of bench/run.sh, one per run and target (RUNS=1 each): 2 runs x 3 targets.
# The setnx rows of these invocations are not in results.csv; the setnx test was recorded separately, see ../pipeline-16-setnx/.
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
tests: get set mixed incr setnx (incr_keys=1000 setnx_keys=10000000 setnx_px=60000)
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  valkey/valkey:9.2.2 valkey/valkey@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91
  okbench-overkilldb:local sha256:8635ca0b760767aaa8eb5977c99bbc77fdd330d85169e05b3ab7ae94e0a84cf0

# Per invocation (machine state as written by run.sh at its start and end):

run_id=p16c2-r1-overkilldb
  date_utc=2026-12-20T20:20:50Z
  targets: overkilldb
  source: f18deda4bfb8fb4f81491c7434af286eaca7afee
  machine state at start:
  load_average=1.77 2.65 3.24
  container okbench-client cpu=0.00% mem=264KiB / 7.667GiB
  machine state at end:
  load_average=6.11 4.06 3.73
  container okbench-client cpu=0.00% mem=316KiB / 7.667GiB

run_id=p16c2-r1-valkey
  date_utc=2026-12-20T20:26:53Z
  targets: valkey
  source: f18deda4bfb8fb4f81491c7434af286eaca7afee
  machine state at start:
  load_average=5.40 5.01 4.28
  container okbench-client cpu=0.00% mem=248KiB / 7.667GiB
  machine state at end:
  load_average=5.96 5.29 4.46
  container okbench-client cpu=0.00% mem=308KiB / 7.667GiB

run_id=p16c2-r1-dragonfly
  date_utc=2026-12-20T20:28:54Z
  targets: dragonfly
  source: f18deda4bfb8fb4f81491c7434af286eaca7afee
  machine state at start:
  load_average=4.91 5.10 4.42
  container okbench-client cpu=0.00% mem=264KiB / 7.667GiB
  machine state at end:
  load_average=5.50 5.19 4.52
  container okbench-client cpu=0.00% mem=312KiB / 7.667GiB

run_id=p16c2-r2-overkilldb
  date_utc=2026-12-20T20:38:57Z
  targets: overkilldb
  source: f18deda4bfb8fb4f81491c7434af286eaca7afee
  machine state at start:
  load_average=1.70 3.40 4.05
  container okbench-client cpu=0.00% mem=252KiB / 7.667GiB
  machine state at end:
  load_average=6.51 4.70 4.49
  container okbench-client cpu=0.00% mem=312KiB / 7.667GiB

run_id=p16c2-r2-valkey
  date_utc=2026-12-20T20:45:01Z
  targets: valkey
  source: f18deda4bfb8fb4f81491c7434af286eaca7afee
  machine state at start:
  load_average=6.48 5.31 4.76
  container okbench-client cpu=0.00% mem=256KiB / 7.667GiB
  machine state at end:
  load_average=5.52 5.26 4.80
  container okbench-client cpu=0.00% mem=316KiB / 7.667GiB

run_id=p16c2-r2-dragonfly
  date_utc=2026-12-20T20:47:02Z
  targets: dragonfly
  source: f18deda4bfb8fb4f81491c7434af286eaca7afee
  machine state at start:
  load_average=4.80 5.11 4.75
  container okbench-client cpu=0.00% mem=260KiB / 7.667GiB
  machine state at end:
  load_average=5.39 5.22 4.83
  container okbench-client cpu=0.00% mem=316KiB / 7.667GiB
```
