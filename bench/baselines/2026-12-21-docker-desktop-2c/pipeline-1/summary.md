# Baseline p1c2-r1-overkilldb + p1c2-r1-valkey + p1c2-r1-dragonfly + p1c2-r2-overkilldb + p1c2-r2-valkey + p1c2-r2-dragonfly + p1c2-r3-overkilldb + p1c2-r3-valkey + p1c2-r3-dragonfly

9 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 369,099 | 184,550 | ±0.4% (0.8%) | 0.399 | 0.887 | 1.567 | ±11.3% (22.6%) | 85 | 1.97 | 79% |
| valkey | 0-1 | 2 | 154,834 | 77,417 | ±3.3% (6.6%) | 0.959 | 1.191 | 1.967 | ±69.5% (138.9%) | 129 | 1.99 | 27% |
| dragonfly | 0-1 | 2 | 245,441 | 122,721 | ±0.6% (1.2%) | 0.599 | 1.167 | 1.983 | ±5.6% (11.3%) | 140 | 1.97 | 55% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 363,862 | 181,931 | ±0.5% (1.0%) | 0.407 | 0.911 | 1.679 | ±22.2% (44.5%) | 85 | 1.96 | 79% |
| valkey | 0-1 | 2 | 150,421 | 75,211 | ±1.7% (3.3%) | 0.991 | 1.207 | 2.143 | ±43.4% (86.7%) | 129 | 1.99 | 26% |
| dragonfly | 0-1 | 2 | 232,937 | 116,469 | ±0.8% (1.5%) | 0.639 | 1.271 | 2.399 | ±16.6% (33.2%) | 140 | 1.97 | 51% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 367,959 | 183,980 | ±0.2% (0.5%) | 0.407 | 0.903 | 1.783 | ±6.8% (13.6%) | 85 | 1.97 | 80% |
| valkey | 0-1 | 2 | 152,190 | 76,095 | ±1.0% (2.0%) | 0.967 | 1.271 | 2.591 | ±25.7% (51.3%) | 129 | 1.99 | 27% |
| dragonfly | 0-1 | 2 | 239,085 | 119,543 | ±1.0% (2.0%) | 0.615 | 1.199 | 2.543 | ±29.0% (57.9%) | 140 | 1.96 | 53% |

## incr

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-1 | 2 | 361,742 | 180,871 | ±0.8% (1.7%) | 0.407 | 0.935 | 1.735 | ±11.2% (22.4%) | 85 | 1.96 | 77% |
| valkey | 0-1 | 2 | 155,750 | 77,875 | ±0.8% (1.7%) | 0.951 | 1.207 | 2.399 | ±8.4% (16.9%) | 129 | 1.99 | 27% |
| dragonfly | 0-1 | 2 | 247,713 | 123,857 | ±2.4% (4.8%) | 0.599 | 1.151 | 1.607 | ±72.3% (144.5%) | 140 | 1.98 | 53% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| overkilldb | 1.6 | 85.0 | 87 | ±0.1% (0.2%) | 349,590 |
| valkey | 12.6 | 131.3 | 124 | ±0.0% (0.0%) | 145,238 |
| dragonfly | 14.0 | 139.8 | 132 | ±0.0% (0.0%) | 220,175 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## warnings

- overkilldb/get: 3 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- dragonfly/set: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- dragonfly/incr: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
# 9 invocations of bench/run.sh, one per run and target (RUNS=1 each): 3 runs x 3 targets.
# The setnx rows of these invocations are not in results.csv; the setnx test was recorded separately, see ../pipeline-1-setnx/.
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
tests: get set mixed incr setnx (incr_keys=1000 setnx_keys=10000000 setnx_px=60000)
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  valkey/valkey:9.2.2 valkey/valkey@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91
  okbench-overkilldb:local sha256:8635ca0b760767aaa8eb5977c99bbc77fdd330d85169e05b3ab7ae94e0a84cf0

# Per invocation (machine state as written by run.sh at its start and end):

run_id=p1c2-r1-overkilldb
  date_utc=2026-12-20T20:03:30Z
  targets: overkilldb
  source: f18deda4bfb8fb4f81491c7434af286eaca7afee
  machine state at start:
  load_average=3.40 3.23 3.56
  container okbench-client cpu=0.00% mem=252KiB / 7.667GiB
  machine state at end:
  load_average=7.71 5.40 4.41
  container okbench-client cpu=0.00% mem=320KiB / 7.667GiB

run_id=p1c2-r1-valkey
  date_utc=2026-12-20T18:25:58Z
  targets: valkey
  source: f18deda4bfb8fb4f81491c7434af286eaca7afee
  machine state at start:
  load_average=7.64 6.35 5.15
  container okbench-client cpu=0.00% mem=252KiB / 7.667GiB
  machine state at end:
  load_average=5.49 6.15 5.31
  container okbench-client cpu=0.00% mem=316KiB / 7.667GiB

run_id=p1c2-r1-dragonfly
  date_utc=2026-12-20T18:29:19Z
  targets: dragonfly
  source: f18deda4bfb8fb4f81491c7434af286eaca7afee
  machine state at start:
  load_average=6.12 6.26 5.37
  container okbench-client cpu=0.00% mem=256KiB / 7.667GiB
  machine state at end:
  load_average=7.95 7.29 5.98
  container okbench-client cpu=0.00% mem=316KiB / 7.667GiB

run_id=p1c2-r2-overkilldb
  date_utc=2026-12-20T18:40:39Z
  targets: overkilldb
  source: f18deda4bfb8fb4f81491c7434af286eaca7afee
  machine state at start:
  load_average=1.74 4.41 5.35
  container okbench-client cpu=0.00% mem=256KiB / 7.667GiB
  machine state at end:
  load_average=8.91 6.65 6.11
  container okbench-client cpu=0.00% mem=316KiB / 7.667GiB

run_id=p1c2-r2-valkey
  date_utc=2026-12-20T18:50:44Z
  targets: valkey
  source: f18deda4bfb8fb4f81491c7434af286eaca7afee
  machine state at start:
  load_average=7.94 6.62 6.14
  container okbench-client cpu=0.00% mem=248KiB / 7.667GiB
  machine state at end:
  load_average=4.64 5.66 5.82
  container okbench-client cpu=0.00% mem=312KiB / 7.667GiB

run_id=p1c2-r2-dragonfly
  date_utc=2026-12-20T18:54:04Z
  targets: dragonfly
  source: f18deda4bfb8fb4f81491c7434af286eaca7afee
  machine state at start:
  load_average=3.98 5.47 5.75
  container okbench-client cpu=0.00% mem=252KiB / 7.667GiB
  machine state at end:
  load_average=6.68 6.63 6.24
  container okbench-client cpu=0.00% mem=312KiB / 7.667GiB

run_id=p1c2-r3-overkilldb
  date_utc=2026-12-20T19:18:48Z
  targets: overkilldb
  source: f18deda4bfb8fb4f81491c7434af286eaca7afee
  machine state at start:
  load_average=1.75 2.69 3.78
  container okbench-client cpu=0.00% mem=252KiB / 7.667GiB
  machine state at end:
  load_average=8.34 5.48 4.75
  container okbench-client cpu=0.00% mem=316KiB / 7.667GiB

run_id=p1c2-r3-valkey
  date_utc=2026-12-20T19:28:51Z
  targets: valkey
  source: f18deda4bfb8fb4f81491c7434af286eaca7afee
  machine state at start:
  load_average=4.95 5.41 4.96
  container okbench-client cpu=0.00% mem=288KiB / 7.667GiB
  machine state at end:
  load_average=5.75 5.54 5.09
  container okbench-client cpu=0.00% mem=316KiB / 7.667GiB

run_id=p1c2-r3-dragonfly
  date_utc=2026-12-20T19:32:10Z
  targets: dragonfly
  source: f18deda4bfb8fb4f81491c7434af286eaca7afee
  machine state at start:
  load_average=7.13 5.86 5.21
  container okbench-client cpu=0.00% mem=252KiB / 7.667GiB
  machine state at end:
  load_average=7.36 6.48 5.59
  container okbench-client cpu=0.00% mem=316KiB / 7.667GiB
```
