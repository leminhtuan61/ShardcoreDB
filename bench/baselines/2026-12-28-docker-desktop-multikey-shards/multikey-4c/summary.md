# Baseline multikey-4c

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

Not run, because the server does not implement the command:

- shardcoredb-base/mset16-tag: server replied `-ERR unknown command 'MSET', with args beginning with: 'scbench:probe' 'x' 'scbench:probe2' 'y'`
- shardcoredb-base/mset16: server replied `-ERR unknown command 'MSET', with args beginning with: 'scbench:probe' 'x' 'scbench:probe2' 'y'`
- shardcoredb-base/mset4: server replied `-ERR unknown command 'MSET', with args beginning with: 'scbench:probe' 'x' 'scbench:probe2' 'y'`

## del1

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 354,020 | 88,505 | ±3.0% (6.0%) | 0.319 | 1.679 | 3.231 | ±12.0% (24.1%) | 130 | 3.18 | 89% |
| shardcoredb-base | 0-3 | 4 | 342,509 | 85,627 | ±1.1% (2.1%) | 0.343 | 1.703 | 3.247 | ±2.2% (4.4%) | 130 | 2.87 | 82% |
| valkey-io3 | 0-3 | 3 | 252,331 | 63,083 | ±0.8% (1.7%) | 0.575 | 1.151 | 3.551 | ±3.2% (6.4%) | 254 | 2.90 | 68% |

## del16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 213,119 | 53,280 | ±7.0% (13.9%) | 0.671 | 1.455 | 2.095 | ±66.4% (132.8%) | 130 | 1.85 | 53% |
| shardcoredb-base | 0-3 | 4 | 212,294 | 53,074 | ±1.4% (2.8%) | 0.671 | 1.439 | 1.967 | ±18.5% (36.9%) | 130 | 1.81 | 54% |
| valkey-io3 | 0-3 | 3 | 121,338 | 30,334 | ±3.4% (6.8%) | 1.151 | 3.535 | 7.647 | ±47.6% (95.2%) | 258 | 2.40 | 28% |

## del16-tag

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 118,945 | 29,736 | ±4.1% (8.2%) | 1.231 | 2.495 | 5.983 | ±73.4% (146.8%) | 206 | 1.11 | 28% |
| shardcoredb-base | 0-3 | 4 | 212,606 | 53,151 | ±5.4% (10.8%) | 0.663 | 1.271 | 1.479 | ±49.2% (98.5%) | 132 | 1.77 | 52% |
| valkey-io3 | 0-3 | 3 | 133,918 | 33,480 | ±3.8% (7.6%) | 1.055 | 1.943 | 7.359 | ±22.8% (45.6%) | 402 | 2.12 | 28% |

## del4

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 282,652 | 70,663 | ±3.4% (6.8%) | 0.503 | 1.215 | 3.807 | ±41.1% (82.2%) | 131 | 2.06 | 60% |
| shardcoredb-base | 0-3 | 4 | 280,268 | 70,067 | ±1.8% (3.6%) | 0.511 | 1.327 | 2.239 | ±6.9% (13.8%) | 130 | 2.17 | 62% |
| valkey-io3 | 0-3 | 3 | 243,844 | 60,961 | ±2.6% (5.3%) | 0.583 | 1.543 | 5.151 | ±28.5% (57.1%) | 248 | 2.68 | 60% |

## exists16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 212,912 | 53,228 | ±4.2% (8.4%) | 0.671 | 1.383 | 2.623 | ±5.6% (11.2%) | 130 | 3.21 | 80% |
| shardcoredb-base | 0-3 | 4 | 207,609 | 51,902 | ±1.6% (3.3%) | 0.687 | 1.471 | 2.639 | ±10.1% (20.2%) | 130 | 3.28 | 80% |
| valkey-io3 | 0-3 | 3 | 236,248 | 59,062 | ±0.8% (1.6%) | 0.607 | 1.983 | 9.343 | ±14.6% (29.1%) | 178 | 2.97 | 88% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 176,646 | 44,161 | ±4.0% (8.1%) | 0.791 | 1.647 | 3.967 | ±28.2% (56.5%) | 130 | 3.13 | 77% |
| shardcoredb-base | 0-3 | 4 | 143,581 | 35,895 | ±2.6% (5.2%) | 1.007 | 1.935 | 3.407 | ±5.7% (11.5%) | 132 | 3.13 | 66% |
| valkey-io3 | 0-3 | 3 | 217,988 | 54,497 | ±0.7% (1.5%) | 0.639 | 3.087 | 12.927 | ±1.2% (2.5%) | 178 | 2.96 | 91% |

## mget16-tag

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 142,817 | 35,704 | ±3.3% (6.5%) | 1.015 | 2.095 | 3.711 | ±9.0% (18.0%) | 276 | 2.13 | 60% |
| shardcoredb-base | 0-3 | 4 | 145,292 | 36,323 | ±2.6% (5.2%) | 0.999 | 1.943 | 3.167 | ±7.8% (15.6%) | 190 | 3.23 | 68% |
| valkey-io3 | 0-3 | 3 | 215,174 | 53,794 | ±0.8% (1.7%) | 0.655 | 2.895 | 12.863 | ±1.5% (3.0%) | 345 | 2.96 | 91% |

## mget4

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 261,921 | 65,480 | ±4.5% (8.9%) | 0.535 | 1.335 | 3.119 | ±26.0% (52.1%) | 130 | 3.19 | 86% |
| shardcoredb-base | 0-3 | 4 | 259,298 | 64,825 | ±2.5% (4.9%) | 0.535 | 1.343 | 2.831 | ±36.6% (73.2%) | 130 | 3.24 | 85% |
| valkey-io3 | 0-3 | 3 | 261,480 | 65,370 | ±2.2% (4.4%) | 0.551 | 1.167 | 4.127 | ±7.8% (15.7%) | 178 | 2.96 | 82% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 174,330 | 43,582 | ±5.5% (10.9%) | 0.815 | 1.791 | 4.191 | ±7.7% (15.4%) | 180 | 3.03 | 76% |
| valkey-io3 | 0-3 | 3 | 143,601 | 35,900 | ±7.5% (15.1%) | 1.023 | 1.671 | 4.575 | ±38.7% (77.4%) | 219 | 2.93 | 61% |

## mset16-tag

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 128,181 | 32,045 | ±1.9% (3.9%) | 1.135 | 2.287 | 4.015 | ±7.2% (14.4%) | 337 | 2.11 | 55% |
| valkey-io3 | 0-3 | 3 | 137,533 | 34,383 | ±1.7% (3.4%) | 1.047 | 1.815 | 5.279 | ±6.8% (13.7%) | 392 | 2.93 | 59% |

## mset4

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 262,343 | 65,586 | ±6.2% (12.4%) | 0.527 | 1.399 | 4.079 | ±51.9% (103.7%) | 180 | 3.06 | 86% |
| valkey-io3 | 0-3 | 3 | 252,102 | 63,026 | ±1.3% (2.5%) | 0.567 | 1.167 | 3.679 | ±40.2% (80.3%) | 219 | 2.97 | 79% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.6 | 93.4 | 96 | ±0.3% (0.5%) | 337,483 |
| shardcoredb-base | 1.8 | 93.6 | 96 | ±0.2% (0.3%) | 332,814 |
| valkey-io3 | 12.6 | 130.9 | 124 | ±0.1% (0.2%) | 240,862 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| del1 | shardcoredb | 0.57 | 2.61 | 15,978 | 81 |
| del1 | shardcoredb-base | 0.53 | 2.32 | 13,915 | 75 |
| del1 | valkey-io3 | 1.26 | 1.64 | 26 | 33 |
| del16 | shardcoredb | 0.95 | 0.86 | 7,843 | 58 |
| del16 | shardcoredb-base | 0.91 | 0.90 | 7,872 | 82 |
| del16 | valkey-io3 | 1.96 | 0.45 | 44 | 8 |
| del16-tag | shardcoredb | 0.59 | 0.51 | 8,256 | 24 |
| del16-tag | shardcoredb-base | 0.87 | 0.82 | 8,396 | 60 |
| del16-tag | valkey-io3 | 1.75 | 0.44 | 42 | 10 |
| del4 | shardcoredb | 0.69 | 1.42 | 12,831 | 69 |
| del4 | shardcoredb-base | 0.63 | 1.54 | 12,923 | 50 |
| del4 | valkey-io3 | 1.44 | 1.24 | 51 | 73 |
| exists16 | shardcoredb | 1.61 | 1.60 | 15,500 | 45 |
| exists16 | shardcoredb-base | 1.68 | 1.60 | 14,218 | 47 |
| exists16 | valkey-io3 | 1.44 | 1.54 | 45 | 33 |
| mget16 | shardcoredb | 1.86 | 1.38 | 13,838 | 47 |
| mget16 | shardcoredb-base | 1.83 | 1.30 | 27,642 | 42 |
| mget16 | valkey-io3 | 1.57 | 1.40 | 50 | 31 |
| mget16-tag | shardcoredb | 1.11 | 1.06 | 18,014 | 22 |
| mget16-tag | shardcoredb-base | 1.91 | 1.27 | 25,260 | 50 |
| mget16-tag | valkey-io3 | 1.57 | 1.39 | 70 | 35 |
| mget4 | shardcoredb | 1.15 | 2.04 | 18,392 | 44 |
| mget4 | shardcoredb-base | 1.23 | 1.98 | 17,453 | 53 |
| mget4 | valkey-io3 | 1.25 | 1.71 | 22 | 29 |
| mset16 | shardcoredb | 1.61 | 1.39 | 14,319 | 51 |
| mset16 | valkey-io3 | 2.05 | 0.92 | 10 | 9 |
| mset16-tag | shardcoredb | 1.05 | 1.06 | 15,733 | 25 |
| mset16-tag | valkey-io3 | 2.04 | 0.90 | 10 | 8 |
| mset4 | shardcoredb | 0.98 | 2.08 | 19,467 | 46 |
| mset4 | valkey-io3 | 1.34 | 1.63 | 13 | 17 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/del1: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb/del1: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/del1: memtier used 83% of its cores - the row measures the client, not the server.
- shardcoredb-base/del1: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/exists16: memtier used 81% of its cores - the row measures the client, not the server.
- shardcoredb/exists16: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/exists16: memtier used 80% of its cores - the row measures the client, not the server.
- valkey-io3/exists16: memtier used 89% of its cores - the row measures the client, not the server.
- shardcoredb/mget16: memtier used 77% of its cores - the row measures the client, not the server.
- shardcoredb/mget16: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/mget16: memtier used 92% of its cores - the row measures the client, not the server.
- valkey-io3/mget16: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/mget16-tag: memtier used 91% of its cores - the row measures the client, not the server.
- valkey-io3/mget16-tag: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mget4: memtier used 87% of its cores - the row measures the client, not the server.
- shardcoredb-base/mget4: memtier used 86% of its cores - the row measures the client, not the server.
- valkey-io3/mget4: memtier used 82% of its cores - the row measures the client, not the server.
- valkey-io3/mget4: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mset16: memtier used 78% of its cores - the row measures the client, not the server.
- shardcoredb/mset16: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mset4: memtier used 88% of its cores - the row measures the client, not the server.
- valkey-io3/mset4: memtier used 79% of its cores - the row measures the client, not the server.

## environment

```
run_id=multikey-4c
date_utc=2026-12-28T21:57:56Z
host_os=Darwin 23.5.0 arm64
docker_server=24.0.6
docker_os=Docker Desktop
docker_kernel=6.4.16-linuxkit
docker_ncpu=8
docker_mem_bytes=8232906752
host_cpu=Apple M1 Pro
mode=single-host server_addr=127.0.0.1
thp=always [madvise] never
memtier=memtier_benchmark v=2.6.2 sha=00000000:0 bits=64 libevent=2.1.12-stable openssl=OpenSSL 3.0.2 15 Mar 2022 prometheus=yes
server_cpus=0-3 client_cpus=4-7 single_cpu(redis-1t)=0
threads: redis-1t_io=1 redis_io=5 valkey_io=4 valkey_io_sweep=off valkey-cluster_nodes=4 dragonfly=4 shardcoredb=4 kevy=4 memtier=6
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=1 duration=20 warmup=10 runs=3 profile=hw
tests: del1 del4 del16 exists16 mget4 mget16 mset4 mset16 del16-tag mget16-tag mset16-tag (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=2400000 tag_keys=1000000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base valkey-io3
source: 427dc61ec11023f6f845e9c2c9aa5dc708154715
shardcoredb binaries (sha256): shardcoredb=12651ce1ea9485e313e5bb5fd9cab431c34a5e00848f93f291bc9019d2aecbe8 shardcoredb-base=a2641b4982883832bab9d453508e9e537ee2650eafd48ee87fce05a2e4f3a81a
shardcoredb-base: ref=c56622c commit=c56622c4d740ce0bb449d3e1b9dae3a515e48e1d
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb-base:local sha256:f35f07885c9cdb48db721f950ee8a43c56badd2a41a89927f96aeb6ed9be9f7d
  scbench-shardcoredb:local sha256:30ba42bd54e4e1d72d09d0c33a58282a9ee3ffea63993d21d945ae17c545ea5c
  scbench-tools:local sha256:c5fed232622bc1227394f67aaddc1ef4f32a71e6f00588d9ace5d8658b18baf7
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=8.41 8.86 8.81
  container scbench-client cpu=0.00% mem=252KiB / 7.667GiB
machine state at end:
  load_average=7.37 8.64 9.54
  container scbench-client cpu=0.00% mem=928KiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.05 1.04 2.66 1/637 20
    swap_total_kb=1048572 swap_used_kb=296160 swap_pages_in_sample=0 (2 s)
      (296160 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7225360 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-3 (4 logical CPUs on 4 physical cores)
    client_cpus=4-7 (4 logical CPUs on 4 physical cores)
    numa: no node information (a single node, or not exposed)
    container scdb-dev-perf-io (shardcoredb-dev, exited): not part of this harness, not touched
  warnings: 0
```
