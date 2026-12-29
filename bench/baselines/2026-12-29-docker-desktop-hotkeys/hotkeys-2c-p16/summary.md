# Baseline hotkeys-2c-p16

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 2,696,917 | 1,348,459 | ±0.4% (0.8%) | 0.855 | 1.503 | 2.191 | ±13.1% (26.1%) | 96 | 1.81 | 57% |
| shardcoredb-base | 0-1 | 2 | 2,739,072 | 1,369,536 | ±0.6% (1.2%) | 0.839 | 1.479 | 1.951 | ±25.3% (50.6%) | 96 | 1.82 | 57% |
| valkey-io2 | 0-1 | 2 | 1,763,952 | 881,976 | ±0.0% (0.1%) | 1.351 | 1.615 | 2.591 | ±8.4% (16.9%) | 129 | 1.99 | 34% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 2,647,241 | 1,323,621 | ±0.5% (0.9%) | 0.871 | 1.567 | 2.383 | ±14.2% (28.5%) | 96 | 1.81 | 59% |
| shardcoredb-base | 0-1 | 2 | 2,691,244 | 1,345,622 | ±0.5% (1.1%) | 0.855 | 1.527 | 2.335 | ±7.8% (15.5%) | 96 | 1.81 | 60% |
| valkey-io2 | 0-1 | 2 | 1,708,021 | 854,010 | ±0.5% (1.0%) | 1.391 | 1.671 | 2.879 | ±4.1% (8.1%) | 129 | 1.99 | 35% |

## get-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 4,318,044 | 2,159,022 | ±0.7% (1.4%) | 0.455 | 1.631 | 2.255 | ±7.6% (15.1%) | 167 | 1.88 | 89% |
| shardcoredb-base | 0-1 | 2 | 3,420,414 | 1,710,207 | ±1.0% (1.9%) | 0.703 | 1.375 | 2.239 | ±14.9% (29.8%) | 172 | 1.75 | 70% |
| valkey-io2 | 0-1 | 2 | 1,775,726 | 887,863 | ±1.0% (2.0%) | 1.335 | 1.639 | 3.471 | ±30.9% (61.9%) | 245 | 1.99 | 34% |

## get-zipf-e1.5

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 3,906,826 | 1,953,413 | ±1.2% (2.3%) | 0.567 | 1.551 | 2.511 | ±13.1% (26.1%) | 167 | 1.93 | 88% |
| shardcoredb-base | 0-1 | 2 | 3,262,518 | 1,631,259 | ±1.4% (2.9%) | 0.711 | 1.399 | 2.559 | ±16.8% (33.6%) | 172 | 1.81 | 70% |
| valkey-io2 | 0-1 | 2 | 1,771,643 | 885,821 | ±0.6% (1.2%) | 1.351 | 1.607 | 2.095 | ±7.6% (15.1%) | 245 | 1.99 | 35% |

## mixed-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 3,213,226 | 1,606,613 | ±2.2% (4.5%) | 0.743 | 1.367 | 2.527 | ±10.9% (21.9%) | 167 | 1.74 | 72% |
| shardcoredb-base | 0-1 | 2 | 3,346,782 | 1,673,391 | ±1.6% (3.2%) | 0.711 | 1.343 | 1.991 | ±2.6% (5.2%) | 172 | 1.76 | 73% |
| valkey-io2 | 0-1 | 2 | 1,727,581 | 863,791 | ±0.5% (0.9%) | 1.383 | 1.735 | 3.567 | ±14.5% (29.1%) | 245 | 1.99 | 34% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 91.9 | 94 | ±0.6% (1.1%) | 2,103,553 |
| shardcoredb-base | 1.8 | 91.4 | 94 | ±0.4% (0.8%) | 2,222,200 |
| valkey-io2 | 12.4 | 131.3 | 125 | ±0.0% (0.1%) | 898,474 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.88 | 0.93 | 2,886 | 8 |
| get | shardcoredb-base | 0.87 | 0.93 | 2,862 | 8 |
| get | valkey-io2 | 1.24 | 0.75 | 19 | 43 |
| mixed | shardcoredb | 0.88 | 0.92 | 2,805 | 10 |
| mixed | shardcoredb-base | 0.88 | 0.93 | 2,770 | 9 |
| mixed | valkey-io2 | 1.28 | 0.71 | 8 | 28 |
| get-hot | shardcoredb | 0.49 | 1.37 | 1,495 | 11 |
| get-hot | shardcoredb-base | 0.58 | 1.18 | 4,595 | 10 |
| get-hot | valkey-io2 | 1.22 | 0.77 | 4 | 22 |
| get-zipf-e1.5 | shardcoredb | 0.70 | 1.24 | 1,135 | 23 |
| get-zipf-e1.5 | shardcoredb-base | 0.71 | 1.10 | 3,177 | 18 |
| get-zipf-e1.5 | valkey-io2 | 1.23 | 0.77 | 11 | 31 |
| mixed-hot | shardcoredb | 0.61 | 1.14 | 4,314 | 12 |
| mixed-hot | shardcoredb-base | 0.62 | 1.14 | 4,188 | 11 |
| mixed-hot | valkey-io2 | 1.26 | 0.73 | 10 | 15 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb-base/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/get-hot: memtier used 89% of its cores - the row measures the client, not the server.
- shardcoredb/get-hot: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get-hot: memtier used 70% of its cores - the row measures the client, not the server.
- shardcoredb/get-zipf-e1.5: memtier used 88% of its cores - the row measures the client, not the server.
- shardcoredb/get-zipf-e1.5: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get-zipf-e1.5: memtier used 71% of its cores - the row measures the client, not the server.
- shardcoredb/mixed-hot: memtier used 74% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed-hot: memtier used 75% of its cores - the row measures the client, not the server.

## environment

```
run_id=hotkeys-2c-p16
date_utc=2026-12-29T06:19:54Z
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
server_cpus=0-1 client_cpus=2-7 single_cpu(redis-1t)=0
threads: redis-1t_io=1 redis_io=3 valkey_io=2 valkey_io_sweep=off valkey-cluster_nodes=2 dragonfly=2 shardcoredb=2 kevy=2 memtier=6
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=16 duration=30 warmup=10 runs=3 profile=hw
tests: get mixed get-zipf-e1.5 get-hot mixed-hot (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=1000000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base valkey-io2
source: 7c06ab6bee5112bd40c688f291966a3a69f2d5d9
shardcoredb binaries (sha256): shardcoredb=eb169e02fd18325ee2a2de545d041d819b4bff0f033251b744471500c50f5b5f shardcoredb-base=19ec5ed14677d1339c652f85c4b8a99a32ac57fe5f962d54f405507815e20a58
shardcoredb-base: ref=1ef6674 commit=1ef667426877c400cd870f4f66830f163de326dc
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb-base:local sha256:8792a39af0f38a0234d17e1d817d1de96e176793c5efb1a903dc95fbfbcbe62d
  scbench-shardcoredb:local sha256:a4ca9fc5f9a3b65d2bc7a32eee775ca52cfcb3f680f700f282ea75be38b3fa65
  scbench-tools:local sha256:c5fed232622bc1227394f67aaddc1ef4f32a71e6f00588d9ace5d8658b18baf7
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=6.34 9.72 14.45
  container scbench-client cpu=0.00% mem=256KiB / 7.667GiB
machine state at end:
  load_average=6.53 6.86 8.46
  container scbench-client cpu=0.00% mem=660KiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.97 4.63 5.79 1/642 20
    swap_total_kb=1048572 swap_used_kb=335328 swap_pages_in_sample=0 (2 s)
      (335328 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7256564 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    containers: none
  warnings: 0
  waited 90s for the load average before this report
```
