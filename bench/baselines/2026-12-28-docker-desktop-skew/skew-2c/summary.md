# Baseline skew-2c

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 322,223 | 161,111 | ±2.5% (5.0%) | 0.439 | 1.335 | 3.039 | ±25.2% (50.3%) | 85 | 1.92 | 71% |
| valkey-io2 | 0-1 | 2 | 140,633 | 70,317 | ±4.6% (9.2%) | 0.991 | 1.927 | 7.871 | ±71.3% (142.7%) | 129 | 1.98 | 27% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 309,178 | 154,589 | ±3.5% (6.9%) | 0.447 | 1.263 | 5.695 | ±37.9% (75.8%) | 85 | 1.90 | 68% |
| valkey-io2 | 0-1 | 2 | 150,635 | 75,318 | ±7.2% (14.4%) | 0.983 | 1.535 | 3.903 | ±89.8% (179.5%) | 129 | 1.98 | 27% |

## get-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 282,864 | 141,432 | ±22.3% (44.6%) | 0.471 | 1.431 | 5.151 | ±84.5% (168.9%) | 159 | 1.64 | 52% |
| valkey-io2 | 0-1 | 2 | 151,959 | 75,980 | ±1.4% (2.8%) | 0.967 | 1.575 | 4.511 | ±14.2% (28.5%) | 244 | 1.98 | 27% |

## get-zipf-e0.99

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 321,206 | 160,603 | ±2.6% (5.1%) | 0.431 | 1.295 | 3.023 | ±38.4% (76.7%) | 159 | 1.90 | 71% |
| valkey-io2 | 0-1 | 2 | 142,054 | 71,027 | ±2.5% (4.9%) | 0.991 | 1.935 | 7.743 | ±25.3% (50.6%) | 244 | 1.98 | 28% |

## get-zipf-e1.2

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 321,756 | 160,878 | ±4.9% (9.9%) | 0.423 | 1.319 | 4.895 | ±36.3% (72.7%) | 159 | 1.88 | 71% |
| valkey-io2 | 0-1 | 2 | 150,135 | 75,068 | ±2.6% (5.2%) | 0.983 | 1.567 | 3.599 | ±12.3% (24.6%) | 244 | 1.99 | 27% |

## get-zipf-e1.5

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 342,829 | 171,415 | ±7.2% (14.4%) | 0.415 | 1.295 | 2.895 | ±46.0% (92.1%) | 159 | 1.91 | 73% |
| valkey-io2 | 0-1 | 2 | 149,424 | 74,712 | ±0.6% (1.1%) | 0.975 | 1.695 | 4.159 | ±13.2% (26.5%) | 244 | 1.98 | 27% |

## mixed-zipf-e0.99

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 327,441 | 163,720 | ±8.0% (16.0%) | 0.439 | 1.287 | 2.911 | ±60.7% (121.5%) | 159 | 1.93 | 71% |
| valkey-io2 | 0-1 | 2 | 148,261 | 74,130 | ±0.6% (1.2%) | 0.983 | 1.639 | 4.863 | ±18.0% (36.1%) | 244 | 1.98 | 27% |

## mixed-zipf-e1.2

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 333,752 | 166,876 | ±1.1% (2.1%) | 0.423 | 1.359 | 3.103 | ±9.0% (18.0%) | 159 | 1.92 | 72% |
| valkey-io2 | 0-1 | 2 | 148,156 | 74,078 | ±3.0% (6.0%) | 0.991 | 1.639 | 4.383 | ±45.0% (90.1%) | 244 | 1.98 | 27% |

## mixed-zipf-e1.5

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 333,060 | 166,530 | ±6.6% (13.1%) | 0.423 | 1.447 | 3.487 | ±43.4% (86.8%) | 159 | 1.89 | 72% |
| valkey-io2 | 0-1 | 2 | 147,575 | 73,788 | ±4.0% (8.1%) | 0.991 | 1.679 | 4.095 | ±57.9% (115.9%) | 244 | 1.98 | 27% |

## set-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 292,693 | 146,346 | ±7.2% (14.5%) | 0.439 | 1.287 | 3.903 | ±39.8% (79.7%) | 159 | 1.71 | 61% |
| valkey-io2 | 0-1 | 2 | 147,313 | 73,657 | ±1.2% (2.4%) | 0.999 | 1.735 | 4.159 | ±14.9% (29.8%) | 244 | 1.98 | 27% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 85.4 | 88 | ±0.1% (0.2%) | 321,608 |
| valkey-io2 | 12.6 | 131.4 | 125 | ±0.3% (0.6%) | 139,872 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.25 | 1.68 | 252 | 22 |
| get | valkey-io2 | 0.95 | 1.03 | 5 | 8 |
| mixed | shardcoredb | 0.26 | 1.64 | 379 | 11 |
| mixed | valkey-io2 | 0.96 | 1.01 | 10 | 14 |
| get-hot | shardcoredb | 0.18 | 1.48 | 3,897 | 13 |
| get-hot | valkey-io2 | 0.93 | 1.05 | 5 | 8 |
| get-zipf-e0.99 | shardcoredb | 0.28 | 1.62 | 246 | 10 |
| get-zipf-e0.99 | valkey-io2 | 0.95 | 1.03 | 7 | 9 |
| get-zipf-e1.2 | shardcoredb | 0.18 | 1.69 | 396 | 12 |
| get-zipf-e1.2 | valkey-io2 | 0.95 | 1.04 | 4 | 8 |
| get-zipf-e1.5 | shardcoredb | 0.22 | 1.69 | 578 | 10 |
| get-zipf-e1.5 | valkey-io2 | 0.94 | 1.04 | 5 | 8 |
| mixed-zipf-e0.99 | shardcoredb | 0.28 | 1.64 | 282 | 12 |
| mixed-zipf-e0.99 | valkey-io2 | 0.95 | 1.03 | 10 | 14 |
| mixed-zipf-e1.2 | shardcoredb | 0.35 | 1.57 | 449 | 19 |
| mixed-zipf-e1.2 | valkey-io2 | 0.94 | 1.04 | 11 | 14 |
| mixed-zipf-e1.5 | shardcoredb | 0.27 | 1.62 | 849 | 23 |
| mixed-zipf-e1.5 | valkey-io2 | 0.95 | 1.04 | 11 | 13 |
| set-hot | shardcoredb | 0.17 | 1.59 | 3,064 | 13 |
| set-hot | valkey-io2 | 0.96 | 1.02 | 17 | 20 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 72% of its cores - the row measures the client, not the server.
- valkey-io2/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/get-hot: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/get-zipf-e0.99: memtier used 73% of its cores - the row measures the client, not the server.
- shardcoredb/get-zipf-e0.99: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/get-zipf-e1.2: memtier used 74% of its cores - the row measures the client, not the server.
- shardcoredb/get-zipf-e1.2: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/get-zipf-e1.5: memtier used 75% of its cores - the row measures the client, not the server.
- valkey-io2/get-zipf-e1.5: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed-zipf-e0.99: memtier used 72% of its cores - the row measures the client, not the server.
- shardcoredb/mixed-zipf-e0.99: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed-zipf-e1.2: memtier used 73% of its cores - the row measures the client, not the server.
- shardcoredb/mixed-zipf-e1.2: 3 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed-zipf-e1.5: memtier used 75% of its cores - the row measures the client, not the server.
- shardcoredb/mixed-zipf-e1.5: 3 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/set-hot: 3 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=skew-2c
date_utc=2026-12-28T01:46:23Z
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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=1 duration=30 warmup=10 runs=3 profile=hw
tests: get mixed get-zipf-e0.99 mixed-zipf-e0.99 get-zipf-e1.2 mixed-zipf-e1.2 get-zipf-e1.5 mixed-zipf-e1.5 get-hot set-hot (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb valkey-io2
source: 5a532c35da2c3aa5fe80046feb4479cdebae0af5
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb:local sha256:3745d91902e9ad85ec355b8269960b7ccdf51b3c67a03c02dd367f36489ce89e
  scbench-tools:local sha256:c5fed232622bc1227394f67aaddc1ef4f32a71e6f00588d9ace5d8658b18baf7
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=7.56 7.02 5.71
  container scbench-client cpu=0.00% mem=252KiB / 7.667GiB
machine state at end:
  load_average=6.01 7.58 8.23
  container scbench-client cpu=0.00% mem=632KiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.95 2.18 1.26 1/631 20
    swap_total_kb=1048572 swap_used_kb=295392 swap_pages_in_sample=0 (2 s)
      (295392 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7069680 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    containers: none
  warnings: 0
  waited 60s for the load average before this report
```
