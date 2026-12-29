# Baseline skew-4c-p16

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 2,495,298 | 623,825 | ±2.9% (5.8%) | 0.879 | 2.127 | 5.567 | ±17.0% (34.0%) | 100 | 3.14 | 77% |
| valkey-io3 | 0-3 | 3 | 2,718,716 | 679,679 | ±1.4% (2.8%) | 0.815 | 2.879 | 8.895 | ±17.4% (34.8%) | 130 | 2.98 | 84% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 2,417,463 | 604,366 | ±2.3% (4.7%) | 0.935 | 2.047 | 4.223 | ±8.2% (16.4%) | 100 | 3.05 | 80% |
| valkey-io3 | 0-3 | 3 | 1,287,983 | 321,996 | ±1.1% (2.2%) | 1.815 | 3.343 | 9.471 | ±5.2% (10.3%) | 130 | 2.97 | 45% |

## get-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 3,477,848 | 869,462 | ±0.8% (1.6%) | 0.559 | 2.799 | 5.279 | ±15.3% (30.5%) | 173 | 2.50 | 93% |
| valkey-io3 | 0-3 | 3 | 2,864,303 | 716,076 | ±2.6% (5.1%) | 0.775 | 2.431 | 7.775 | ±9.3% (18.6%) | 245 | 2.97 | 86% |

## get-zipf-e0.99

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 2,725,660 | 681,415 | ±2.1% (4.3%) | 0.831 | 1.791 | 4.191 | ±9.1% (18.2%) | 173 | 2.96 | 82% |
| valkey-io3 | 0-3 | 3 | 2,634,984 | 658,746 | ±2.2% (4.3%) | 0.831 | 2.863 | 10.879 | ±3.2% (6.5%) | 245 | 2.97 | 84% |

## get-zipf-e1.5

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 2,922,286 | 730,572 | ±2.7% (5.4%) | 0.775 | 1.839 | 3.919 | ±9.0% (17.9%) | 173 | 2.55 | 86% |
| valkey-io3 | 0-3 | 3 | 2,763,297 | 690,824 | ±1.8% (3.5%) | 0.799 | 2.559 | 7.871 | ±5.5% (10.9%) | 245 | 2.97 | 87% |

## mixed-zipf-e0.99

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 2,592,259 | 648,065 | ±1.4% (2.8%) | 0.871 | 2.047 | 5.087 | ±7.5% (15.0%) | 173 | 2.86 | 83% |
| valkey-io3 | 0-3 | 3 | 2,441,116 | 610,279 | ±0.5% (0.9%) | 0.919 | 2.783 | 6.911 | ±6.0% (12.1%) | 245 | 2.97 | 83% |

## mixed-zipf-e1.5

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 2,837,268 | 709,317 | ±3.6% (7.2%) | 0.807 | 1.895 | 3.519 | ±9.0% (18.1%) | 173 | 2.51 | 88% |
| valkey-io3 | 0-3 | 3 | 2,553,335 | 638,334 | ±0.4% (0.9%) | 0.863 | 2.815 | 8.383 | ±7.0% (14.0%) | 245 | 2.97 | 85% |

## set-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 3,177,971 | 794,493 | ±0.3% (0.6%) | 0.599 | 3.391 | 6.271 | ±8.4% (16.7%) | 173 | 2.80 | 94% |
| valkey-io3 | 0-3 | 3 | 1,827,085 | 456,771 | ±0.4% (0.8%) | 1.311 | 2.159 | 4.895 | ±11.9% (23.7%) | 245 | 2.98 | 64% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.6 | 97.2 | 100 | ±0.5% (0.9%) | 2,331,902 |
| valkey-io3 | 12.8 | 132.0 | 125 | ±0.1% (0.2%) | 824,209 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 1.83 | 1.29 | 12,878 | 45 |
| get | valkey-io3 | 1.96 | 1.02 | 56 | 20 |
| set | shardcoredb | 1.82 | 1.18 | 13,040 | 42 |
| set | valkey-io3 | 2.43 | 0.54 | 13 | 17 |
| get-hot | shardcoredb | 0.73 | 1.63 | 16,379 | 53 |
| get-hot | valkey-io3 | 1.93 | 1.04 | 94 | 34 |
| get-zipf-e0.99 | shardcoredb | 1.63 | 1.33 | 15,720 | 53 |
| get-zipf-e0.99 | valkey-io3 | 1.97 | 1.01 | 70 | 12 |
| get-zipf-e1.5 | shardcoredb | 1.16 | 1.36 | 23,592 | 40 |
| get-zipf-e1.5 | valkey-io3 | 1.96 | 1.02 | 94 | 23 |
| mixed-zipf-e0.99 | shardcoredb | 1.61 | 1.25 | 16,182 | 55 |
| mixed-zipf-e0.99 | valkey-io3 | 2.06 | 0.91 | 44 | 34 |
| mixed-zipf-e1.5 | shardcoredb | 0.98 | 1.53 | 23,286 | 41 |
| mixed-zipf-e1.5 | valkey-io3 | 2.00 | 0.96 | 83 | 15 |
| set-hot | shardcoredb | 0.89 | 1.89 | 16,480 | 60 |
| set-hot | valkey-io3 | 2.27 | 0.71 | 10 | 8 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 79% of its cores - the row measures the client, not the server.
- valkey-io3/get: memtier used 84% of its cores - the row measures the client, not the server.
- shardcoredb/set: memtier used 81% of its cores - the row measures the client, not the server.
- shardcoredb/set: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/set: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/get-hot: memtier used 94% of its cores - the row measures the client, not the server.
- shardcoredb/get-hot: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/get-hot: memtier used 86% of its cores - the row measures the client, not the server.
- valkey-io3/get-hot: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/get-zipf-e0.99: memtier used 83% of its cores - the row measures the client, not the server.
- valkey-io3/get-zipf-e0.99: memtier used 85% of its cores - the row measures the client, not the server.
- valkey-io3/get-zipf-e0.99: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/get-zipf-e1.5: memtier used 88% of its cores - the row measures the client, not the server.
- shardcoredb/get-zipf-e1.5: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/get-zipf-e1.5: memtier used 87% of its cores - the row measures the client, not the server.
- valkey-io3/get-zipf-e1.5: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed-zipf-e0.99: memtier used 83% of its cores - the row measures the client, not the server.
- shardcoredb/mixed-zipf-e0.99: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/mixed-zipf-e0.99: memtier used 84% of its cores - the row measures the client, not the server.
- valkey-io3/mixed-zipf-e0.99: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed-zipf-e1.5: memtier used 89% of its cores - the row measures the client, not the server.
- valkey-io3/mixed-zipf-e1.5: memtier used 86% of its cores - the row measures the client, not the server.
- shardcoredb/set-hot: memtier used 94% of its cores - the row measures the client, not the server.

## environment

```
run_id=skew-4c-p16
date_utc=2026-12-28T02:41:38Z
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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=16 duration=30 warmup=10 runs=3 profile=hw
tests: get set get-zipf-e0.99 mixed-zipf-e0.99 get-zipf-e1.5 mixed-zipf-e1.5 get-hot set-hot (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb valkey-io3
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
  load_average=2.43 5.14 6.23
  container scbench-client cpu=0.00% mem=248KiB / 7.667GiB
machine state at end:
  load_average=8.76 8.58 8.13
  container scbench-client cpu=0.00% mem=576KiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.95 2.88 3.53 6/627 20
    swap_total_kb=1048572 swap_used_kb=295392 swap_pages_in_sample=0 (2 s)
      (295392 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7071804 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-3 (4 logical CPUs on 4 physical cores)
    client_cpus=4-7 (4 logical CPUs on 4 physical cores)
    numa: no node information (a single node, or not exposed)
    containers: none
  warnings: 0
  waited 60s for the load average before this report
```
