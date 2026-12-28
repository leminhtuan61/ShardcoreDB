# Baseline index-2c-p1

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 327,393 | 163,697 | ±0.3% (0.7%) | 0.455 | 0.967 | 1.431 | ±14.1% (28.2%) | 85 | 1.97 | 76% |
| shardcoredb-base | 0-1 | 2 | 316,762 | 158,381 | ±2.4% (4.8%) | 0.463 | 0.983 | 1.703 | ±12.3% (24.7%) | 85 | 1.96 | 75% |
| valkey-io2 | 0-1 | 2 | 150,766 | 75,383 | ±0.4% (0.8%) | 0.983 | 1.271 | 2.575 | ±30.7% (61.5%) | 129 | 1.98 | 27% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 324,512 | 162,256 | ±0.4% (0.9%) | 0.447 | 0.975 | 1.591 | ±33.8% (67.7%) | 85 | 1.96 | 76% |
| shardcoredb-base | 0-1 | 2 | 315,123 | 157,561 | ±0.6% (1.2%) | 0.455 | 0.999 | 1.735 | ±27.8% (55.7%) | 85 | 1.96 | 71% |
| valkey-io2 | 0-1 | 2 | 150,954 | 75,477 | ±1.1% (2.1%) | 0.991 | 1.263 | 2.223 | ±15.7% (31.4%) | 129 | 1.98 | 27% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 84.9 | 87 | ±0.2% (0.4%) | 317,440 |
| shardcoredb-base | 1.8 | 84.9 | 87 | ±0.3% (0.6%) | 325,651 |
| valkey-io2 | 12.4 | 131.1 | 124 | ±0.1% (0.3%) | 144,719 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.19 | 1.78 | 60 | 9 |
| get | shardcoredb-base | 0.28 | 1.68 | 63 | 16 |
| get | valkey-io2 | 0.92 | 1.06 | 4 | 30 |
| mixed | shardcoredb | 0.22 | 1.75 | 73 | 18 |
| mixed | shardcoredb-base | 0.27 | 1.67 | 95 | 13 |
| mixed | valkey-io2 | 0.94 | 1.04 | 5 | 26 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get: memtier used 75% of its cores - the row measures the client, not the server.
- shardcoredb-base/get: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb/mixed: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mixed: memtier used 73% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=index-2c-p1
date_utc=2026-12-28T19:41:54Z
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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=1 duration=20 warmup=5 runs=3 profile=hw
tests: get mixed (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base valkey-io2
source: b84eb72d5a8b64bd8a3109c386635f1479d91901
shardcoredb-base: ref=main commit=c56622c4d740ce0bb449d3e1b9dae3a515e48e1d
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb-base:local sha256:868aa9d14372e0519c009670d514330e432e3bd4ec64f9d8957bb53872b9c52d
  scbench-shardcoredb:local sha256:3d29921fc99db2498724f5100a87ff965d83bf22cc870c42f139aadb3d1b25e5
  scbench-tools:local sha256:c5fed232622bc1227394f67aaddc1ef4f32a71e6f00588d9ace5d8658b18baf7
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=3.72 5.31 6.92
  container scbench-client cpu=0.00% mem=252KiB / 7.667GiB
machine state at end:
  load_average=6.71 6.71 7.02
  container scbench-client cpu=0.00% mem=432KiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.02 0.28 1.36 1/630 20
    swap_total_kb=1048572 swap_used_kb=296160 swap_pages_in_sample=0 (2 s)
      (296160 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7238020 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    container scdb-dev-perf-io (shardcoredb-dev, exited): not part of this harness, not touched
  warnings: 0
```
