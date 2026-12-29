# Baseline skew-2c-p16

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 1,832,387 | 916,193 | ±0.1% (0.2%) | 1.231 | 2.495 | 4.159 | ±8.5% (17.0%) | 98 | 1.67 | 36% |
| valkey-io2 | 0-1 | 2 | 1,727,567 | 863,783 | ±1.0% (1.9%) | 1.359 | 1.967 | 4.607 | ±34.1% (68.2%) | 129 | 1.99 | 34% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 1,737,073 | 868,536 | ±1.4% (2.9%) | 1.303 | 2.575 | 4.447 | ±13.8% (27.6%) | 99 | 1.67 | 39% |
| valkey-io2 | 0-1 | 2 | 1,287,590 | 643,795 | ±0.5% (1.1%) | 1.847 | 2.783 | 5.791 | ±1.9% (3.8%) | 129 | 1.98 | 27% |

## get-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 3,675,072 | 1,837,536 | ±0.9% (1.9%) | 0.623 | 1.471 | 3.279 | ±11.1% (22.1%) | 170 | 1.63 | 77% |
| valkey-io2 | 0-1 | 2 | 1,774,085 | 887,042 | ±0.9% (1.8%) | 1.343 | 1.783 | 4.079 | ±34.9% (69.7%) | 245 | 1.99 | 33% |

## get-zipf-e0.99

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 2,241,005 | 1,120,502 | ±0.3% (0.6%) | 1.015 | 2.031 | 3.311 | ±6.5% (13.0%) | 170 | 1.73 | 46% |
| valkey-io2 | 0-1 | 2 | 1,717,448 | 858,724 | ±0.4% (0.7%) | 1.375 | 2.111 | 4.351 | ±2.9% (5.9%) | 245 | 1.99 | 35% |

## get-zipf-e1.5

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 3,199,300 | 1,599,650 | ±1.1% (2.1%) | 0.719 | 1.479 | 3.423 | ±16.5% (33.0%) | 171 | 1.78 | 68% |
| valkey-io2 | 0-1 | 2 | 1,720,382 | 860,191 | ±1.3% (2.7%) | 1.375 | 1.999 | 5.023 | ±37.6% (75.3%) | 245 | 1.98 | 34% |

## mixed-zipf-e0.99

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 2,192,750 | 1,096,375 | ±3.5% (7.0%) | 1.031 | 2.063 | 4.287 | ±32.0% (63.9%) | 169 | 1.72 | 47% |
| valkey-io2 | 0-1 | 2 | 1,678,033 | 839,017 | ±0.5% (1.1%) | 1.399 | 2.063 | 4.799 | ±14.0% (28.1%) | 245 | 1.98 | 36% |

## mixed-zipf-e1.5

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 3,091,395 | 1,545,697 | ±1.9% (3.9%) | 0.751 | 1.535 | 2.783 | ±14.0% (28.1%) | 170 | 1.76 | 70% |
| valkey-io2 | 0-1 | 2 | 1,672,436 | 836,218 | ±2.4% (4.7%) | 1.415 | 2.159 | 5.407 | ±28.1% (56.2%) | 245 | 1.98 | 35% |

## set-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 3,300,437 | 1,650,218 | ±1.7% (3.5%) | 0.679 | 1.655 | 3.455 | ±16.1% (32.2%) | 170 | 1.71 | 79% |
| valkey-io2 | 0-1 | 2 | 1,481,086 | 740,543 | ±0.5% (1.0%) | 1.599 | 2.207 | 5.535 | ±16.4% (32.8%) | 245 | 1.99 | 31% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 91.4 | 94 | ±1.1% (2.2%) | 1,683,467 |
| valkey-io2 | 12.6 | 131.9 | 125 | ±0.0% (0.1%) | 791,522 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 1.02 | 0.65 | 2,315 | 7 |
| get | valkey-io2 | 1.25 | 0.73 | 10 | 33 |
| set | shardcoredb | 1.01 | 0.66 | 2,419 | 8 |
| set | valkey-io2 | 1.52 | 0.46 | 3 | 8 |
| get-hot | shardcoredb | 0.44 | 1.19 | 4,027 | 11 |
| get-hot | valkey-io2 | 1.23 | 0.75 | 12 | 17 |
| get-zipf-e0.99 | shardcoredb | 0.94 | 0.78 | 2,890 | 8 |
| get-zipf-e0.99 | valkey-io2 | 1.24 | 0.75 | 6 | 15 |
| get-zipf-e1.5 | shardcoredb | 0.66 | 1.11 | 3,826 | 17 |
| get-zipf-e1.5 | valkey-io2 | 1.24 | 0.75 | 6 | 10 |
| mixed-zipf-e0.99 | shardcoredb | 0.93 | 0.77 | 2,833 | 8 |
| mixed-zipf-e0.99 | valkey-io2 | 1.28 | 0.70 | 4 | 8 |
| mixed-zipf-e1.5 | shardcoredb | 0.66 | 1.12 | 3,982 | 19 |
| mixed-zipf-e1.5 | valkey-io2 | 1.27 | 0.71 | 9 | 10 |
| set-hot | shardcoredb | 0.57 | 1.17 | 3,205 | 16 |
| set-hot | valkey-io2 | 1.42 | 0.57 | 4 | 9 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get-hot: memtier used 79% of its cores - the row measures the client, not the server.
- shardcoredb/get-hot: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/get-zipf-e1.5: memtier used 71% of its cores - the row measures the client, not the server.
- shardcoredb/mixed-zipf-e1.5: memtier used 74% of its cores - the row measures the client, not the server.
- shardcoredb/mixed-zipf-e1.5: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/set-hot: memtier used 80% of its cores - the row measures the client, not the server.

## environment

```
run_id=skew-2c-p16
date_utc=2026-12-28T02:13:52Z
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
tests: get set get-zipf-e0.99 mixed-zipf-e0.99 get-zipf-e1.5 mixed-zipf-e1.5 get-hot set-hot (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 churn_requests=4)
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
  load_average=4.10 6.62 7.81
  container scbench-client cpu=0.00% mem=252KiB / 7.667GiB
machine state at end:
  load_average=5.61 6.32 6.72
  container scbench-client cpu=0.00% mem=580KiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.97 2.87 3.50 1/627 20
    swap_total_kb=1048572 swap_used_kb=295392 swap_pages_in_sample=0 (2 s)
      (295392 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7075040 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    containers: none
  warnings: 0
  waited 30s for the load average before this report
```
