# Baseline combined-4c-p1

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

Not run, because the server does not implement the command:

- shardcoredb-base/mset16: server replied `-ERR unknown command 'MSET', with args beginning with: 'scbench:probe' 'x' 'scbench:probe2' 'y'`

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 354,596 | 88,649 | ±1.5% (3.1%) | 0.335 | 1.551 | 2.767 | ±5.2% (10.4%) | 94 | 3.32 | 92% |
| shardcoredb-base | 0-3 | 4 | 348,532 | 87,133 | ±1.1% (2.3%) | 0.351 | 1.551 | 2.863 | ±10.2% (20.5%) | 94 | 3.31 | 91% |
| valkey-io3 | 0-3 | 3 | 265,950 | 66,487 | ±1.3% (2.5%) | 0.543 | 1.263 | 4.223 | ±21.4% (42.9%) | 129 | 2.98 | 73% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 350,686 | 87,671 | ±0.7% (1.4%) | 0.343 | 1.631 | 3.039 | ±5.3% (10.7%) | 94 | 3.31 | 92% |
| shardcoredb-base | 0-3 | 4 | 348,421 | 87,105 | ±1.2% (2.4%) | 0.351 | 1.583 | 2.767 | ±8.1% (16.1%) | 94 | 3.32 | 91% |
| valkey-io3 | 0-3 | 3 | 264,869 | 66,217 | ±0.3% (0.5%) | 0.551 | 1.175 | 3.407 | ±1.6% (3.3%) | 129 | 2.98 | 73% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 354,162 | 88,541 | ±0.4% (0.8%) | 0.343 | 1.599 | 2.975 | ±2.4% (4.8%) | 94 | 3.31 | 91% |
| shardcoredb-base | 0-3 | 4 | 345,882 | 86,471 | ±0.3% (0.6%) | 0.351 | 1.623 | 3.071 | ±0.8% (1.6%) | 94 | 3.29 | 91% |
| valkey-io3 | 0-3 | 3 | 267,837 | 66,959 | ±0.6% (1.2%) | 0.551 | 1.119 | 3.567 | ±9.4% (18.8%) | 129 | 2.98 | 73% |

## get-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 421,994 | 105,498 | ±1.7% (3.5%) | 0.167 | 4.383 | 13.311 | ±1.5% (2.9%) | 167 | 3.48 | 97% |
| shardcoredb-base | 0-3 | 4 | 377,386 | 94,347 | ±2.3% (4.7%) | 0.303 | 1.839 | 4.287 | ±18.4% (36.9%) | 167 | 3.28 | 93% |
| valkey-io3 | 0-3 | 3 | 270,051 | 67,513 | ±0.7% (1.4%) | 0.551 | 1.079 | 2.927 | ±1.6% (3.3%) | 245 | 2.98 | 73% |

## get-zipf-e1.5

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 407,017 | 101,754 | ±3.5% (6.9%) | 0.175 | 3.983 | 10.559 | ±2.7% (5.4%) | 167 | 3.44 | 96% |
| shardcoredb-base | 0-3 | 4 | 358,914 | 89,728 | ±0.8% (1.7%) | 0.311 | 1.807 | 3.375 | ±6.7% (13.4%) | 167 | 3.32 | 92% |
| valkey-io3 | 0-3 | 3 | 267,254 | 66,814 | ±0.5% (1.1%) | 0.551 | 1.111 | 3.311 | ±3.7% (7.3%) | 244 | 2.98 | 73% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 194,451 | 48,613 | ±0.9% (1.7%) | 0.727 | 1.567 | 3.039 | ±15.0% (30.0%) | 95 | 3.19 | 79% |
| shardcoredb-base | 0-3 | 4 | 163,284 | 40,821 | ±3.5% (7.1%) | 0.879 | 1.807 | 3.663 | ±3.1% (6.2%) | 98 | 3.17 | 71% |
| valkey-io3 | 0-3 | 3 | 229,140 | 57,285 | ±0.3% (0.6%) | 0.615 | 3.503 | 13.375 | ±0.2% (0.5%) | 129 | 2.97 | 93% |

## mixed-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 368,701 | 92,175 | ±2.0% (3.9%) | 0.287 | 1.967 | 4.127 | ±9.0% (18.0%) | 167 | 3.20 | 92% |
| shardcoredb-base | 0-3 | 4 | 376,886 | 94,222 | ±0.2% (0.4%) | 0.279 | 1.983 | 4.287 | ±1.8% (3.7%) | 167 | 3.29 | 93% |
| valkey-io3 | 0-3 | 3 | 267,768 | 66,942 | ±1.0% (2.0%) | 0.551 | 1.191 | 3.919 | ±15.2% (30.3%) | 244 | 2.98 | 73% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 192,643 | 48,161 | ±1.3% (2.5%) | 0.743 | 1.535 | 2.831 | ±17.6% (35.2%) | 234 | 3.25 | 79% |
| valkey-io3 | 0-3 | 3 | 150,757 | 37,689 | ±0.3% (0.6%) | 0.975 | 1.519 | 3.903 | ±4.0% (8.1%) | 302 | 2.95 | 62% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 93.6 | 96 | ±0.3% (0.5%) | 345,195 |
| shardcoredb-base | 1.6 | 93.5 | 96 | ±0.2% (0.3%) | 351,894 |
| valkey-io3 | 12.6 | 130.8 | 124 | ±0.6% (1.2%) | 245,790 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.66 | 2.67 | 17,521 | 72 |
| get | shardcoredb-base | 0.57 | 2.71 | 16,188 | 87 |
| get | valkey-io3 | 1.21 | 1.78 | 27 | 21 |
| set | shardcoredb | 0.61 | 2.70 | 16,994 | 91 |
| set | shardcoredb-base | 0.77 | 2.55 | 15,681 | 85 |
| set | valkey-io3 | 1.23 | 1.75 | 34 | 26 |
| mixed | shardcoredb | 0.56 | 2.74 | 17,092 | 92 |
| mixed | shardcoredb-base | 0.63 | 2.63 | 15,515 | 87 |
| mixed | valkey-io3 | 1.21 | 1.77 | 28 | 18 |
| get-hot | shardcoredb | 0.37 | 3.02 | 7,070 | 113 |
| get-hot | shardcoredb-base | 0.32 | 2.87 | 14,535 | 89 |
| get-hot | valkey-io3 | 1.19 | 1.79 | 18 | 37 |
| get-zipf-e1.5 | shardcoredb | 0.56 | 2.88 | 7,617 | 110 |
| get-zipf-e1.5 | shardcoredb-base | 0.43 | 2.86 | 16,522 | 86 |
| get-zipf-e1.5 | valkey-io3 | 1.19 | 1.79 | 19 | 28 |
| mget16 | shardcoredb | 1.67 | 1.52 | 18,036 | 74 |
| mget16 | shardcoredb-base | 1.73 | 1.47 | 28,294 | 60 |
| mget16 | valkey-io3 | 1.55 | 1.42 | 93 | 42 |
| mixed-hot | shardcoredb | 0.34 | 2.82 | 14,514 | 83 |
| mixed-hot | shardcoredb-base | 0.33 | 2.94 | 14,698 | 77 |
| mixed-hot | valkey-io3 | 1.20 | 1.77 | 32 | 23 |
| mset16 | shardcoredb | 1.85 | 1.43 | 13,444 | 63 |
| mset16 | valkey-io3 | 2.00 | 0.97 | 18 | 21 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb/get: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb-base/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/get: memtier used 74% of its cores - the row measures the client, not the server.
- valkey-io3/get: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/set: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb/set: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/set: memtier used 91% of its cores - the row measures the client, not the server.
- shardcoredb-base/set: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/set: memtier used 74% of its cores - the row measures the client, not the server.
- shardcoredb/mixed: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb/mixed: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mixed: memtier used 91% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/mixed: memtier used 73% of its cores - the row measures the client, not the server.
- shardcoredb/get-hot: memtier used 97% of its cores - the row measures the client, not the server.
- shardcoredb-base/get-hot: memtier used 93% of its cores - the row measures the client, not the server.
- valkey-io3/get-hot: memtier used 73% of its cores - the row measures the client, not the server.
- valkey-io3/get-hot: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/get-zipf-e1.5: memtier used 96% of its cores - the row measures the client, not the server.
- shardcoredb-base/get-zipf-e1.5: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb-base/get-zipf-e1.5: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/get-zipf-e1.5: memtier used 73% of its cores - the row measures the client, not the server.
- valkey-io3/get-zipf-e1.5: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mget16: memtier used 79% of its cores - the row measures the client, not the server.
- shardcoredb/mget16: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mget16: memtier used 73% of its cores - the row measures the client, not the server.
- shardcoredb-base/mget16: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/mget16: memtier used 93% of its cores - the row measures the client, not the server.
- valkey-io3/mget16: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed-hot: memtier used 93% of its cores - the row measures the client, not the server.
- shardcoredb/mixed-hot: 3 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mixed-hot: memtier used 93% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed-hot: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/mixed-hot: memtier used 74% of its cores - the row measures the client, not the server.
- valkey-io3/mixed-hot: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mset16: memtier used 79% of its cores - the row measures the client, not the server.
- valkey-io3/mset16: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=combined-4c-p1
date_utc=2026-12-30T11:44:45Z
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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=1 duration=30 warmup=10 runs=3 profile=hw
tests: get set mixed mget16 get-zipf-e1.5 get-hot mixed-hot mset16 (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=1000000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base valkey-io3
source: 77b89feba05e738a6d502e2749f032a5b214d397
shardcoredb binaries (sha256): shardcoredb=54124d9851ac4a46dd0e7e99b08965e5eff04c00e70c3ab5ac0e031b37d60356 shardcoredb-base=b9a28a0d0ab28d5926d7389304478ddbc8d12a7877994931be6b92fd95c8cad2
shardcoredb-base: ref=83d3e5b commit=83d3e5b643a371883cb30d3e3cc38bf1a4ee838b
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb-base:local sha256:20d122fbdb67a8be3e91651d6939c4bfc381351adf5bba8bff7e93ebb4d12f19
  scbench-shardcoredb:local sha256:52cca0a211ea7e699f19b01ed367688255e4ff29bef60a5d946dcd777d2e3aa0
  scbench-tools:local sha256:c5fed232622bc1227394f67aaddc1ef4f32a71e6f00588d9ace5d8658b18baf7
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=1.91 9.73 16.16
  container scbench-client cpu=0.00% mem=260KiB / 7.667GiB
  container lin-membership cpu=0.00% mem=508.2MiB / 7.667GiB
  container rtl-b cpu=0.00% mem=698.7MiB / 7.667GiB
  container membership-commands cpu=0.00% mem=638.9MiB / 7.667GiB
  container membership-storage cpu=0.00% mem=911.1MiB / 7.667GiB
machine state at end:
  load_average=7.71 8.88 10.08
  container scbench-client cpu=0.00% mem=8.223MiB / 7.667GiB
  container lin-membership cpu=0.00% mem=508.2MiB / 7.667GiB
  container rtl-b cpu=0.00% mem=698.7MiB / 7.667GiB
  container membership-commands cpu=0.00% mem=638.9MiB / 7.667GiB
  container membership-storage cpu=0.00% mem=911.1MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.06 2.72 5.57 1/739 20
    swap_total_kb=1048572 swap_used_kb=465544 swap_pages_in_sample=0 (2 s)
      (465544 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=6829644 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-3 (4 logical CPUs on 4 physical cores)
    client_cpus=4-7 (4 logical CPUs on 4 physical cores)
    numa: no node information (a single node, or not exposed)
    container lin-membership (shardcoredb-dev, paused): not part of this harness, not touched
    container rtl-b (shardcoredb-dev, paused): not part of this harness, not touched
    container membership-commands (shardcoredb-dev, paused): not part of this harness, not touched
    container membership-storage (shardcoredb-dev, paused): not part of this harness, not touched
  warnings: 0
```
