# Baseline spare-4c-p16-v4096-8

5 run(s); key 16B, value 4096B, 250,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 531,200 | 132,800 | ±17.4% (34.8%) | 3.919 | 14.975 | 67.071 | ±50.4% (100.8%) | 1155 | 3.11 | 77% |
| shardcoredb-base | 0-3 | 4 | 498,810 | 124,703 | ±5.1% (10.2%) | 4.287 | 14.719 | 58.367 | ±38.0% (75.9%) | 1122 | 3.02 | 71% |
| shardcoredb-base3 | 0-3 | 4 | 503,203 | 125,801 | ±2.6% (5.2%) | 4.079 | 15.615 | 78.335 | ±38.8% (77.6%) | 1131 | 3.06 | 74% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 543,801 | 135,950 | ±16.8% (33.6%) | 3.871 | 15.295 | 62.463 | ±51.7% (103.3%) | 1163 | 3.29 | 65% |
| shardcoredb-base | 0-3 | 4 | 538,576 | 134,644 | ±8.1% (16.3%) | 3.871 | 13.567 | 72.703 | ±39.4% (78.8%) | 1121 | 3.28 | 63% |
| shardcoredb-base3 | 0-3 | 4 | 561,535 | 140,384 | ±2.9% (5.8%) | 3.807 | 12.799 | 49.919 | ±36.8% (73.6%) | 1132 | 3.32 | 65% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 556,488 | 139,122 | ±31.6% (63.2%) | 3.711 | 14.207 | 59.135 | ±106.9% (213.9%) | 1158 | 3.16 | 76% |
| shardcoredb-base | 0-3 | 4 | 528,998 | 132,250 | ±4.6% (9.2%) | 3.999 | 14.591 | 60.159 | ±29.2% (58.5%) | 1122 | 3.09 | 72% |
| shardcoredb-base3 | 0-3 | 4 | 538,059 | 134,515 | ±3.1% (6.1%) | 3.855 | 14.463 | 57.599 | ±31.3% (62.5%) | 1133 | 3.12 | 74% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 1094.9 | 4586 | ±0.5% (0.9%) | 248,243 |
| shardcoredb-base | 1.6 | 1077.6 | 4512 | ±0.1% (0.3%) | 276,573 |
| shardcoredb-base3 | 1.8 | 1083.3 | 4536 | ±0.2% (0.4%) | 268,714 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 1.64 | 1.47 | 6,744 | 260 |
| get | shardcoredb-base | 1.57 | 1.45 | 8,753 | 231 |
| get | shardcoredb-base3 | 1.62 | 1.44 | 7,736 | 244 |
| set | shardcoredb | 1.44 | 1.85 | 3,330 | 262 |
| set | shardcoredb-base | 1.43 | 1.84 | 3,551 | 245 |
| set | shardcoredb-base3 | 1.44 | 1.88 | 3,624 | 262 |
| mixed | shardcoredb | 1.68 | 1.46 | 5,971 | 268 |
| mixed | shardcoredb-base | 1.65 | 1.45 | 8,150 | 243 |
| mixed | shardcoredb-base3 | 1.64 | 1.48 | 7,168 | 259 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 79% of its cores - the row measures the client, not the server.
- shardcoredb-base/get: memtier used 73% of its cores - the row measures the client, not the server.
- shardcoredb-base/get: 1 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base3/get: memtier used 75% of its cores - the row measures the client, not the server.
- shardcoredb-base3/get: 1 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/set: 3 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base3/set: 1 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed: memtier used 73% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed: 1 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base3/mixed: memtier used 75% of its cores - the row measures the client, not the server.
- shardcoredb-base3/mixed: 1 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=spare-4c-p16-v4096-8
date_utc=2026-12-31T20:54:17Z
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
workload: keys=250000 key_bytes=16 value_bytes=4096 ttl_seconds=3600 conns=150 pipeline=16 duration=30 warmup=10 runs=5 profile=hw
tests: get set mixed (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=250000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base shardcoredb-base3
source: dda91f55fac66c12b92502a9a636486c92e8031b
shardcoredb binaries (sha256): shardcoredb=4129bdb2cf7a520f07e21ce610f50ac5c85bfa7565d40d056f5d0b21b68d69d9 shardcoredb-base=572523f955769ce568d629b3afc78f20f8ba83b86f30f325a75e2fc5cd0f3040 shardcoredb-base3=f6444a00900438b0c15d2c21650c4a79d0a3891a388e7a6ce2cf479339fbc12a
shardcoredb-base: ref=63641ef8d7cdc64079da0b6f990ede1f7a43b3d2 commit=63641ef8d7cdc64079da0b6f990ede1f7a43b3d2
shardcoredb-base3: ref=ba4c7fe8cead4567340c44d456d388a9f9f46816 commit=ba4c7fe8cead4567340c44d456d388a9f9f46816
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-tools:local sha256:c5b6da6b2fbe3c659e356c8f1fa537f46cd0bee77a63266d5a4663aa0374c100
  scbench-valkey-cluster:9.2.2 not pulled
  scdb-spare-shardcoredb-base2:local sha256:6155449ddce58febfa193d03e0fa1d7554675ba634e47922d52f93f87cff8f01
  scdb-spare-shardcoredb-base3:local sha256:96b7ff9d6aed53ff9c50ade589a93ad9a0b7395fb9a48f5884d549f40fcbde01
  scdb-spare-shardcoredb-base:local sha256:8a2782546b2d4e89a91dd63c1814cb098dc0eb5c189d4093fc86a206904883f7
  scdb-spare-shardcoredb-features:local not pulled
  scdb-spare-shardcoredb:local sha256:60bde20864bdbabeda9418f9f29f8d6de6588bab40f342c49d8830800e8e7b97
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=5.18 9.09 10.47
  container scbench-client cpu=0.00% mem=1.113MiB / 7.667GiB
  container scdb-evict-dev cpu=0.00% mem=221.7MiB / 7.667GiB
  container scdb-dtypes-dev cpu=0.00% mem=324.7MiB / 7.667GiB
  container leader-stall cpu=0.00% mem=530.4MiB / 7.667GiB
  container scdb-spare-dev cpu=0.00% mem=882.5MiB / 7.667GiB
machine state at end:
  load_average=12.79 14.27 13.52
  container scbench-client cpu=0.00% mem=2.141MiB / 7.667GiB
  container scdb-evict-dev cpu=0.00% mem=219.9MiB / 7.667GiB
  container scdb-dtypes-dev cpu=0.00% mem=323.1MiB / 7.667GiB
  container leader-stall cpu=0.00% mem=529.6MiB / 7.667GiB
  container scdb-spare-dev cpu=0.00% mem=878.7MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.88 13.08 14.31 1/880 20
    swap_total_kb=1048572 swap_used_kb=458996 swap_pages_in_sample=0 (2 s)
      (458996 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=6545964 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-3 (4 logical CPUs on 4 physical cores)
    client_cpus=4-7 (4 logical CPUs on 4 physical cores)
    numa: no node information (a single node, or not exposed)
    container scdb-evict-dev (shardcoredb-dev, paused): not part of this harness, not touched
    container scdb-dtypes-dev (shardcoredb-dev, paused): not part of this harness, not touched
    container leader-stall (shardcoredb-dev, paused): not part of this harness, not touched
    container scdb-xshard-dev (shardcoredb-dev, exited): not part of this harness, not touched
    container scdb-spare-dev (shardcoredb-dev, paused): not part of this harness, not touched
    container lin-membership (shardcoredb-dev, exited): not part of this harness, not touched
  warnings: 0
  waited 105s for the load average before this report
```
