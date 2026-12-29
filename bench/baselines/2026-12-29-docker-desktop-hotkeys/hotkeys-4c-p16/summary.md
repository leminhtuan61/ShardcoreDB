# Baseline hotkeys-4c-p16

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 3,032,060 | 758,015 | ±1.4% (2.9%) | 0.759 | 1.591 | 2.287 | ±11.4% (22.8%) | 100 | 3.15 | 85% |
| shardcoredb-base | 0-3 | 4 | 3,049,022 | 762,256 | ±2.7% (5.4%) | 0.759 | 1.503 | 2.367 | ±8.9% (17.9%) | 99 | 2.97 | 84% |
| valkey-io3 | 0-3 | 3 | 2,870,891 | 717,723 | ±1.0% (2.1%) | 0.807 | 1.783 | 6.943 | ±17.7% (35.4%) | 130 | 2.99 | 82% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 2,970,588 | 742,647 | ±2.7% (5.4%) | 0.791 | 1.511 | 2.303 | ±16.1% (32.2%) | 100 | 3.11 | 86% |
| shardcoredb-base | 0-3 | 4 | 2,902,275 | 725,569 | ±1.1% (2.2%) | 0.799 | 1.591 | 2.463 | ±12.1% (24.2%) | 99 | 3.07 | 86% |
| valkey-io3 | 0-3 | 3 | 2,512,441 | 628,110 | ±0.9% (1.8%) | 0.919 | 1.639 | 3.983 | ±11.8% (23.5%) | 129 | 2.98 | 78% |

## get-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 4,071,163 | 1,017,791 | ±0.5% (0.9%) | 0.383 | 12.543 | 13.823 | ±0.5% (0.9%) | 174 | 2.75 | 99% |
| shardcoredb-base | 0-3 | 4 | 3,644,908 | 911,227 | ±0.1% (0.1%) | 0.583 | 2.351 | 4.127 | ±9.9% (19.8%) | 173 | 2.99 | 94% |
| valkey-io3 | 0-3 | 3 | 2,972,562 | 743,140 | ±2.1% (4.2%) | 0.767 | 1.719 | 5.727 | ±15.8% (31.5%) | 245 | 2.98 | 85% |

## get-zipf-e1.5

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 3,414,164 | 853,541 | ±1.8% (3.6%) | 0.679 | 2.031 | 3.135 | ±4.8% (9.6%) | 174 | 3.16 | 94% |
| shardcoredb-base | 0-3 | 4 | 3,176,098 | 794,025 | ±1.0% (2.1%) | 0.743 | 1.559 | 2.671 | ±10.1% (20.2%) | 173 | 2.96 | 88% |
| valkey-io3 | 0-3 | 3 | 2,901,796 | 725,449 | ±1.2% (2.3%) | 0.783 | 1.927 | 4.703 | ±7.8% (15.7%) | 245 | 2.98 | 85% |

## mixed-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 3,325,993 | 831,498 | ±0.4% (0.9%) | 0.679 | 2.207 | 3.935 | ±13.4% (26.9%) | 174 | 2.90 | 92% |
| shardcoredb-base | 0-3 | 4 | 3,402,210 | 850,553 | ±1.1% (2.1%) | 0.623 | 2.415 | 4.319 | ±8.8% (17.6%) | 173 | 2.90 | 94% |
| valkey-io3 | 0-3 | 3 | 2,735,872 | 683,968 | ±0.9% (1.8%) | 0.831 | 1.991 | 6.079 | ±41.3% (82.7%) | 245 | 2.98 | 83% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 97.0 | 100 | ±0.8% (1.7%) | 2,458,019 |
| shardcoredb-base | 1.6 | 97.1 | 100 | ±0.2% (0.4%) | 2,665,229 |
| valkey-io3 | 12.5 | 131.5 | 125 | ±0.1% (0.3%) | 909,072 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 1.64 | 1.49 | 17,417 | 65 |
| get | shardcoredb-base | 1.49 | 1.48 | 17,943 | 66 |
| get | valkey-io3 | 1.96 | 1.03 | 36 | 33 |
| mixed | shardcoredb | 1.66 | 1.38 | 16,531 | 60 |
| mixed | shardcoredb-base | 1.59 | 1.41 | 16,772 | 70 |
| mixed | valkey-io3 | 2.08 | 0.91 | 25 | 16 |
| get-hot | shardcoredb | 0.72 | 2.00 | 13,762 | 99 |
| get-hot | shardcoredb-base | 1.05 | 1.93 | 15,115 | 62 |
| get-hot | valkey-io3 | 1.93 | 1.05 | 61 | 7 |
| get-zipf-e1.5 | shardcoredb | 1.29 | 1.87 | 18,403 | 56 |
| get-zipf-e1.5 | shardcoredb-base | 1.26 | 1.64 | 19,983 | 63 |
| get-zipf-e1.5 | valkey-io3 | 1.94 | 1.03 | 64 | 22 |
| mixed-hot | shardcoredb | 1.06 | 1.76 | 17,459 | 73 |
| mixed-hot | shardcoredb-base | 1.26 | 1.63 | 16,196 | 60 |
| mixed-hot | valkey-io3 | 2.00 | 0.98 | 60 | 19 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 85% of its cores - the row measures the client, not the server.
- shardcoredb/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get: memtier used 86% of its cores - the row measures the client, not the server.
- valkey-io3/get: memtier used 83% of its cores - the row measures the client, not the server.
- valkey-io3/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed: memtier used 87% of its cores - the row measures the client, not the server.
- shardcoredb/mixed: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mixed: memtier used 86% of its cores - the row measures the client, not the server.
- valkey-io3/mixed: memtier used 78% of its cores - the row measures the client, not the server.
- valkey-io3/mixed: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/get-hot: memtier used 99% of its cores - the row measures the client, not the server.
- shardcoredb/get-hot: 3 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get-hot: memtier used 94% of its cores - the row measures the client, not the server.
- shardcoredb-base/get-hot: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/get-hot: memtier used 85% of its cores - the row measures the client, not the server.
- shardcoredb/get-zipf-e1.5: memtier used 94% of its cores - the row measures the client, not the server.
- shardcoredb-base/get-zipf-e1.5: memtier used 89% of its cores - the row measures the client, not the server.
- shardcoredb-base/get-zipf-e1.5: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/get-zipf-e1.5: memtier used 85% of its cores - the row measures the client, not the server.
- shardcoredb/mixed-hot: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed-hot: memtier used 94% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed-hot: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/mixed-hot: memtier used 85% of its cores - the row measures the client, not the server.

## environment

```
run_id=hotkeys-4c-p16
date_utc=2026-12-29T05:52:30Z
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
tests: get mixed get-zipf-e1.5 get-hot mixed-hot (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=1000000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base valkey-io3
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
  load_average=9.44 33.70 38.30
  container scbench-client cpu=0.00% mem=260KiB / 7.667GiB
machine state at end:
  load_average=12.49 11.33 15.64
  container scbench-client cpu=0.00% mem=8.117MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.78 3.24 5.00 1/665 20
    swap_total_kb=1048572 swap_used_kb=335328 swap_pages_in_sample=0 (2 s)
      (335328 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7257208 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-3 (4 logical CPUs on 4 physical cores)
    client_cpus=4-7 (4 logical CPUs on 4 physical cores)
    numa: no node information (a single node, or not exposed)
    containers: none
  warnings: 0
  waited 75s for the load average before this report
```
