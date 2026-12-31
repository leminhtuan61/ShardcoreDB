# Baseline repeat-spare-4c-p16

5 run(s); key 16B, value 4096B, 250,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 591,175 | 147,794 | ±1.7% (3.4%) | 3.839 | 8.895 | 19.071 | ±12.5% (25.1%) | 1120 | 3.21 | 75% |
| shardcoredb-base | 0-3 | 4 | 676,810 | 169,203 | ±1.3% (2.6%) | 3.471 | 7.839 | 15.295 | ±14.0% (28.0%) | 1164 | 3.46 | 88% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 655,528 | 163,882 | ±0.8% (1.6%) | 3.567 | 7.487 | 16.767 | ±33.6% (67.2%) | 1118 | 3.49 | 68% |
| shardcoredb-base | 0-3 | 4 | 677,003 | 169,251 | ±1.1% (2.2%) | 3.423 | 7.007 | 14.143 | ±24.9% (49.8%) | 1176 | 3.52 | 69% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 632,926 | 158,232 | ±4.4% (8.9%) | 3.567 | 8.159 | 19.583 | ±24.5% (49.1%) | 1120 | 3.27 | 76% |
| shardcoredb-base | 0-3 | 4 | 703,294 | 175,823 | ±1.7% (3.4%) | 3.279 | 7.807 | 16.319 | ±35.6% (71.3%) | 1165 | 3.47 | 86% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 34,600 | 8,650 | ±3.5% (6.9%) | 67.583 | 126.975 | 209.919 | ±44.6% (89.1%) | 1167 | 2.88 | 30% |
| shardcoredb-base | 0-3 | 4 | 33,789 | 8,447 | ±3.5% (7.1%) | 68.095 | 111.103 | 206.847 | ±54.0% (107.9%) | 1164 | 2.86 | 28% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 35,509 | 8,877 | ±7.0% (14.0%) | 63.231 | 158.719 | 239.615 | ±25.3% (50.5%) | 2085 | 3.72 | 56% |
| shardcoredb-base | 0-3 | 4 | 36,633 | 9,158 | ±8.9% (17.8%) | 61.951 | 143.359 | 250.879 | ±18.6% (37.1%) | 2083 | 3.73 | 55% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 1077.9 | 4513 | ±0.1% (0.2%) | 276,770 |
| shardcoredb-base | 1.8 | 1105.5 | 4630 | ±0.8% (1.6%) | 299,937 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 1.67 | 1.55 | 12,610 | 93 |
| get | shardcoredb-base | 1.86 | 1.60 | 7,337 | 89 |
| set | shardcoredb | 1.50 | 1.99 | 4,542 | 86 |
| set | shardcoredb-base | 1.46 | 2.06 | 4,149 | 90 |
| mixed | shardcoredb | 1.75 | 1.53 | 11,378 | 88 |
| mixed | shardcoredb-base | 1.80 | 1.67 | 6,702 | 112 |
| mget16 | shardcoredb | 1.39 | 1.49 | 1,866 | 20 |
| mget16 | shardcoredb-base | 1.37 | 1.49 | 1,882 | 21 |
| mset16 | shardcoredb | 1.75 | 1.96 | 777 | 77 |
| mset16 | shardcoredb-base | 1.71 | 2.01 | 815 | 77 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb/get: 1 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get: memtier used 88% of its cores - the row measures the client, not the server.
- shardcoredb-base/get: 1 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/set: 1 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed: memtier used 78% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed: memtier used 87% of its cores - the row measures the client, not the server.

## environment

```
run_id=repeat-spare-4c-p16
date_utc=2026-12-31T07:13:55Z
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
tests: get set mixed mget16 mset16 (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=250000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base
source: ea5c8c3869ac007abd06e01106a35c2c64ed49fe
shardcoredb binaries (sha256): shardcoredb=d287d32fb93527c01ff11e01efa9af9d7820d72cf8847352c1b07d70d7776217 shardcoredb-base=c65fdfba46a68b7d219301933f681e1eee1d252301bd337fdbc5dcae4edeaae2
shardcoredb-base: ref=9e2a9758c819ca8677eee5003e739c4749b1624d commit=9e2a9758c819ca8677eee5003e739c4749b1624d
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb-base:local sha256:d2326e84c14411bbc74df7f0645016bf90c8f8d45b840eef6e35b402748598b2
  scbench-shardcoredb:local sha256:fd22ab6bfddc95b951341a2f7745d75f5ea2a12c008f431c0de89f215f1bbef0
  scbench-tools:local sha256:c5fed232622bc1227394f67aaddc1ef4f32a71e6f00588d9ace5d8658b18baf7
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=4.02 3.76 4.05
  container scbench-client cpu=0.00% mem=256KiB / 7.667GiB
  container leader-stall cpu=0.00% mem=449.7MiB / 7.667GiB
machine state at end:
  load_average=8.38 8.67 8.15
  container scbench-client cpu=0.00% mem=604KiB / 7.667GiB
  container leader-stall cpu=0.00% mem=449.6MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.74 1.17 1.60 1/708 20
    swap_total_kb=1048572 swap_used_kb=465664 swap_pages_in_sample=0 (2 s)
      (465664 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7245492 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-3 (4 logical CPUs on 4 physical cores)
    client_cpus=4-7 (4 logical CPUs on 4 physical cores)
    numa: no node information (a single node, or not exposed)
    container leader-stall (shardcoredb-dev, paused): not part of this harness, not touched
    container lin-membership (shardcoredb-dev, exited): not part of this harness, not touched
  warnings: 0
```
