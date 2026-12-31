# Baseline night-spare-4c-p64-a1

3 run(s); key 16B, value 4096B, 250,000 keys with TTL; 150 connections (6 threads x 25), pipeline 64; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 608,257 | 152,064 | ±3.1% (6.2%) | 14.591 | 38.399 | 97.791 | ±19.6% (39.2%) | 1205 | 3.28 | 68% |
| shardcoredb-base | 0-3 | 4 | 577,790 | 144,447 | ±5.7% (11.4%) | 15.231 | 46.335 | 124.927 | ±18.9% (37.9%) | 1215 | 3.28 | 68% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 676,031 | 169,008 | ±11.6% (23.2%) | 13.375 | 35.839 | 79.359 | ±18.9% (37.7%) | 1205 | 3.39 | 63% |
| shardcoredb-base | 0-3 | 4 | 614,867 | 153,717 | ±2.7% (5.4%) | 14.527 | 40.703 | 111.615 | ±19.2% (38.4%) | 1210 | 3.32 | 61% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 32,335 | 8,084 | ±6.6% (13.3%) | 290.815 | 522.239 | 622.591 | ±9.1% (18.2%) | 1205 | 2.99 | 30% |
| shardcoredb-base | 0-3 | 4 | 28,685 | 7,171 | ±7.3% (14.6%) | 337.919 | 618.495 | 729.087 | ±14.9% (29.8%) | 1212 | 3.01 | 30% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 15,162 | 3,791 | ±38.7% (77.5%) | 593.919 | 1359.871 | 2375.679 | ±50.6% (101.3%) | 2077 | 3.74 | 43% |
| shardcoredb-base | 0-3 | 4 | 15,950 | 3,988 | ±4.5% (8.9%) | 557.055 | 1466.367 | 2359.295 | ±8.4% (16.7%) | 2078 | 3.75 | 44% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 1076.5 | 4508 | ±0.2% (0.3%) | 172,653 |
| shardcoredb-base | 1.8 | 1083.5 | 4537 | ±0.3% (0.6%) | 170,610 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 1.58 | 1.67 | 5,494 | 97 |
| get | shardcoredb-base | 1.68 | 1.60 | 4,237 | 105 |
| set | shardcoredb | 1.68 | 1.71 | 2,731 | 95 |
| set | shardcoredb-base | 1.64 | 1.69 | 2,515 | 95 |
| mget16 | shardcoredb | 1.51 | 1.48 | 1,807 | 21 |
| mget16 | shardcoredb-base | 1.52 | 1.49 | 1,308 | 30 |
| mset16 | shardcoredb | 2.15 | 1.60 | 250 | 60 |
| mset16 | shardcoredb-base | 2.10 | 1.64 | 248 | 54 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=night-spare-4c-p64-a1
date_utc=2026-12-31T01:58:21Z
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
workload: keys=250000 key_bytes=16 value_bytes=4096 ttl_seconds=3600 conns=150 pipeline=64 duration=30 warmup=10 runs=3 profile=hw
tests: get set mget16 mset16 (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=250000 churn_requests=4)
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
  load_average=3.69 5.12 6.82
  container scbench-client cpu=0.00% mem=248KiB / 7.667GiB
  container membership-commands cpu=0.00% mem=62.82MiB / 7.667GiB
  container lin-membership cpu=0.00% mem=547.5MiB / 7.667GiB
machine state at end:
  load_average=8.50 8.34 7.95
  container scbench-client cpu=0.00% mem=1.062MiB / 7.667GiB
  container membership-commands cpu=0.00% mem=59.7MiB / 7.667GiB
  container lin-membership cpu=0.00% mem=504.2MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.94 2.58 3.85 1/736 20
    swap_total_kb=1048572 swap_used_kb=470452 swap_pages_in_sample=0 (2 s)
      (470452 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7210652 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-3 (4 logical CPUs on 4 physical cores)
    client_cpus=4-7 (4 logical CPUs on 4 physical cores)
    numa: no node information (a single node, or not exposed)
    container membership-commands (shardcoredb-dev, paused): not part of this harness, not touched
    container lin-membership (shardcoredb-dev, paused): not part of this harness, not touched
  warnings: 0
  waited 45s for the load average before this report
```
