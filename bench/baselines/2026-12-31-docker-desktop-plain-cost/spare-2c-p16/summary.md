# Baseline night-spare-2c-p16-a1

3 run(s); key 16B, value 4096B, 250,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 384,712 | 192,356 | ±6.0% (12.0%) | 6.175 | 10.815 | 32.127 | ±40.8% (81.6%) | 1073 | 1.67 | 35% |
| shardcoredb-base | 0-1 | 2 | 387,475 | 193,737 | ±1.4% (2.9%) | 6.239 | 11.327 | 25.855 | ±23.2% (46.4%) | 1077 | 1.64 | 34% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 405,939 | 202,970 | ±8.5% (17.1%) | 5.759 | 10.687 | 24.575 | ±51.3% (102.7%) | 1072 | 1.77 | 29% |
| shardcoredb-base | 0-1 | 2 | 400,455 | 200,228 | ±6.7% (13.5%) | 5.887 | 11.327 | 27.391 | ±2.8% (5.6%) | 1076 | 1.81 | 28% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 19,257 | 9,629 | ±16.2% (32.5%) | 120.319 | 200.703 | 286.719 | ±24.5% (48.9%) | 1102 | 1.31 | 10% |
| shardcoredb-base | 0-1 | 2 | 21,067 | 10,533 | ±3.0% (6.0%) | 106.495 | 194.559 | 264.191 | ±9.7% (19.3%) | 1103 | 1.41 | 10% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 25,618 | 12,809 | ±7.0% (14.0%) | 90.623 | 195.583 | 278.527 | ±36.2% (72.5%) | 2036 | 1.90 | 22% |
| shardcoredb-base | 0-1 | 2 | 24,880 | 12,440 | ±4.2% (8.3%) | 92.671 | 218.111 | 288.767 | ±11.4% (22.7%) | 2036 | 1.91 | 23% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 1039.2 | 4351 | ±0.1% (0.1%) | 156,434 |
| shardcoredb-base | 1.8 | 1039.3 | 4352 | ±0.1% (0.3%) | 162,529 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.72 | 0.94 | 1,127 | 8 |
| get | shardcoredb-base | 0.70 | 0.93 | 1,068 | 7 |
| set | shardcoredb | 0.75 | 1.05 | 395 | 9 |
| set | shardcoredb-base | 0.72 | 1.07 | 438 | 8 |
| mget16 | shardcoredb | 0.63 | 0.68 | 311 | 15 |
| mget16 | shardcoredb-base | 0.69 | 0.72 | 298 | 20 |
| mset16 | shardcoredb | 0.99 | 0.92 | 58 | 10 |
| mset16 | shardcoredb-base | 1.00 | 0.92 | 48 | 14 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## environment

```
run_id=night-spare-2c-p16-a1
date_utc=2026-12-31T01:42:31Z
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
workload: keys=250000 key_bytes=16 value_bytes=4096 ttl_seconds=3600 conns=150 pipeline=16 duration=30 warmup=10 runs=3 profile=hw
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
  load_average=2.60 6.11 8.28
  container scbench-client cpu=0.00% mem=256KiB / 7.667GiB
  container membership-commands cpu=0.00% mem=62.82MiB / 7.667GiB
  container lin-membership cpu=0.00% mem=547.5MiB / 7.667GiB
machine state at end:
  load_average=5.45 5.79 7.21
  container scbench-client cpu=0.00% mem=460KiB / 7.667GiB
  container membership-commands cpu=0.00% mem=62.82MiB / 7.667GiB
  container lin-membership cpu=0.00% mem=547.5MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.84 4.12 5.42 1/736 20
    swap_total_kb=1048572 swap_used_kb=471476 swap_pages_in_sample=0 (2 s)
      (471476 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7196356 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    container membership-commands (shardcoredb-dev, paused): not part of this harness, not touched
    container lin-membership (shardcoredb-dev, paused): not part of this harness, not touched
  warnings: 0
  waited 90s for the load average before this report
```
