# Baseline repeat-spare-2c-p16-again

5 run(s); key 16B, value 4096B, 250,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 340,045 | 170,022 | ±10.9% (21.8%) | 6.367 | 18.047 | 83.967 | ±15.7% (31.4%) | 1072 | 1.66 | 35% |
| shardcoredb-base | 0-1 | 2 | 344,610 | 172,305 | ±19.6% (39.2%) | 6.495 | 18.303 | 94.719 | ±33.4% (66.7%) | 1079 | 1.67 | 34% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 356,232 | 178,116 | ±10.9% (21.9%) | 6.111 | 20.479 | 77.311 | ±44.8% (89.5%) | 1072 | 1.79 | 29% |
| shardcoredb-base | 0-1 | 2 | 355,044 | 177,522 | ±20.7% (41.5%) | 6.367 | 17.663 | 81.407 | ±69.2% (138.5%) | 1078 | 1.76 | 29% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 353,847 | 176,924 | ±8.6% (17.3%) | 6.207 | 19.967 | 82.431 | ±17.5% (35.0%) | 1073 | 1.69 | 34% |
| shardcoredb-base | 0-1 | 2 | 325,950 | 162,975 | ±21.3% (42.7%) | 6.623 | 22.527 | 98.815 | ±61.6% (123.2%) | 1083 | 1.66 | 31% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 13,497 | 6,748 | ±36.5% (73.0%) | 157.695 | 708.607 | 1318.911 | ±35.6% (71.2%) | 1100 | 1.37 | 9% |
| shardcoredb-base | 0-1 | 2 | 12,318 | 6,159 | ±40.8% (81.5%) | 164.863 | 610.303 | 995.327 | ±42.9% (85.7%) | 1111 | 1.34 | 9% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 17,032 | 8,516 | ±48.2% (96.4%) | 131.071 | 403.455 | 712.703 | ±103.6% (207.2%) | 2036 | 1.91 | 23% |
| shardcoredb-base | 0-1 | 2 | 16,403 | 8,201 | ±18.4% (36.7%) | 128.511 | 573.439 | 868.351 | ±33.0% (65.9%) | 2037 | 1.94 | 23% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 1039.6 | 4353 | ±0.1% (0.2%) | 123,641 |
| shardcoredb-base | 1.6 | 1038.9 | 4350 | ±0.3% (0.7%) | 146,393 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.74 | 0.91 | 1,135 | 54 |
| get | shardcoredb-base | 0.74 | 0.92 | 1,122 | 53 |
| set | shardcoredb | 0.76 | 1.03 | 357 | 54 |
| set | shardcoredb-base | 0.79 | 1.01 | 385 | 49 |
| mixed | shardcoredb | 0.80 | 0.86 | 964 | 52 |
| mixed | shardcoredb-base | 0.78 | 0.85 | 891 | 50 |
| mget16 | shardcoredb | 0.67 | 0.67 | 187 | 44 |
| mget16 | shardcoredb-base | 0.67 | 0.66 | 206 | 48 |
| mset16 | shardcoredb | 1.11 | 0.80 | 44 | 62 |
| mset16 | shardcoredb-base | 1.11 | 0.81 | 40 | 62 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/set: 2 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/set: 2 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=repeat-spare-2c-p16-again
date_utc=2026-12-31T21:39:22Z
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
  scbench-shardcoredb-base:local sha256:aab7d0a4ea44dab778b1d4f807c6b106106f0cfbf5a35367984ee77f37a68718
  scbench-shardcoredb:local sha256:5016de3340ad73989c4ed86c14f8ee0933e2e4305a5a9e9029e916167fbf363b
  scbench-tools:local sha256:c5b6da6b2fbe3c659e356c8f1fa537f46cd0bee77a63266d5a4663aa0374c100
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=4.87 11.24 13.11
  container scbench-client cpu=0.00% mem=280KiB / 7.667GiB
  container scdb-evict-dev cpu=0.00% mem=205.4MiB / 7.667GiB
  container scdb-dtypes-dev cpu=0.00% mem=328.7MiB / 7.667GiB
  container leader-stall cpu=0.00% mem=504.6MiB / 7.667GiB
  container scdb-spare-dev cpu=0.00% mem=877.3MiB / 7.667GiB
machine state at end:
  load_average=8.44 9.49 9.95
  container scbench-client cpu=0.00% mem=3.617MiB / 7.667GiB
  container scdb-evict-dev cpu=0.00% mem=191.7MiB / 7.667GiB
  container scdb-dtypes-dev cpu=0.00% mem=300.5MiB / 7.667GiB
  container leader-stall cpu=0.00% mem=498.5MiB / 7.667GiB
  container scdb-spare-dev cpu=0.00% mem=809.8MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.74 4.92 6.76 1/862 20
    swap_total_kb=1048572 swap_used_kb=458740 swap_pages_in_sample=0 (2 s)
      (458740 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=6564412 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    container scdb-evict-dev (shardcoredb-dev, paused): not part of this harness, not touched
    container scdb-dtypes-dev (shardcoredb-dev, paused): not part of this harness, not touched
    container leader-stall (shardcoredb-dev, paused): not part of this harness, not touched
    container scdb-xshard-dev (shardcoredb-dev, exited): not part of this harness, not touched
    container scdb-spare-dev (shardcoredb-dev, paused): not part of this harness, not touched
    container lin-membership (shardcoredb-dev, exited): not part of this harness, not touched
  warnings: 0
  waited 60s for the load average before this report
```
