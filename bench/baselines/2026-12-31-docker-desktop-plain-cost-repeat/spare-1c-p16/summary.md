# Baseline repeat-spare-1c-p16

5 run(s); key 16B, value 4096B, 250,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 1-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 407,363 | 407,363 | ±2.7% (5.4%) | 5.087 | 16.767 | 75.775 | ±39.8% (79.6%) | 1032 | 0.98 | 26% |
| shardcoredb-base | 0 | 1 | 409,415 | 409,415 | ±3.5% (7.1%) | 5.087 | 16.895 | 79.871 | ±20.3% (40.7%) | 1018 | 0.98 | 26% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 287,226 | 287,226 | ±4.0% (8.1%) | 7.583 | 18.815 | 73.727 | ±31.8% (63.7%) | 1033 | 0.98 | 16% |
| shardcoredb-base | 0 | 1 | 291,109 | 291,109 | ±2.6% (5.1%) | 7.583 | 18.047 | 86.015 | ±18.1% (36.1%) | 1018 | 0.98 | 16% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 425,465 | 425,465 | ±6.0% (11.9%) | 5.023 | 15.231 | 68.095 | ±36.5% (73.1%) | 1041 | 0.98 | 24% |
| shardcoredb-base | 0 | 1 | 422,324 | 422,324 | ±6.7% (13.4%) | 4.991 | 16.127 | 67.583 | ±12.4% (24.8%) | 1018 | 0.98 | 24% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 16,675 | 16,675 | ±8.6% (17.2%) | 127.487 | 376.831 | 741.375 | ±22.9% (45.8%) | 1046 | 0.98 | 8% |
| shardcoredb-base | 0 | 1 | 16,360 | 16,360 | ±4.6% (9.2%) | 135.167 | 350.207 | 598.015 | ±29.0% (58.1%) | 1018 | 0.96 | 7% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 1016.5 | 4256 | ±0.1% (0.1%) | 131,894 |
| shardcoredb-base | 1.8 | 1017.6 | 4261 | ±0.0% (0.1%) | 141,968 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.42 | 0.57 | 2 | 16 |
| get | shardcoredb-base | 0.42 | 0.56 | 1 | 18 |
| set | shardcoredb | 0.40 | 0.59 | 2 | 17 |
| set | shardcoredb-base | 0.40 | 0.59 | 2 | 17 |
| mixed | shardcoredb | 0.44 | 0.54 | 2 | 17 |
| mixed | shardcoredb-base | 0.44 | 0.54 | 2 | 17 |
| mget16 | shardcoredb | 0.48 | 0.50 | 2 | 27 |
| mget16 | shardcoredb-base | 0.46 | 0.51 | 3 | 27 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: 2 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=repeat-spare-1c-p16
date_utc=2026-12-31T19:20:31Z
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
server_cpus=0 client_cpus=1-7 single_cpu(redis-1t)=0
threads: redis-1t_io=1 redis_io=2 valkey_io=1 valkey_io_sweep=off valkey-cluster_nodes=1 dragonfly=1 shardcoredb=1 kevy=1 memtier=6
workload: keys=250000 key_bytes=16 value_bytes=4096 ttl_seconds=3600 conns=150 pipeline=16 duration=30 warmup=10 runs=5 profile=hw
tests: get set mixed mget16 (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=250000 churn_requests=4)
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
  load_average=4.23 6.74 9.75
  container scbench-client cpu=0.00% mem=252KiB / 7.667GiB
  container scdb-dtypes-dev cpu=0.00% mem=17.6MiB / 7.667GiB
  container leader-stall cpu=0.00% mem=579MiB / 7.667GiB
  container scdb-spare-dev cpu=0.00% mem=597.9MiB / 7.667GiB
machine state at end:
  load_average=7.04 6.93 7.34
  container scbench-client cpu=0.00% mem=556KiB / 7.667GiB
  container scdb-dtypes-dev cpu=0.00% mem=17.6MiB / 7.667GiB
  container leader-stall cpu=0.00% mem=579MiB / 7.667GiB
  container scdb-spare-dev cpu=0.00% mem=597.9MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.95 3.11 3.93 1/780 20
    swap_total_kb=1048572 swap_used_kb=462964 swap_pages_in_sample=0 (2 s)
      (462964 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=6896588 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0 (1 logical CPUs on 1 physical cores)
    client_cpus=1-7 (7 logical CPUs on 7 physical cores)
    numa: no node information (a single node, or not exposed)
    container scdb-dtypes-dev (shardcoredb-dev, paused): not part of this harness, not touched
    container leader-stall (shardcoredb-dev, paused): not part of this harness, not touched
    container scdb-xshard-dev (shardcoredb-dev, exited): not part of this harness, not touched
    container scdb-spare-dev (shardcoredb-dev, paused): not part of this harness, not touched
    container lin-membership (shardcoredb-dev, exited): not part of this harness, not touched
  warnings: 0
  waited 60s for the load average before this report
```
