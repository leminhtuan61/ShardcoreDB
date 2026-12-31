# Baseline repeat-spare-2c-p16-v32

5 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 2,201,920 | 1,100,960 | ±13.2% (26.4%) | 0.983 | 2.847 | 11.519 | ±57.6% (115.1%) | 92 | 1.73 | 46% |
| shardcoredb-base | 0-1 | 2 | 2,054,594 | 1,027,297 | ±10.0% (19.9%) | 1.023 | 3.343 | 16.767 | ±61.0% (122.1%) | 97 | 1.71 | 46% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 2,045,200 | 1,022,600 | ±10.1% (20.2%) | 1.063 | 2.847 | 14.271 | ±34.8% (69.6%) | 92 | 1.75 | 47% |
| shardcoredb-base | 0-1 | 2 | 2,014,763 | 1,007,382 | ±6.7% (13.4%) | 1.079 | 3.039 | 14.655 | ±54.9% (109.8%) | 98 | 1.73 | 49% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 2,172,114 | 1,086,057 | ±6.2% (12.5%) | 1.007 | 2.767 | 11.199 | ±25.7% (51.5%) | 92 | 1.73 | 49% |
| shardcoredb-base | 0-1 | 2 | 2,145,948 | 1,072,974 | ±9.7% (19.4%) | 1.007 | 2.815 | 10.751 | ±56.7% (113.4%) | 98 | 1.73 | 47% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 233,754 | 116,877 | ±8.5% (17.0%) | 9.791 | 26.239 | 121.855 | ±26.4% (52.8%) | 104 | 1.64 | 29% |
| shardcoredb-base | 0-1 | 2 | 248,240 | 124,120 | ±16.4% (32.8%) | 9.471 | 21.247 | 90.623 | ±49.8% (99.6%) | 151 | 1.64 | 30% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 89.8 | 92 | ±0.6% (1.3%) | 1,777,579 |
| shardcoredb-base | 1.8 | 90.8 | 93 | ±0.9% (1.8%) | 1,830,832 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.84 | 0.88 | 2,315 | 21 |
| get | shardcoredb-base | 0.82 | 0.88 | 2,136 | 19 |
| set | shardcoredb | 0.89 | 0.84 | 2,051 | 20 |
| set | shardcoredb-base | 0.88 | 0.85 | 2,032 | 19 |
| mixed | shardcoredb | 0.86 | 0.86 | 2,262 | 18 |
| mixed | shardcoredb-base | 0.83 | 0.88 | 2,222 | 18 |
| mget16 | shardcoredb | 1.40 | 0.23 | 415 | 18 |
| mget16 | shardcoredb-base | 1.43 | 0.22 | 322 | 22 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: 2 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get: 1 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/set: 2 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed: 2 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mixed: 1 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=repeat-spare-2c-p16-v32
date_utc=2026-12-31T17:27:03Z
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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=16 duration=30 warmup=10 runs=5 profile=hw
tests: get set mixed mget16 (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=1000000 churn_requests=4)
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
  load_average=6.30 9.51 10.27
  container scbench-client cpu=0.00% mem=252KiB / 7.667GiB
  container leader-stall cpu=0.00% mem=464.3MiB / 7.667GiB
  container scdb-spare-dev cpu=0.00% mem=598.4MiB / 7.667GiB
machine state at end:
  load_average=7.20 8.35 9.79
  container scbench-client cpu=0.00% mem=556KiB / 7.667GiB
  container leader-stall cpu=0.00% mem=464.3MiB / 7.667GiB
  container scdb-spare-dev cpu=0.00% mem=600.8MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.90 4.19 5.32 1/778 20
    swap_total_kb=1048572 swap_used_kb=470900 swap_pages_in_sample=0 (2 s)
      (470900 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7045264 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    container leader-stall (shardcoredb-dev, paused): not part of this harness, not touched
    container scdb-xshard-dev (shardcoredb-dev, exited): not part of this harness, not touched
    container scdb-spare-dev (shardcoredb-dev, paused): not part of this harness, not touched
    container lin-membership (shardcoredb-dev, exited): not part of this harness, not touched
  warnings: 0
  waited 30s for the load average before this report
```
