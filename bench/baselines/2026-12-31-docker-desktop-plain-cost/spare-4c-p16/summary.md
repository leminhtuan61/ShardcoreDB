# Baseline night-spare-4c-p16-a1

3 run(s); key 16B, value 4096B, 250,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 506,366 | 126,591 | ±6.4% (12.7%) | 4.319 | 14.335 | 34.303 | ±43.5% (87.0%) | 1120 | 3.02 | 68% |
| shardcoredb-base | 0-3 | 4 | 636,158 | 159,040 | ±4.5% (9.0%) | 3.583 | 9.151 | 24.703 | ±9.0% (18.0%) | 1167 | 3.34 | 85% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 571,908 | 142,977 | ±9.4% (18.8%) | 3.839 | 12.415 | 29.439 | ±26.1% (52.2%) | 1118 | 3.21 | 63% |
| shardcoredb-base | 0-3 | 4 | 644,245 | 161,061 | ±8.3% (16.7%) | 3.519 | 8.895 | 22.527 | ±62.2% (124.4%) | 1173 | 3.42 | 69% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 27,295 | 6,824 | ±16.6% (33.1%) | 81.407 | 248.831 | 325.631 | ±46.8% (93.6%) | 1172 | 2.80 | 28% |
| shardcoredb-base | 0-3 | 4 | 28,838 | 7,210 | ±14.3% (28.6%) | 82.943 | 144.383 | 205.823 | ±24.2% (48.5%) | 1184 | 2.78 | 27% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 24,630 | 6,158 | ±40.9% (81.9%) | 90.111 | 225.279 | 436.223 | ±49.7% (99.3%) | 2086 | 3.71 | 51% |
| shardcoredb-base | 0-3 | 4 | 31,696 | 7,924 | ±15.2% (30.3%) | 70.655 | 173.055 | 266.239 | ±19.9% (39.8%) | 2085 | 3.67 | 54% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 1078.0 | 4514 | ±0.1% (0.2%) | 166,461 |
| shardcoredb-base | 1.8 | 1104.3 | 4625 | ±0.3% (0.5%) | 207,150 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 1.48 | 1.51 | 10,805 | 110 |
| get | shardcoredb-base | 1.77 | 1.58 | 7,065 | 107 |
| set | shardcoredb | 1.45 | 1.83 | 4,127 | 99 |
| set | shardcoredb-base | 1.44 | 2.00 | 3,873 | 100 |
| mget16 | shardcoredb | 1.36 | 1.53 | 2,447 | 20 |
| mget16 | shardcoredb-base | 1.32 | 1.46 | 2,267 | 23 |
| mset16 | shardcoredb | 1.98 | 1.66 | 521 | 76 |
| mset16 | shardcoredb-base | 1.82 | 1.90 | 679 | 72 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb-base/get: memtier used 86% of its cores - the row measures the client, not the server.
- shardcoredb-base/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/set: memtier used 70% of its cores - the row measures the client, not the server.
- shardcoredb-base/set: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=night-spare-4c-p16-a1
date_utc=2026-12-31T01:26:15Z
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
  load_average=3.24 7.09 9.78
  container scbench-client cpu=0.00% mem=260KiB / 7.667GiB
  container membership-commands cpu=0.00% mem=63.06MiB / 7.667GiB
  container leader-stall cpu=0.00% mem=1.068GiB / 7.667GiB
  container lin-membership cpu=0.00% mem=548.6MiB / 7.667GiB
machine state at end:
  load_average=7.81 8.43 9.34
  container scbench-client cpu=0.00% mem=8.355MiB / 7.667GiB
  container membership-commands cpu=0.00% mem=62.81MiB / 7.667GiB
  container lin-membership cpu=0.00% mem=547.5MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.93 4.87 6.08 1/882 20
    swap_total_kb=1048572 swap_used_kb=471476 swap_pages_in_sample=0 (2 s)
      (471476 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7149840 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-3 (4 logical CPUs on 4 physical cores)
    client_cpus=4-7 (4 logical CPUs on 4 physical cores)
    numa: no node information (a single node, or not exposed)
    container membership-commands (shardcoredb-dev, paused): not part of this harness, not touched
    container leader-stall (shardcoredb-dev, paused): not part of this harness, not touched
    container lin-membership (shardcoredb-dev, paused): not part of this harness, not touched
  warnings: 0
  waited 75s for the load average before this report
```
