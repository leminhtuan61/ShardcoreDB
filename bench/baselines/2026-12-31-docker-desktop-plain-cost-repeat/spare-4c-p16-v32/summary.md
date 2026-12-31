# Baseline repeat-spare-4c-p16-v32

5 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 2,850,533 | 712,633 | ±1.6% (3.1%) | 0.783 | 1.743 | 4.479 | ±13.5% (27.0%) | 99 | 2.89 | 81% |
| shardcoredb-base | 0-3 | 4 | 2,761,909 | 690,477 | ±2.7% (5.4%) | 0.799 | 1.895 | 6.463 | ±21.2% (42.5%) | 99 | 2.78 | 80% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 2,526,600 | 631,650 | ±2.1% (4.3%) | 0.887 | 1.975 | 6.175 | ±15.5% (30.9%) | 100 | 2.69 | 81% |
| shardcoredb-base | 0-3 | 4 | 2,549,278 | 637,319 | ±2.9% (5.7%) | 0.887 | 1.951 | 4.895 | ±29.1% (58.1%) | 100 | 2.68 | 80% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 2,666,116 | 666,529 | ±1.1% (2.2%) | 0.847 | 1.863 | 5.855 | ±47.6% (95.3%) | 100 | 2.64 | 81% |
| shardcoredb-base | 0-3 | 4 | 2,650,520 | 662,630 | ±0.8% (1.5%) | 0.839 | 1.991 | 6.207 | ±24.6% (49.1%) | 100 | 2.69 | 81% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 490,790 | 122,698 | ±1.0% (1.9%) | 4.639 | 10.111 | 22.399 | ±32.7% (65.4%) | 132 | 3.35 | 80% |
| shardcoredb-base | 0-3 | 4 | 493,989 | 123,497 | ±1.7% (3.4%) | 4.671 | 10.175 | 20.863 | ±33.3% (66.5%) | 163 | 3.36 | 80% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 97.5 | 100 | ±0.4% (0.8%) | 2,344,481 |
| shardcoredb-base | 1.8 | 97.5 | 101 | ±0.4% (0.7%) | 2,301,013 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 1.48 | 1.42 | 16,021 | 63 |
| get | shardcoredb-base | 1.49 | 1.40 | 16,381 | 56 |
| set | shardcoredb | 1.41 | 1.31 | 16,066 | 56 |
| set | shardcoredb-base | 1.47 | 1.15 | 16,168 | 52 |
| mixed | shardcoredb | 1.31 | 1.18 | 17,756 | 56 |
| mixed | shardcoredb-base | 1.38 | 1.31 | 16,754 | 57 |
| mget16 | shardcoredb | 2.97 | 0.38 | 3,073 | 76 |
| mget16 | shardcoredb-base | 2.97 | 0.39 | 3,025 | 88 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 82% of its cores - the row measures the client, not the server.
- shardcoredb/get: 2 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get: memtier used 82% of its cores - the row measures the client, not the server.
- shardcoredb-base/get: 1 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/set: memtier used 82% of its cores - the row measures the client, not the server.
- shardcoredb-base/set: memtier used 82% of its cores - the row measures the client, not the server.
- shardcoredb-base/set: 2 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed: memtier used 81% of its cores - the row measures the client, not the server.
- shardcoredb/mixed: 3 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mixed: memtier used 82% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed: 2 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mget16: memtier used 80% of its cores - the row measures the client, not the server.
- shardcoredb-base/mget16: memtier used 80% of its cores - the row measures the client, not the server.
- shardcoredb-base/mget16: 1 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=repeat-spare-4c-p16-v32
date_utc=2026-12-31T15:50:57Z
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
  load_average=7.05 10.36 13.59
  container scbench-client cpu=0.00% mem=264KiB / 7.667GiB
  container scdb-spare-dev cpu=0.00% mem=953.1MiB / 7.667GiB
  container leader-stall cpu=0.00% mem=1.523GiB / 7.667GiB
machine state at end:
  load_average=8.71 9.12 9.96
  container scbench-client cpu=0.00% mem=8.375MiB / 7.667GiB
  container scdb-spare-dev cpu=0.00% mem=953.1MiB / 7.667GiB
  container leader-stall cpu=0.00% mem=1.523GiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.36 4.12 5.99 1/736 20
    swap_total_kb=1048572 swap_used_kb=466428 swap_pages_in_sample=0 (2 s)
      (466428 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7136872 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-3 (4 logical CPUs on 4 physical cores)
    client_cpus=4-7 (4 logical CPUs on 4 physical cores)
    numa: no node information (a single node, or not exposed)
    container scdb-xshard-dev (shardcoredb-dev, exited): not part of this harness, not touched
    container scdb-spare-dev (shardcoredb-dev, paused): not part of this harness, not touched
    container leader-stall (shardcoredb-dev, paused): not part of this harness, not touched
    container lin-membership (shardcoredb-dev, exited): not part of this harness, not touched
  warnings: 0
```
