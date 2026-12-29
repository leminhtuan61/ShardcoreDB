# Baseline io-2c-p1

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 323,977 | 161,988 | ±13.1% (26.3%) | 0.439 | 1.343 | 3.567 | ±83.5% (167.0%) | 85 | 1.91 | 72% |
| shardcoredb-base | 0-1 | 2 | 326,961 | 163,481 | ±2.6% (5.2%) | 0.439 | 1.255 | 3.071 | ±27.8% (55.5%) | 85 | 1.93 | 72% |
| valkey-io2 | 0-1 | 2 | 129,478 | 64,739 | ±7.8% (15.5%) | 1.015 | 3.023 | 15.167 | ±50.2% (100.4%) | 129 | 1.98 | 28% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 317,241 | 158,621 | ±4.6% (9.3%) | 0.447 | 1.463 | 4.063 | ±36.6% (73.2%) | 85 | 1.88 | 71% |
| shardcoredb-base | 0-1 | 2 | 323,003 | 161,502 | ±1.1% (2.2%) | 0.447 | 1.247 | 3.247 | ±6.9% (13.8%) | 85 | 1.93 | 73% |
| valkey-io2 | 0-1 | 2 | 134,410 | 67,205 | ±9.9% (19.8%) | 1.023 | 2.831 | 10.175 | ±84.1% (168.2%) | 129 | 1.97 | 28% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 313,198 | 156,599 | ±5.5% (10.9%) | 0.447 | 1.535 | 3.695 | ±35.2% (70.5%) | 85 | 1.87 | 72% |
| shardcoredb-base | 0-1 | 2 | 305,496 | 152,748 | ±5.3% (10.6%) | 0.447 | 1.647 | 4.735 | ±41.5% (83.1%) | 85 | 1.89 | 70% |
| valkey-io2 | 0-1 | 2 | 141,835 | 70,917 | ±1.7% (3.4%) | 0.983 | 2.303 | 11.007 | ±34.6% (69.2%) | 129 | 1.98 | 27% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 85.2 | 87 | ±0.4% (0.7%) | 334,122 |
| shardcoredb-base | 1.8 | 85.2 | 87 | ±0.4% (0.7%) | 322,204 |
| valkey-io2 | 12.4 | 130.6 | 124 | ±0.3% (0.5%) | 130,418 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.28 | 1.61 | 380 | 15 |
| get | shardcoredb-base | 0.25 | 1.68 | 254 | 12 |
| get | valkey-io2 | 0.96 | 1.02 | 8 | 9 |
| set | shardcoredb | 0.29 | 1.55 | 431 | 14 |
| set | shardcoredb-base | 0.25 | 1.67 | 270 | 18 |
| set | valkey-io2 | 0.99 | 0.97 | 18 | 19 |
| mixed | shardcoredb | 0.24 | 1.63 | 522 | 11 |
| mixed | shardcoredb-base | 0.25 | 1.64 | 360 | 11 |
| mixed | valkey-io2 | 0.97 | 1.01 | 12 | 14 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 72% of its cores - the row measures the client, not the server.
- shardcoredb/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get: memtier used 73% of its cores - the row measures the client, not the server.
- shardcoredb-base/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io2/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/set: memtier used 73% of its cores - the row measures the client, not the server.
- shardcoredb/set: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/set: memtier used 75% of its cores - the row measures the client, not the server.
- shardcoredb-base/set: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io2/set: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed: memtier used 73% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed: memtier used 73% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed: 3 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io2/mixed: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=io-2c-p1
date_utc=2026-12-28T14:44:19Z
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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=1 duration=30 warmup=10 runs=3 profile=hw
tests: get set mixed (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base valkey-io2
source: dced11c003dec47810946d369ad49d2df7137b53
shardcoredb-base: ref=main commit=c56622c4d740ce0bb449d3e1b9dae3a515e48e1d
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb-base:local sha256:868aa9d14372e0519c009670d514330e432e3bd4ec64f9d8957bb53872b9c52d
  scbench-shardcoredb:local sha256:fe50ab52793371b0b57695541b85143c8136db1ef1fee253723f7ccdf342c6bd
  scbench-tools:local sha256:c5fed232622bc1227394f67aaddc1ef4f32a71e6f00588d9ace5d8658b18baf7
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=5.10 6.48 7.57
  container scbench-client cpu=0.00% mem=256KiB / 7.667GiB
machine state at end:
  load_average=8.45 10.79 10.06
  container scbench-client cpu=0.00% mem=880KiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.98 1.84 2.62 1/661 20
    swap_total_kb=1048572 swap_used_kb=295392 swap_pages_in_sample=0 (2 s)
      (295392 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7247356 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    container scdb-dev-perf-io (shardcoredb-dev, exited): not part of this harness, not touched
  warnings: 0
```
