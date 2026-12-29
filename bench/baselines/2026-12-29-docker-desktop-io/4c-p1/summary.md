# Baseline io-4c-p1

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 364,578 | 91,144 | ±0.2% (0.3%) | 0.319 | 1.615 | 2.767 | ±4.9% (9.8%) | 94 | 3.35 | 93% |
| shardcoredb-base | 0-3 | 4 | 361,646 | 90,412 | ±1.2% (2.4%) | 0.327 | 1.623 | 2.991 | ±8.0% (16.0%) | 94 | 3.39 | 93% |
| valkey-io3 | 0-3 | 3 | 282,166 | 70,542 | ±1.0% (2.0%) | 0.519 | 1.007 | 2.959 | ±6.7% (13.5%) | 129 | 2.99 | 76% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 356,491 | 89,123 | ±0.5% (1.0%) | 0.335 | 1.623 | 2.799 | ±4.8% (9.5%) | 94 | 3.35 | 94% |
| shardcoredb-base | 0-3 | 4 | 354,479 | 88,620 | ±1.9% (3.7%) | 0.335 | 1.639 | 2.847 | ±14.0% (27.9%) | 94 | 3.34 | 94% |
| valkey-io3 | 0-3 | 3 | 278,237 | 69,559 | ±0.6% (1.3%) | 0.527 | 0.967 | 2.639 | ±10.1% (20.1%) | 129 | 2.98 | 76% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 359,798 | 89,950 | ±0.7% (1.4%) | 0.327 | 1.615 | 2.719 | ±2.0% (4.1%) | 94 | 3.31 | 94% |
| shardcoredb-base | 0-3 | 4 | 355,165 | 88,791 | ±0.2% (0.4%) | 0.335 | 1.615 | 2.767 | ±3.4% (6.9%) | 94 | 3.34 | 93% |
| valkey-io3 | 0-3 | 3 | 282,457 | 70,614 | ±0.2% (0.5%) | 0.519 | 0.919 | 2.607 | ±2.4% (4.9%) | 129 | 2.99 | 76% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 93.6 | 96 | ±0.0% (0.0%) | 346,126 |
| shardcoredb-base | 1.8 | 93.6 | 96 | ±0.2% (0.3%) | 352,640 |
| valkey-io3 | 12.6 | 131.5 | 125 | ±0.1% (0.3%) | 259,110 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.56 | 2.78 | 17,864 | 65 |
| get | shardcoredb-base | 0.58 | 2.81 | 16,980 | 52 |
| get | valkey-io3 | 1.21 | 1.77 | 23 | 28 |
| set | shardcoredb | 0.58 | 2.62 | 17,700 | 78 |
| set | shardcoredb-base | 0.59 | 2.70 | 17,113 | 74 |
| set | valkey-io3 | 1.23 | 1.75 | 28 | 30 |
| mixed | shardcoredb | 0.56 | 2.61 | 18,851 | 61 |
| mixed | shardcoredb-base | 0.56 | 2.59 | 17,152 | 58 |
| mixed | valkey-io3 | 1.21 | 1.78 | 23 | 15 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 94% of its cores - the row measures the client, not the server.
- shardcoredb/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get: memtier used 93% of its cores - the row measures the client, not the server.
- shardcoredb-base/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/get: memtier used 77% of its cores - the row measures the client, not the server.
- valkey-io3/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/set: memtier used 94% of its cores - the row measures the client, not the server.
- shardcoredb-base/set: memtier used 94% of its cores - the row measures the client, not the server.
- shardcoredb-base/set: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/set: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb/mixed: memtier used 94% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed: memtier used 94% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/mixed: memtier used 76% of its cores - the row measures the client, not the server.
- valkey-io3/mixed: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=io-4c-p1
date_utc=2026-12-29T03:27:30Z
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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=1 duration=30 warmup=10 runs=3 profile=hw
tests: get set mixed (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=1000000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base valkey-io3
source: d848ff23bb963aedc16e95c538b43efc2ff31fee
shardcoredb binaries (sha256): shardcoredb=279320503d4a1f703b6744becd63e89729af742013e8f91969d33b2a8afab4cf shardcoredb-base=e798f4126597791eb7ee0ed6e9c49b93a8b29aa003026d608a8d477f638432e1
shardcoredb-base: ref=c471d1c commit=c471d1cc57299b67138ef1586879193d4c218a24
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb-base:local sha256:749ae0f1e6538b0315327268c91614e0f046755dd57cda656b6c131bbb979949
  scbench-shardcoredb:local sha256:2cc0087421bc5664f2ad2b52cfb4b2ce1c4a6f9b4e2086c6be19a4095b727167
  scbench-tools:local sha256:c5fed232622bc1227394f67aaddc1ef4f32a71e6f00588d9ace5d8658b18baf7
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=4.06 11.81 11.62
  container scbench-client cpu=0.00% mem=960KiB / 7.667GiB
machine state at end:
  load_average=8.40 9.73 10.35
  container scbench-client cpu=0.00% mem=2.914MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.87 2.21 3.52 1/669 20
    swap_total_kb=1048572 swap_used_kb=314336 swap_pages_in_sample=0 (2 s)
      (314336 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7214460 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-3 (4 logical CPUs on 4 physical cores)
    client_cpus=4-7 (4 logical CPUs on 4 physical cores)
    numa: no node information (a single node, or not exposed)
    container scdb-dev-perf-io (44f7b8b8439d, exited): not part of this harness, not touched
  warnings: 0
  waited 60s for the load average before this report
```
