# Baseline night-limit-1c-p16-a1

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 1-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 1,961,638 | 1,961,638 | ±0.5% (1.0%) | 1.111 | 2.415 | 3.919 | ±19.1% (38.2%) | 80 | 0.98 | 30% |
| shardcoredb-base | 0 | 1 | 1,960,868 | 1,960,868 | ±0.5% (1.0%) | 1.127 | 2.399 | 4.287 | ±1.1% (2.2%) | 80 | 0.99 | 30% |
| shardcoredb-features | 0 | 1 | 1,962,104 | 1,962,104 | ±0.8% (1.6%) | 1.111 | 2.415 | 3.983 | ±4.7% (9.4%) | 80 | 0.99 | 30% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 1,796,522 | 1,796,522 | ±0.7% (1.3%) | 1.175 | 2.623 | 4.127 | ±5.1% (10.2%) | 80 | 0.99 | 32% |
| shardcoredb-base | 0 | 1 | 1,802,718 | 1,802,718 | ±0.9% (1.8%) | 1.175 | 2.607 | 4.543 | ±8.0% (16.0%) | 80 | 0.99 | 31% |
| shardcoredb-features | 0 | 1 | 1,815,517 | 1,815,517 | ±0.6% (1.1%) | 1.167 | 2.591 | 3.487 | ±5.2% (10.4%) | 80 | 0.99 | 31% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 1,938,528 | 1,938,528 | ±1.3% (2.6%) | 1.111 | 2.431 | 3.663 | ±16.0% (32.1%) | 80 | 0.99 | 32% |
| shardcoredb-base | 0 | 1 | 1,955,092 | 1,955,092 | ±0.5% (0.9%) | 1.103 | 2.415 | 3.535 | ±27.6% (55.2%) | 80 | 0.99 | 32% |
| shardcoredb-features | 0 | 1 | 1,953,237 | 1,953,237 | ±0.3% (0.6%) | 1.103 | 2.415 | 3.983 | ±10.6% (21.1%) | 80 | 0.98 | 32% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 259,249 | 259,249 | ±0.9% (1.8%) | 9.663 | 14.335 | 41.471 | ±29.9% (59.9%) | 84 | 0.99 | 22% |
| shardcoredb-base | 0 | 1 | 262,342 | 262,342 | ±0.5% (1.0%) | 9.599 | 14.143 | 35.583 | ±17.6% (35.2%) | 84 | 0.99 | 22% |
| shardcoredb-features | 0 | 1 | 262,463 | 262,463 | ±0.6% (1.3%) | 9.599 | 14.591 | 28.415 | ±27.2% (54.3%) | 84 | 0.99 | 22% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 79.8 | 82 | ±0.2% (0.4%) | 1,700,586 |
| shardcoredb-base | 1.8 | 79.8 | 82 | ±0.1% (0.1%) | 1,776,127 |
| shardcoredb-features | 2.2 | 80.2 | 82 | ±0.3% (0.6%) | 1,711,269 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.39 | 0.59 | 10 | 9 |
| get | shardcoredb-base | 0.39 | 0.60 | 8 | 9 |
| get | shardcoredb-features | 0.39 | 0.60 | 10 | 6 |
| set | shardcoredb | 0.43 | 0.56 | 4 | 6 |
| set | shardcoredb-base | 0.43 | 0.56 | 5 | 6 |
| set | shardcoredb-features | 0.43 | 0.56 | 4 | 8 |
| mixed | shardcoredb | 0.40 | 0.59 | 5 | 8 |
| mixed | shardcoredb-base | 0.40 | 0.59 | 4 | 8 |
| mixed | shardcoredb-features | 0.40 | 0.59 | 4 | 6 |
| mget16 | shardcoredb | 0.84 | 0.15 | 4 | 6 |
| mget16 | shardcoredb-base | 0.84 | 0.15 | 4 | 6 |
| mget16 | shardcoredb-features | 0.84 | 0.15 | 3 | 8 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=night-limit-1c-p16-a1
date_utc=2026-12-30T23:37:24Z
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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=16 duration=30 warmup=10 runs=3 profile=hw
tests: get set mixed mget16 (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=1000000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base shardcoredb-features
source: 1993490024d2241070d9b28c09636785f77ac8ea
shardcoredb binaries (sha256): shardcoredb=992e2e53b5d799555cb910b7d0470aa7dec58ec54d0c75de2245a20eb6f8c728 shardcoredb-base=7036e4181b8bab39098d950126d88e069877b8215b317d3e7769ff4e91f2b136 shardcoredb-features=5f2bac0f907046a1e47d021216a686cf9ef5386a4c710cc498f6d79089907e3a
shardcoredb-base: ref=e86c67dc6eafa7c83d98deeb6c96a3a6e0147946 commit=e86c67dc6eafa7c83d98deeb6c96a3a6e0147946
shardcoredb-features: features=replication
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb-base:local sha256:b90a44d9795e1813f08c4867efd0feeed1e879440096fa46d274d36418cf9ac3
  scbench-shardcoredb-features:local sha256:ea7880417ecc0b53b26fe1f255e6fcd36a2aac0503965943834da8d752088d29
  scbench-shardcoredb:local sha256:3b9788268b57f502540c8c8aad7d7f662c4df93dd73adbf17ac1b76970390cf0
  scbench-tools:local sha256:c5fed232622bc1227394f67aaddc1ef4f32a71e6f00588d9ace5d8658b18baf7
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=3.82 5.90 8.29
  container scbench-client cpu=0.00% mem=264KiB / 7.667GiB
  container membership-commands cpu=0.00% mem=279.3MiB / 7.667GiB
  container lin-membership cpu=0.00% mem=870.1MiB / 7.667GiB
machine state at end:
  load_average=3.91 4.83 5.77
  container scbench-client cpu=0.00% mem=8.316MiB / 7.667GiB
  container membership-commands cpu=0.00% mem=279.3MiB / 7.667GiB
  container lin-membership cpu=0.00% mem=870.1MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.95 2.77 4.69 1/795 20
    swap_total_kb=1048572 swap_used_kb=472948 swap_pages_in_sample=0 (2 s)
      (472948 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=6949968 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0 (1 logical CPUs on 1 physical cores)
    client_cpus=1-7 (7 logical CPUs on 7 physical cores)
    numa: no node information (a single node, or not exposed)
    container membership-commands (shardcoredb-dev, paused): not part of this harness, not touched
    container lin-membership (shardcoredb-dev, paused): not part of this harness, not touched
  warnings: 0
  waited 75s for the load average before this report
```
