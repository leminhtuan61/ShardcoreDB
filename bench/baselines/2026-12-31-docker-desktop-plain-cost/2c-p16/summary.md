# Baseline night-limit-2c-p16-a1

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 2,593,965 | 1,296,982 | ±0.8% (1.7%) | 0.887 | 1.647 | 3.023 | ±10.0% (19.9%) | 95 | 1.79 | 56% |
| shardcoredb-base | 0-1 | 2 | 2,597,440 | 1,298,720 | ±1.0% (2.0%) | 0.887 | 1.679 | 3.279 | ±24.0% (47.9%) | 94 | 1.79 | 55% |
| shardcoredb-features | 0-1 | 2 | 2,574,489 | 1,287,244 | ±0.5% (1.0%) | 0.887 | 1.647 | 3.455 | ±1.8% (3.7%) | 93 | 1.79 | 56% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 2,403,294 | 1,201,647 | ±0.6% (1.3%) | 0.959 | 1.767 | 3.711 | ±5.4% (10.8%) | 96 | 1.78 | 58% |
| shardcoredb-base | 0-1 | 2 | 2,410,651 | 1,205,325 | ±1.0% (1.9%) | 0.959 | 1.703 | 3.087 | ±13.0% (26.0%) | 95 | 1.79 | 57% |
| shardcoredb-features | 0-1 | 2 | 2,387,133 | 1,193,567 | ±0.8% (1.6%) | 0.967 | 1.767 | 3.439 | ±2.8% (5.6%) | 95 | 1.80 | 57% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 2,543,711 | 1,271,855 | ±0.7% (1.5%) | 0.903 | 1.687 | 3.615 | ±9.8% (19.6%) | 97 | 1.79 | 59% |
| shardcoredb-base | 0-1 | 2 | 2,561,616 | 1,280,808 | ±0.5% (1.1%) | 0.895 | 1.639 | 3.215 | ±1.8% (3.5%) | 95 | 1.79 | 58% |
| shardcoredb-features | 0-1 | 2 | 2,563,468 | 1,281,734 | ±0.3% (0.7%) | 0.895 | 1.639 | 3.039 | ±6.6% (13.2%) | 95 | 1.79 | 58% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 298,056 | 149,028 | ±1.5% (2.9%) | 8.255 | 14.143 | 25.983 | ±10.2% (20.3%) | 151 | 1.66 | 33% |
| shardcoredb-base | 0-1 | 2 | 303,733 | 151,867 | ±1.2% (2.5%) | 8.095 | 13.631 | 26.751 | ±26.0% (52.0%) | 150 | 1.68 | 33% |
| shardcoredb-features | 0-1 | 2 | 299,971 | 149,985 | ±0.3% (0.6%) | 8.127 | 14.143 | 39.679 | ±32.2% (64.3%) | 150 | 1.67 | 33% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 90.8 | 93 | ±0.4% (0.8%) | 1,963,878 |
| shardcoredb-base | 1.8 | 90.6 | 93 | ±0.2% (0.5%) | 2,123,492 |
| shardcoredb-features | 2.2 | 90.6 | 93 | ±0.3% (0.6%) | 2,117,153 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.84 | 0.95 | 2,420 | 10 |
| get | shardcoredb-base | 0.81 | 0.97 | 2,405 | 9 |
| get | shardcoredb-features | 0.83 | 0.97 | 2,339 | 9 |
| set | shardcoredb | 0.87 | 0.91 | 2,160 | 10 |
| set | shardcoredb-base | 0.87 | 0.92 | 2,110 | 10 |
| set | shardcoredb-features | 0.87 | 0.93 | 2,133 | 12 |
| mixed | shardcoredb | 0.84 | 0.94 | 2,344 | 11 |
| mixed | shardcoredb-base | 0.85 | 0.94 | 2,306 | 9 |
| mixed | shardcoredb-features | 0.84 | 0.93 | 2,300 | 8 |
| mget16 | shardcoredb | 1.45 | 0.22 | 444 | 10 |
| mget16 | shardcoredb-base | 1.46 | 0.21 | 424 | 12 |
| mget16 | shardcoredb-features | 1.45 | 0.22 | 449 | 12 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-features/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-features/set: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mixed: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=night-limit-2c-p16-a1
date_utc=2026-12-30T23:58:58Z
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
  load_average=4.52 4.95 5.76
  container scbench-client cpu=0.00% mem=252KiB / 7.667GiB
  container membership-commands cpu=0.00% mem=279.3MiB / 7.667GiB
  container lin-membership cpu=0.00% mem=870.1MiB / 7.667GiB
machine state at end:
  load_average=6.65 6.68 6.57
  container scbench-client cpu=0.00% mem=532KiB / 7.667GiB
  container membership-commands cpu=0.00% mem=279.3MiB / 7.667GiB
  container lin-membership cpu=0.00% mem=870.1MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.79 1.85 2.75 1/766 20
    swap_total_kb=1048572 swap_used_kb=472180 swap_pages_in_sample=0 (2 s)
      (472180 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=6944672 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    container membership-commands (shardcoredb-dev, paused): not part of this harness, not touched
    container lin-membership (shardcoredb-dev, paused): not part of this harness, not touched
  warnings: 0
  waited 30s for the load average before this report
```
