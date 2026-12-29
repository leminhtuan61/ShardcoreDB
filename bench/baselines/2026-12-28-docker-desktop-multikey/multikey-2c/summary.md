# Baseline multikey-2c

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 337,895 | 168,947 | ±0.4% (0.9%) | 0.431 | 0.975 | 1.807 | ±4.1% (8.2%) | 85 | 1.96 | 77% |
| valkey-io2 | 0-1 | 2 | 151,595 | 75,797 | ±1.8% (3.5%) | 0.983 | 1.455 | 4.095 | ±32.2% (64.3%) | 129 | 1.98 | 27% |

## del1

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 322,474 | 161,237 | ±2.8% (5.7%) | 0.447 | 1.119 | 2.223 | ±18.4% (36.8%) | 152 | 1.80 | 68% |
| valkey-io2 | 0-1 | 2 | 148,182 | 74,091 | ±1.1% (2.3%) | 0.991 | 1.519 | 4.223 | ±6.5% (13.0%) | 299 | 1.97 | 26% |

## del16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 126,910 | 63,455 | ±1.9% (3.9%) | 1.111 | 2.303 | 4.351 | ±20.4% (40.8%) | 186 | 1.22 | 27% |
| valkey-io2 | 0-1 | 2 | 111,799 | 55,899 | ±16.1% (32.2%) | 1.191 | 4.767 | 10.495 | ±112.0% (224.1%) | 349 | 1.72 | 23% |

## del4

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 240,526 | 120,263 | ±2.1% (4.1%) | 0.599 | 1.231 | 3.359 | ±47.4% (94.8%) | 173 | 1.54 | 46% |
| valkey-io2 | 0-1 | 2 | 148,189 | 74,095 | ±3.2% (6.4%) | 0.999 | 1.495 | 3.023 | ±68.0% (135.9%) | 355 | 1.87 | 25% |

## exists16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 161,586 | 80,793 | ±5.1% (10.1%) | 0.895 | 1.671 | 2.847 | ±20.2% (40.5%) | 93 | 1.71 | 41% |
| valkey-io2 | 0-1 | 2 | 139,361 | 69,681 | ±0.8% (1.5%) | 1.063 | 1.487 | 3.519 | ±18.9% (37.9%) | 129 | 1.99 | 32% |

## exists4

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 265,658 | 132,829 | ±2.1% (4.3%) | 0.551 | 1.103 | 2.303 | ±22.0% (44.1%) | 91 | 1.89 | 60% |
| valkey-io2 | 0-1 | 2 | 150,036 | 75,018 | ±0.8% (1.6%) | 0.991 | 1.383 | 3.151 | ±27.9% (55.8%) | 129 | 1.99 | 28% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 119,244 | 59,622 | ±3.0% (5.9%) | 1.191 | 2.287 | 4.191 | ±40.6% (81.2%) | 91 | 1.66 | 34% |
| valkey-io2 | 0-1 | 2 | 137,736 | 68,868 | ±1.5% (3.0%) | 1.071 | 1.623 | 5.215 | ±32.5% (65.0%) | 129 | 1.99 | 37% |

## mget4

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 229,846 | 114,923 | ±3.6% (7.2%) | 0.647 | 1.151 | 2.239 | ±50.0% (100.0%) | 85 | 1.86 | 54% |
| valkey-io2 | 0-1 | 2 | 149,491 | 74,745 | ±0.4% (0.8%) | 0.991 | 1.495 | 3.487 | ±18.2% (36.4%) | 129 | 1.99 | 30% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 85.0 | 87 | ±0.4% (0.7%) | 336,106 |
| valkey-io2 | 12.6 | 131.4 | 125 | ±0.1% (0.2%) | 144,807 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.25 | 1.71 | 148 | 11 |
| get | valkey-io2 | 0.94 | 1.05 | 4 | 8 |
| del1 | shardcoredb | 0.26 | 1.53 | 745 | 12 |
| del1 | valkey-io2 | 0.95 | 1.02 | 5 | 8 |
| del16 | shardcoredb | 0.68 | 0.54 | 1,401 | 6 |
| del16 | valkey-io2 | 1.24 | 0.55 | 31 | 10 |
| del4 | shardcoredb | 0.46 | 1.10 | 1,940 | 6 |
| del4 | valkey-io2 | 1.00 | 0.88 | 12 | 8 |
| exists16 | shardcoredb | 0.85 | 0.87 | 2,886 | 6 |
| exists16 | valkey-io2 | 1.06 | 0.92 | 5 | 8 |
| exists4 | shardcoredb | 0.49 | 1.41 | 2,185 | 9 |
| exists4 | valkey-io2 | 0.97 | 1.02 | 6 | 9 |
| mget16 | shardcoredb | 1.02 | 0.65 | 2,246 | 7 |
| mget16 | valkey-io2 | 1.09 | 0.89 | 4 | 8 |
| mget4 | shardcoredb | 0.57 | 1.29 | 2,904 | 8 |
| mget4 | valkey-io2 | 0.97 | 1.01 | 8 | 11 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 77% of its cores - the row measures the client, not the server.
- shardcoredb/get: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/del1: memtier used 73% of its cores - the row measures the client, not the server.
- shardcoredb/exists16: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io2/exists16: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/exists4: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mget16: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io2/mget4: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=multikey-2c
date_utc=2026-12-28T03:59:25Z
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
tests: get mget4 mget16 exists4 exists16 del1 del4 del16 (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb valkey-io2
source: da61b12b1ebe6dfe3418f98c73fa2b0f6503d7ca
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb:local sha256:3745d91902e9ad85ec355b8269960b7ccdf51b3c67a03c02dd367f36489ce89e
  scbench-tools:local sha256:c5fed232622bc1227394f67aaddc1ef4f32a71e6f00588d9ace5d8658b18baf7
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=3.55 5.25 5.87
  container scbench-client cpu=0.00% mem=252KiB / 7.667GiB
machine state at end:
  load_average=4.80 6.09 6.88
  container scbench-client cpu=0.00% mem=632KiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.99 2.61 3.14 1/629 20
    swap_total_kb=1048572 swap_used_kb=295392 swap_pages_in_sample=0 (2 s)
      (295392 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7074300 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    containers: none
  warnings: 0
  waited 75s for the load average before this report
```
