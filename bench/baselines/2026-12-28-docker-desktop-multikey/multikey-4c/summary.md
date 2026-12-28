# Baseline multikey-4c

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 337,090 | 84,272 | ±2.2% (4.3%) | 0.359 | 1.735 | 3.295 | ±6.2% (12.4%) | 94 | 3.26 | 91% |
| valkey-io3 | 0-3 | 3 | 275,294 | 68,824 | ±1.9% (3.8%) | 0.511 | 1.447 | 5.183 | ±12.5% (25.0%) | 129 | 2.98 | 80% |

## del1

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 340,095 | 85,024 | ±2.2% (4.5%) | 0.343 | 1.759 | 3.855 | ±20.3% (40.7%) | 161 | 2.86 | 88% |
| valkey-io3 | 0-3 | 3 | 266,212 | 66,553 | ±0.4% (0.8%) | 0.527 | 1.711 | 6.111 | ±2.9% (5.8%) | 325 | 2.89 | 73% |

## del16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 194,566 | 48,642 | ±6.1% (12.2%) | 0.727 | 1.543 | 2.383 | ±70.3% (140.7%) | 200 | 2.24 | 53% |
| valkey-io3 | 0-3 | 3 | 123,561 | 30,890 | ±5.5% (11.1%) | 1.143 | 3.007 | 6.687 | ±40.8% (81.6%) | 344 | 2.66 | 40% |

## del4

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 274,915 | 68,729 | ±0.7% (1.5%) | 0.503 | 1.327 | 3.407 | ±26.5% (53.1%) | 182 | 2.67 | 74% |
| valkey-io3 | 0-3 | 3 | 248,476 | 62,119 | ±1.8% (3.6%) | 0.543 | 2.175 | 6.975 | ±9.4% (18.7%) | 358 | 2.87 | 75% |

## exists16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 211,320 | 52,830 | ±2.7% (5.5%) | 0.671 | 1.463 | 3.327 | ±14.6% (29.3%) | 96 | 2.92 | 79% |
| valkey-io3 | 0-3 | 3 | 240,895 | 60,224 | ±0.9% (1.8%) | 0.567 | 2.911 | 10.687 | ±0.9% (1.8%) | 130 | 2.97 | 90% |

## exists4

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 284,988 | 71,247 | ±2.4% (4.9%) | 0.495 | 1.303 | 2.575 | ±22.4% (44.9%) | 96 | 2.90 | 87% |
| valkey-io3 | 0-3 | 3 | 275,618 | 68,904 | ±1.6% (3.2%) | 0.503 | 1.575 | 5.695 | ±14.7% (29.3%) | 129 | 2.97 | 83% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 157,829 | 39,457 | ±2.0% (4.0%) | 0.903 | 1.927 | 4.159 | ±22.0% (44.0%) | 97 | 2.91 | 70% |
| valkey-io3 | 0-3 | 3 | 222,125 | 55,531 | ±1.9% (3.9%) | 0.599 | 4.319 | 12.863 | ±1.3% (2.5%) | 129 | 2.97 | 93% |

## mget4

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 263,381 | 65,845 | ±2.0% (4.1%) | 0.535 | 1.343 | 2.879 | ±10.2% (20.3%) | 94 | 3.16 | 86% |
| valkey-io3 | 0-3 | 3 | 272,604 | 68,151 | ±0.3% (0.6%) | 0.511 | 1.839 | 6.367 | ±5.7% (11.4%) | 129 | 2.97 | 86% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 93.6 | 96 | ±0.1% (0.2%) | 325,682 |
| valkey-io3 | 12.9 | 131.5 | 124 | ±0.3% (0.5%) | 249,451 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.86 | 2.40 | 15,516 | 65 |
| get | valkey-io3 | 1.22 | 1.76 | 41 | 11 |
| del1 | shardcoredb | 0.57 | 2.30 | 16,926 | 63 |
| del1 | valkey-io3 | 1.23 | 1.66 | 49 | 27 |
| del16 | shardcoredb | 1.26 | 0.98 | 9,044 | 73 |
| del16 | valkey-io3 | 2.01 | 0.64 | 34 | 55 |
| del4 | shardcoredb | 0.94 | 1.64 | 15,384 | 42 |
| del4 | valkey-io3 | 1.40 | 1.48 | 67 | 47 |
| exists16 | shardcoredb | 1.33 | 1.51 | 18,736 | 51 |
| exists16 | valkey-io3 | 1.49 | 1.47 | 132 | 28 |
| exists4 | shardcoredb | 0.79 | 2.11 | 23,465 | 51 |
| exists4 | valkey-io3 | 1.26 | 1.72 | 57 | 27 |
| mget16 | shardcoredb | 1.58 | 1.33 | 26,360 | 48 |
| mget16 | valkey-io3 | 1.63 | 1.33 | 154 | 23 |
| mget4 | shardcoredb | 1.12 | 2.03 | 19,394 | 49 |
| mget4 | valkey-io3 | 1.28 | 1.70 | 77 | 23 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb/get: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/get: memtier used 80% of its cores - the row measures the client, not the server.
- valkey-io3/get: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/del1: memtier used 88% of its cores - the row measures the client, not the server.
- shardcoredb/del1: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/del1: memtier used 77% of its cores - the row measures the client, not the server.
- valkey-io3/del1: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/del4: memtier used 74% of its cores - the row measures the client, not the server.
- valkey-io3/del4: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb/exists16: memtier used 80% of its cores - the row measures the client, not the server.
- valkey-io3/exists16: memtier used 90% of its cores - the row measures the client, not the server.
- valkey-io3/exists16: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/exists4: memtier used 88% of its cores - the row measures the client, not the server.
- shardcoredb/exists4: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/exists4: memtier used 84% of its cores - the row measures the client, not the server.
- valkey-io3/exists4: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mget16: memtier used 71% of its cores - the row measures the client, not the server.
- shardcoredb/mget16: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/mget16: memtier used 93% of its cores - the row measures the client, not the server.
- valkey-io3/mget16: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mget4: memtier used 86% of its cores - the row measures the client, not the server.
- shardcoredb/mget4: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/mget4: memtier used 86% of its cores - the row measures the client, not the server.
- valkey-io3/mget4: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=multikey-4c
date_utc=2026-12-28T04:26:05Z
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
tests: get mget4 mget16 exists4 exists16 del1 del4 del16 (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb valkey-io3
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
  load_average=3.09 5.24 6.48
  container scbench-client cpu=0.00% mem=252KiB / 7.667GiB
machine state at end:
  load_average=7.11 8.93 8.86
  container scbench-client cpu=0.00% mem=620KiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.90 2.72 3.39 1/629 20
    swap_total_kb=1048572 swap_used_kb=295392 swap_pages_in_sample=0 (2 s)
      (295392 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7073268 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-3 (4 logical CPUs on 4 physical cores)
    client_cpus=4-7 (4 logical CPUs on 4 physical cores)
    numa: no node information (a single node, or not exposed)
    containers: none
  warnings: 0
  waited 60s for the load average before this report
```
