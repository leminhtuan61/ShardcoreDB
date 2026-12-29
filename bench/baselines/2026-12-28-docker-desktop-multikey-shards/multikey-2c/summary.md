# Baseline multikey-2c

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

Not run, because the server does not implement the command:

- shardcoredb-base/mset16-tag: server replied `-ERR unknown command 'MSET', with args beginning with: 'scbench:probe' 'x' 'scbench:probe2' 'y'`
- shardcoredb-base/mset16: server replied `-ERR unknown command 'MSET', with args beginning with: 'scbench:probe' 'x' 'scbench:probe2' 'y'`
- shardcoredb-base/mset4: server replied `-ERR unknown command 'MSET', with args beginning with: 'scbench:probe' 'x' 'scbench:probe2' 'y'`

## del1

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 316,788 | 158,394 | ±3.2% (6.4%) | 0.447 | 1.271 | 3.295 | ±31.4% (62.9%) | 118 | 1.61 | 59% |
| shardcoredb-base | 0-1 | 2 | 287,657 | 143,828 | ±7.9% (15.8%) | 0.471 | 1.831 | 6.367 | ±82.6% (165.2%) | 118 | 1.59 | 55% |
| valkey-io2 | 0-1 | 2 | 131,625 | 65,813 | ±1.1% (2.1%) | 0.991 | 2.687 | 13.887 | ±38.7% (77.5%) | 247 | 1.92 | 25% |

## del16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 128,524 | 64,262 | ±2.9% (5.7%) | 1.055 | 2.447 | 4.543 | ±80.2% (160.5%) | 118 | 0.85 | 19% |
| shardcoredb-base | 0-1 | 2 | 132,763 | 66,381 | ±10.6% (21.3%) | 1.039 | 2.895 | 4.575 | ±48.1% (96.2%) | 119 | 0.82 | 19% |
| valkey-io2 | 0-1 | 2 | 107,949 | 53,974 | ±14.3% (28.5%) | 1.199 | 4.511 | 7.775 | ±61.4% (122.9%) | 251 | 1.62 | 20% |

## del16-tag

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 106,084 | 53,042 | ±13.9% (27.8%) | 1.279 | 3.615 | 10.431 | ±99.4% (198.8%) | 194 | 0.92 | 22% |
| shardcoredb-base | 0-1 | 2 | 128,582 | 64,291 | ±6.9% (13.8%) | 1.079 | 3.231 | 8.319 | ±38.8% (77.5%) | 122 | 0.87 | 20% |
| valkey-io2 | 0-1 | 2 | 112,631 | 56,316 | ±39.9% (79.9%) | 1.183 | 3.807 | 24.703 | ±134.4% (268.8%) | 400 | 1.59 | 18% |

## del4

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 243,215 | 121,607 | ±4.0% (8.0%) | 0.607 | 1.159 | 2.319 | ±40.6% (81.3%) | 118 | 1.42 | 44% |
| shardcoredb-base | 0-1 | 2 | 211,532 | 105,766 | ±4.4% (8.8%) | 0.615 | 2.831 | 8.319 | ±12.5% (25.1%) | 118 | 1.53 | 48% |
| valkey-io2 | 0-1 | 2 | 124,231 | 62,115 | ±11.3% (22.5%) | 1.031 | 4.015 | 10.495 | ±40.6% (81.2%) | 254 | 1.91 | 28% |

## exists16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 138,168 | 69,084 | ±5.7% (11.4%) | 1.015 | 2.271 | 6.751 | ±24.2% (48.3%) | 118 | 1.61 | 37% |
| shardcoredb-base | 0-1 | 2 | 133,584 | 66,792 | ±7.0% (13.9%) | 0.959 | 2.639 | 14.271 | ±51.0% (102.0%) | 121 | 1.63 | 38% |
| valkey-io2 | 0-1 | 2 | 132,877 | 66,438 | ±3.6% (7.2%) | 1.071 | 2.399 | 6.527 | ±38.2% (76.4%) | 178 | 1.98 | 33% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 109,083 | 54,542 | ±2.8% (5.6%) | 1.215 | 3.503 | 11.967 | ±28.5% (57.0%) | 120 | 1.64 | 34% |
| shardcoredb-base | 0-1 | 2 | 97,199 | 48,600 | ±6.9% (13.7%) | 1.415 | 3.087 | 9.215 | ±66.5% (132.9%) | 123 | 1.57 | 27% |
| valkey-io2 | 0-1 | 2 | 128,550 | 64,275 | ±0.5% (1.0%) | 1.079 | 3.055 | 8.031 | ±21.0% (42.0%) | 178 | 1.97 | 36% |

## mget16-tag

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 116,706 | 58,353 | ±5.5% (11.1%) | 1.207 | 2.767 | 7.519 | ±25.4% (50.9%) | 260 | 1.48 | 35% |
| shardcoredb-base | 0-1 | 2 | 85,648 | 42,824 | ±14.9% (29.9%) | 1.551 | 5.439 | 24.447 | ±49.3% (98.7%) | 183 | 1.59 | 29% |
| valkey-io2 | 0-1 | 2 | 125,844 | 62,922 | ±3.7% (7.4%) | 1.087 | 2.399 | 8.831 | ±75.9% (151.8%) | 345 | 1.97 | 36% |

## mget4

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 212,662 | 106,331 | ±1.8% (3.5%) | 0.655 | 1.783 | 4.671 | ±22.4% (44.9%) | 118 | 1.79 | 50% |
| shardcoredb-base | 0-1 | 2 | 191,020 | 95,510 | ±12.0% (24.0%) | 0.679 | 1.919 | 10.111 | ±44.6% (89.2%) | 120 | 1.73 | 46% |
| valkey-io2 | 0-1 | 2 | 139,201 | 69,601 | ±3.3% (6.6%) | 0.999 | 2.863 | 7.007 | ±41.2% (82.3%) | 178 | 1.97 | 30% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 107,921 | 53,960 | ±2.0% (3.9%) | 1.239 | 4.543 | 14.911 | ±40.4% (80.8%) | 172 | 1.64 | 35% |
| valkey-io2 | 0-1 | 2 | 123,070 | 61,535 | ±7.4% (14.7%) | 1.135 | 2.863 | 7.647 | ±48.6% (97.1%) | 219 | 1.98 | 34% |

## mset16-tag

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 100,636 | 50,318 | ±5.2% (10.3%) | 1.311 | 4.543 | 16.319 | ±28.9% (57.9%) | 313 | 1.48 | 31% |
| valkey-io2 | 0-1 | 2 | 124,478 | 62,239 | ±18.8% (37.7%) | 1.143 | 2.495 | 8.319 | ±96.8% (193.6%) | 392 | 1.97 | 33% |

## mset4

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 189,449 | 94,725 | ±0.5% (0.9%) | 0.695 | 2.687 | 7.423 | ±18.5% (37.0%) | 171 | 1.77 | 50% |
| valkey-io2 | 0-1 | 2 | 125,698 | 62,849 | ±6.2% (12.3%) | 1.023 | 3.935 | 14.655 | ±30.9% (61.9%) | 219 | 1.96 | 29% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 85.1 | 87 | ±0.2% (0.5%) | 310,171 |
| shardcoredb-base | 1.8 | 85.0 | 87 | ±0.2% (0.4%) | 318,620 |
| valkey-io2 | 12.4 | 130.6 | 124 | ±0.4% (0.8%) | 133,902 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| del1 | shardcoredb | 0.22 | 1.39 | 750 | 15 |
| del1 | shardcoredb-base | 0.30 | 1.25 | 842 | 10 |
| del1 | valkey-io2 | 0.98 | 0.94 | 11 | 9 |
| del16 | shardcoredb | 0.46 | 0.39 | 1,312 | 6 |
| del16 | shardcoredb-base | 0.45 | 0.37 | 1,137 | 5 |
| del16 | valkey-io2 | 1.20 | 0.41 | 46 | 8 |
| del16-tag | shardcoredb | 0.50 | 0.43 | 1,886 | 4 |
| del16-tag | shardcoredb-base | 0.46 | 0.41 | 1,219 | 5 |
| del16-tag | valkey-io2 | 1.18 | 0.45 | 42 | 7 |
| del4 | shardcoredb | 0.42 | 1.00 | 2,718 | 6 |
| del4 | shardcoredb-base | 0.42 | 1.07 | 2,112 | 8 |
| del4 | valkey-io2 | 1.04 | 0.88 | 25 | 8 |
| exists16 | shardcoredb | 0.80 | 0.81 | 2,983 | 7 |
| exists16 | shardcoredb-base | 0.84 | 0.82 | 2,458 | 7 |
| exists16 | valkey-io2 | 1.06 | 0.92 | 6 | 9 |
| mget16 | shardcoredb | 0.93 | 0.70 | 2,078 | 7 |
| mget16 | shardcoredb-base | 0.97 | 0.61 | 1,988 | 7 |
| mget16 | valkey-io2 | 1.10 | 0.87 | 14 | 8 |
| mget16-tag | shardcoredb | 0.78 | 0.70 | 3,782 | 8 |
| mget16-tag | shardcoredb-base | 0.96 | 0.60 | 4,612 | 7 |
| mget16-tag | valkey-io2 | 1.10 | 0.86 | 8 | 24 |
| mget4 | shardcoredb | 0.57 | 1.22 | 3,323 | 8 |
| mget4 | shardcoredb-base | 0.58 | 1.17 | 3,131 | 8 |
| mget4 | valkey-io2 | 0.98 | 1.00 | 13 | 11 |
| mset16 | shardcoredb | 0.94 | 0.70 | 1,876 | 7 |
| mset16 | valkey-io2 | 1.26 | 0.71 | 8 | 8 |
| mset16-tag | shardcoredb | 0.83 | 0.64 | 3,341 | 6 |
| mset16-tag | valkey-io2 | 1.27 | 0.70 | 9 | 10 |
| mset4 | shardcoredb | 0.55 | 1.20 | 2,932 | 9 |
| mset4 | valkey-io2 | 1.02 | 0.94 | 10 | 11 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- valkey-io2/mget16-tag: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mget4: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mset16-tag: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io2/mset16-tag: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=multikey-2c
date_utc=2026-12-28T14:21:30Z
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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=1 duration=20 warmup=10 runs=3 profile=hw
tests: del1 del4 del16 exists16 mget4 mget16 mset4 mset16 del16-tag mget16-tag mset16-tag (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=2400000 tag_keys=1000000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base valkey-io2
source: 8ee5fb73064b26416258187a085c9ba0bebe0020
shardcoredb-base: ref=main commit=c56622c4d740ce0bb449d3e1b9dae3a515e48e1d
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb-base:local sha256:868aa9d14372e0519c009670d514330e432e3bd4ec64f9d8957bb53872b9c52d
  scbench-shardcoredb:local sha256:30ba42bd54e4e1d72d09d0c33a58282a9ee3ffea63993d21d945ae17c545ea5c
  scbench-tools:local sha256:c5fed232622bc1227394f67aaddc1ef4f32a71e6f00588d9ace5d8658b18baf7
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=7.59 6.74 6.49
  container scbench-client cpu=0.00% mem=248KiB / 7.667GiB
machine state at end:
  load_average=8.06 8.89 8.74
  container scbench-client cpu=0.00% mem=928KiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.92 1.25 1.21 1/634 20
    swap_total_kb=1048572 swap_used_kb=295392 swap_pages_in_sample=0 (2 s)
      (295392 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7217076 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    container scdb-dev-perf-io (shardcoredb-dev, exited): not part of this harness, not touched
  warnings: 0
  waited 30s for the load average before this report
```
