# Baseline hotkeys-4c-p1

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 360,025 | 90,006 | ±0.5% (0.9%) | 0.335 | 1.583 | 2.735 | ±1.5% (2.9%) | 94 | 3.42 | 94% |
| shardcoredb-base | 0-3 | 4 | 357,982 | 89,496 | ±0.4% (0.8%) | 0.335 | 1.559 | 2.607 | ±3.3% (6.7%) | 94 | 3.40 | 94% |
| valkey-io3 | 0-3 | 3 | 280,911 | 70,228 | ±0.7% (1.3%) | 0.519 | 0.935 | 2.607 | ±14.0% (28.1%) | 129 | 2.99 | 76% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 357,060 | 89,265 | ±0.2% (0.4%) | 0.335 | 1.559 | 2.719 | ±2.7% (5.3%) | 94 | 3.41 | 94% |
| shardcoredb-base | 0-3 | 4 | 357,104 | 89,276 | ±0.1% (0.1%) | 0.335 | 1.567 | 2.703 | ±0.3% (0.6%) | 94 | 3.40 | 94% |
| valkey-io3 | 0-3 | 3 | 281,266 | 70,317 | ±0.4% (0.8%) | 0.527 | 0.887 | 2.447 | ±0.3% (0.7%) | 129 | 2.98 | 76% |

## get-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 431,913 | 107,978 | ±1.2% (2.4%) | 0.175 | 4.447 | 13.311 | ±0.2% (0.5%) | 167 | 3.57 | 98% |
| shardcoredb-base | 0-3 | 4 | 387,049 | 96,762 | ±1.0% (2.0%) | 0.271 | 1.951 | 3.951 | ±24.3% (48.5%) | 167 | 3.34 | 95% |
| valkey-io3 | 0-3 | 3 | 280,867 | 70,217 | ±0.1% (0.2%) | 0.527 | 0.919 | 2.751 | ±6.8% (13.6%) | 244 | 2.99 | 75% |

## get-zipf-e1.5

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 420,834 | 105,208 | ±0.3% (0.7%) | 0.175 | 4.287 | 12.479 | ±5.2% (10.5%) | 167 | 3.62 | 98% |
| shardcoredb-base | 0-3 | 4 | 364,230 | 91,057 | ±1.1% (2.2%) | 0.311 | 1.823 | 3.247 | ±3.0% (5.9%) | 167 | 3.34 | 94% |
| valkey-io3 | 0-3 | 3 | 278,468 | 69,617 | ±0.6% (1.3%) | 0.527 | 0.903 | 2.415 | ±1.7% (3.3%) | 244 | 2.99 | 76% |

## mixed-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 384,695 | 96,174 | ±2.0% (4.1%) | 0.263 | 2.207 | 4.607 | ±7.7% (15.3%) | 167 | 3.40 | 95% |
| shardcoredb-base | 0-3 | 4 | 384,449 | 96,112 | ±1.5% (3.0%) | 0.295 | 1.799 | 3.519 | ±6.1% (12.2%) | 167 | 3.28 | 94% |
| valkey-io3 | 0-3 | 3 | 279,210 | 69,802 | ±0.4% (0.7%) | 0.527 | 0.975 | 2.767 | ±6.3% (12.6%) | 244 | 2.99 | 75% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 93.6 | 96 | ±0.3% (0.5%) | 352,844 |
| shardcoredb-base | 1.6 | 93.5 | 96 | ±0.1% (0.2%) | 358,944 |
| valkey-io3 | 12.6 | 131.4 | 125 | ±0.3% (0.6%) | 251,405 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.65 | 2.79 | 16,745 | 62 |
| get | shardcoredb-base | 0.58 | 2.81 | 17,095 | 57 |
| get | valkey-io3 | 1.21 | 1.78 | 15 | 20 |
| mixed | shardcoredb | 0.88 | 2.55 | 16,787 | 76 |
| mixed | shardcoredb-base | 0.59 | 2.78 | 17,140 | 62 |
| mixed | valkey-io3 | 1.21 | 1.78 | 22 | 11 |
| get-hot | shardcoredb | 0.23 | 3.31 | 7,149 | 90 |
| get-hot | shardcoredb-base | 0.52 | 2.86 | 14,789 | 59 |
| get-hot | valkey-io3 | 1.19 | 1.79 | 16 | 27 |
| get-zipf-e1.5 | shardcoredb | 0.33 | 3.30 | 7,035 | 68 |
| get-zipf-e1.5 | shardcoredb-base | 0.44 | 2.90 | 17,481 | 57 |
| get-zipf-e1.5 | valkey-io3 | 1.21 | 1.78 | 13 | 24 |
| mixed-hot | shardcoredb | 0.42 | 2.98 | 14,479 | 64 |
| mixed-hot | shardcoredb-base | 0.92 | 2.33 | 14,557 | 66 |
| mixed-hot | valkey-io3 | 1.20 | 1.78 | 28 | 24 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 94% of its cores - the row measures the client, not the server.
- shardcoredb/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get: memtier used 94% of its cores - the row measures the client, not the server.
- shardcoredb-base/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/get: memtier used 76% of its cores - the row measures the client, not the server.
- valkey-io3/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed: memtier used 94% of its cores - the row measures the client, not the server.
- shardcoredb/mixed: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mixed: memtier used 94% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/mixed: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb/get-hot: memtier used 99% of its cores - the row measures the client, not the server.
- shardcoredb/get-hot: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get-hot: memtier used 95% of its cores - the row measures the client, not the server.
- shardcoredb-base/get-hot: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/get-hot: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb/get-zipf-e1.5: memtier used 98% of its cores - the row measures the client, not the server.
- shardcoredb-base/get-zipf-e1.5: memtier used 95% of its cores - the row measures the client, not the server.
- valkey-io3/get-zipf-e1.5: memtier used 76% of its cores - the row measures the client, not the server.
- valkey-io3/get-zipf-e1.5: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed-hot: memtier used 95% of its cores - the row measures the client, not the server.
- shardcoredb/mixed-hot: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mixed-hot: memtier used 95% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed-hot: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/mixed-hot: memtier used 76% of its cores - the row measures the client, not the server.
- valkey-io3/mixed-hot: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=hotkeys-4c-p1
date_utc=2026-12-29T02:53:41Z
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
tests: get mixed get-zipf-e1.5 get-hot mixed-hot (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=1000000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base valkey-io3
source: de1f8910ad9eecabc44dcf827cf91bd3a040761e
shardcoredb binaries (sha256): shardcoredb=30958c46510c24e07a3b11583faac5cdd6599cb436ad005ca45d2de5b5f36312 shardcoredb-base=e798f4126597791eb7ee0ed6e9c49b93a8b29aa003026d608a8d477f638432e1
shardcoredb-base: ref=c471d1c commit=c471d1cc57299b67138ef1586879193d4c218a24
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb-base:local sha256:749ae0f1e6538b0315327268c91614e0f046755dd57cda656b6c131bbb979949
  scbench-shardcoredb:local sha256:f31c611238adefcc585d8e2b3f487653abf8fba26a6998b7e17812a69383bdbc
  scbench-tools:local sha256:c5fed232622bc1227394f67aaddc1ef4f32a71e6f00588d9ace5d8658b18baf7
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=3.09 5.50 7.24
  container scbench-client cpu=0.00% mem=252KiB / 7.667GiB
machine state at end:
  load_average=7.76 8.51 8.55
  container scbench-client cpu=0.00% mem=600KiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.92 3.23 3.95 1/640 20
    swap_total_kb=1048572 swap_used_kb=314336 swap_pages_in_sample=0 (2 s)
      (314336 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7242620 thp=always [madvise] never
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
