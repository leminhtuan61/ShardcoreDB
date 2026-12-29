# Baseline hotkeys-2c-p1

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 344,813 | 172,407 | ±0.2% (0.5%) | 0.439 | 0.887 | 1.583 | ±4.7% (9.5%) | 85 | 1.97 | 76% |
| shardcoredb-base | 0-1 | 2 | 341,661 | 170,830 | ±0.5% (0.9%) | 0.431 | 0.919 | 1.455 | ±12.5% (24.9%) | 85 | 1.98 | 75% |
| valkey-io2 | 0-1 | 2 | 154,708 | 77,354 | ±0.6% (1.1%) | 0.959 | 1.167 | 1.815 | ±9.0% (18.0%) | 129 | 1.99 | 27% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 341,255 | 170,628 | ±1.0% (1.9%) | 0.431 | 0.919 | 1.495 | ±9.1% (18.1%) | 85 | 1.97 | 74% |
| shardcoredb-base | 0-1 | 2 | 343,508 | 171,754 | ±0.5% (1.0%) | 0.439 | 0.903 | 1.511 | ±10.9% (21.7%) | 85 | 1.97 | 76% |
| valkey-io2 | 0-1 | 2 | 154,883 | 77,442 | ±0.6% (1.3%) | 0.959 | 1.175 | 1.959 | ±15.8% (31.5%) | 128 | 1.99 | 27% |

## get-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 409,304 | 204,652 | ±0.2% (0.4%) | 0.335 | 0.879 | 1.647 | ±7.2% (14.4%) | 159 | 1.97 | 83% |
| shardcoredb-base | 0-1 | 2 | 315,734 | 157,867 | ±5.7% (11.4%) | 0.447 | 0.919 | 1.263 | ±9.3% (18.6%) | 159 | 1.75 | 63% |
| valkey-io2 | 0-1 | 2 | 156,214 | 78,107 | ±0.3% (0.6%) | 0.959 | 1.159 | 1.927 | ±13.9% (27.8%) | 244 | 1.99 | 27% |

## get-zipf-e1.5

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 390,548 | 195,274 | ±0.3% (0.5%) | 0.351 | 0.943 | 1.663 | ±5.2% (10.4%) | 159 | 1.97 | 82% |
| shardcoredb-base | 0-1 | 2 | 364,650 | 182,325 | ±1.7% (3.5%) | 0.407 | 0.887 | 1.447 | ±5.7% (11.5%) | 159 | 1.96 | 79% |
| valkey-io2 | 0-1 | 2 | 153,391 | 76,696 | ±1.1% (2.3%) | 0.975 | 1.247 | 2.287 | ±10.6% (21.2%) | 244 | 1.99 | 27% |

## mixed-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 315,612 | 157,806 | ±2.5% (4.9%) | 0.439 | 0.919 | 1.327 | ±13.0% (26.0%) | 159 | 1.75 | 64% |
| shardcoredb-base | 0-1 | 2 | 319,703 | 159,852 | ±0.4% (0.8%) | 0.447 | 0.903 | 1.367 | ±6.9% (13.8%) | 159 | 1.77 | 66% |
| valkey-io2 | 0-1 | 2 | 155,156 | 77,578 | ±0.6% (1.2%) | 0.959 | 1.167 | 2.095 | ±11.1% (22.2%) | 244 | 1.99 | 27% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 84.9 | 87 | ±0.2% (0.4%) | 330,126 |
| shardcoredb-base | 1.8 | 84.9 | 87 | ±0.1% (0.1%) | 350,624 |
| valkey-io2 | 12.4 | 131.0 | 124 | ±0.2% (0.4%) | 149,268 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.30 | 1.67 | 68 | 11 |
| get | shardcoredb-base | 0.36 | 1.60 | 146 | 16 |
| get | valkey-io2 | 0.94 | 1.05 | 2 | 8 |
| mixed | shardcoredb | 0.35 | 1.62 | 140 | 13 |
| mixed | shardcoredb-base | 0.25 | 1.73 | 71 | 14 |
| mixed | valkey-io2 | 0.94 | 1.04 | 9 | 13 |
| get-hot | shardcoredb | 0.06 | 1.91 | 79 | 8 |
| get-hot | shardcoredb-base | 0.09 | 1.65 | 5,088 | 11 |
| get-hot | valkey-io2 | 0.93 | 1.07 | 3 | 8 |
| get-zipf-e1.5 | shardcoredb | 0.12 | 1.85 | 43 | 16 |
| get-zipf-e1.5 | shardcoredb-base | 0.23 | 1.74 | 641 | 11 |
| get-zipf-e1.5 | valkey-io2 | 0.93 | 1.06 | 3 | 8 |
| mixed-hot | shardcoredb | 0.11 | 1.65 | 4,817 | 11 |
| mixed-hot | shardcoredb-base | 0.10 | 1.67 | 4,890 | 12 |
| mixed-hot | valkey-io2 | 0.93 | 1.06 | 9 | 14 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 77% of its cores - the row measures the client, not the server.
- shardcoredb/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb/mixed: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb/mixed: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mixed: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/get-hot: memtier used 83% of its cores - the row measures the client, not the server.
- shardcoredb/get-hot: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get-hot: memtier used 71% of its cores - the row measures the client, not the server.
- shardcoredb/get-zipf-e1.5: memtier used 82% of its cores - the row measures the client, not the server.
- shardcoredb/get-zipf-e1.5: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get-zipf-e1.5: memtier used 81% of its cores - the row measures the client, not the server.
- valkey-io2/get-zipf-e1.5: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mixed-hot: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=hotkeys-2c-p1
date_utc=2026-12-29T02:26:15Z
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
tests: get mixed get-zipf-e1.5 get-hot mixed-hot (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=1000000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base valkey-io2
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
  load_average=5.46 9.35 11.52
  container scbench-client cpu=0.00% mem=256KiB / 7.667GiB
machine state at end:
  load_average=4.92 6.42 7.72
  container scbench-client cpu=0.00% mem=4.883MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.87 2.11 3.34 1/673 20
    swap_total_kb=1048572 swap_used_kb=314336 swap_pages_in_sample=0 (2 s)
      (314336 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7253432 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    container scdb-dev-perf-io (44f7b8b8439d, exited): not part of this harness, not touched
  warnings: 0
```
