# Baseline combined-2c-p1

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

Not run, because the server does not implement the command:

- shardcoredb-base/mset16: server replied `-ERR unknown command 'MSET', with args beginning with: 'scbench:probe' 'x' 'scbench:probe2' 'y'`

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 335,531 | 167,766 | ±0.9% (1.7%) | 0.439 | 1.007 | 1.879 | ±20.3% (40.6%) | 85 | 1.96 | 75% |
| shardcoredb-base | 0-1 | 2 | 326,033 | 163,017 | ±0.5% (0.9%) | 0.439 | 0.983 | 1.559 | ±4.7% (9.5%) | 85 | 1.97 | 73% |
| valkey-io2 | 0-1 | 2 | 147,536 | 73,768 | ±1.3% (2.5%) | 0.975 | 1.527 | 3.375 | ±21.2% (42.4%) | 129 | 1.99 | 27% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 337,143 | 168,572 | ±0.4% (0.7%) | 0.439 | 1.031 | 2.095 | ±10.2% (20.5%) | 85 | 1.95 | 76% |
| shardcoredb-base | 0-1 | 2 | 325,498 | 162,749 | ±0.2% (0.5%) | 0.447 | 0.991 | 1.871 | ±21.4% (42.8%) | 85 | 1.96 | 74% |
| valkey-io2 | 0-1 | 2 | 146,834 | 73,417 | ±0.6% (1.2%) | 0.999 | 1.343 | 2.447 | ±18.6% (37.1%) | 129 | 1.99 | 27% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 342,519 | 171,260 | ±0.9% (1.9%) | 0.439 | 0.967 | 1.879 | ±4.8% (9.7%) | 85 | 1.96 | 76% |
| shardcoredb-base | 0-1 | 2 | 329,100 | 164,550 | ±2.3% (4.5%) | 0.447 | 0.951 | 1.591 | ±7.2% (14.3%) | 85 | 1.96 | 74% |
| valkey-io2 | 0-1 | 2 | 151,607 | 75,804 | ±0.5% (0.9%) | 0.967 | 1.319 | 2.415 | ±22.2% (44.5%) | 129 | 1.99 | 27% |

## get-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 399,730 | 199,865 | ±0.5% (1.1%) | 0.343 | 0.959 | 2.047 | ±2.4% (4.7%) | 161 | 1.96 | 81% |
| shardcoredb-base | 0-1 | 2 | 296,048 | 148,024 | ±0.9% (1.9%) | 0.455 | 0.975 | 1.583 | ±7.0% (14.1%) | 164 | 1.69 | 60% |
| valkey-io2 | 0-1 | 2 | 154,467 | 77,233 | ±1.7% (3.4%) | 0.959 | 1.207 | 2.047 | ±12.2% (24.4%) | 244 | 1.99 | 27% |

## get-zipf-e1.5

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 383,215 | 191,607 | ±0.2% (0.3%) | 0.351 | 1.023 | 2.175 | ±7.8% (15.6%) | 161 | 1.96 | 80% |
| shardcoredb-base | 0-1 | 2 | 358,225 | 179,112 | ±0.7% (1.3%) | 0.415 | 0.935 | 1.807 | ±5.7% (11.4%) | 164 | 1.97 | 79% |
| valkey-io2 | 0-1 | 2 | 151,322 | 75,661 | ±2.0% (4.0%) | 0.975 | 1.271 | 2.223 | ±76.7% (153.4%) | 244 | 1.99 | 27% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 145,471 | 72,736 | ±2.1% (4.2%) | 0.975 | 1.863 | 2.607 | ±11.7% (23.4%) | 89 | 1.75 | 43% |
| shardcoredb-base | 0-1 | 2 | 120,952 | 60,476 | ±1.5% (2.9%) | 1.175 | 2.255 | 3.519 | ±12.3% (24.6%) | 91 | 1.68 | 36% |
| valkey-io2 | 0-1 | 2 | 135,707 | 67,854 | ±0.9% (1.8%) | 1.087 | 1.407 | 2.559 | ±49.4% (98.8%) | 129 | 1.99 | 36% |

## mixed-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 300,834 | 150,417 | ±1.5% (3.1%) | 0.463 | 0.967 | 1.535 | ±11.6% (23.2%) | 161 | 1.70 | 60% |
| shardcoredb-base | 0-1 | 2 | 295,289 | 147,644 | ±3.6% (7.2%) | 0.463 | 0.967 | 1.759 | ±17.1% (34.1%) | 164 | 1.69 | 60% |
| valkey-io2 | 0-1 | 2 | 153,578 | 76,789 | ±1.3% (2.6%) | 0.959 | 1.271 | 2.623 | ±10.4% (20.9%) | 244 | 1.99 | 27% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 127,029 | 63,514 | ±0.3% (0.6%) | 1.111 | 2.143 | 3.263 | ±17.9% (35.7%) | 227 | 1.73 | 38% |
| valkey-io2 | 0-1 | 2 | 128,037 | 64,019 | ±2.4% (4.7%) | 1.159 | 1.503 | 3.039 | ±43.1% (86.3%) | 301 | 1.99 | 34% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 84.9 | 87 | ±0.1% (0.1%) | 317,300 |
| shardcoredb-base | 1.8 | 84.8 | 87 | ±0.1% (0.1%) | 336,363 |
| valkey-io2 | 12.4 | 131.2 | 125 | ±0.2% (0.3%) | 146,622 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.20 | 1.76 | 181 | 14 |
| get | shardcoredb-base | 0.26 | 1.71 | 202 | 10 |
| get | valkey-io2 | 0.93 | 1.06 | 7 | 27 |
| set | shardcoredb | 0.21 | 1.74 | 137 | 12 |
| set | shardcoredb-base | 0.28 | 1.67 | 110 | 13 |
| set | valkey-io2 | 0.96 | 1.03 | 15 | 34 |
| mixed | shardcoredb | 0.21 | 1.74 | 99 | 16 |
| mixed | shardcoredb-base | 0.25 | 1.72 | 103 | 10 |
| mixed | valkey-io2 | 0.92 | 1.06 | 9 | 29 |
| get-hot | shardcoredb | 0.06 | 1.90 | 128 | 12 |
| get-hot | shardcoredb-base | 0.19 | 1.54 | 5,041 | 10 |
| get-hot | valkey-io2 | 0.90 | 1.08 | 3 | 9 |
| get-zipf-e1.5 | shardcoredb | 0.12 | 1.85 | 77 | 17 |
| get-zipf-e1.5 | shardcoredb-base | 0.14 | 1.83 | 115 | 18 |
| get-zipf-e1.5 | valkey-io2 | 0.91 | 1.08 | 3 | 27 |
| mget16 | shardcoredb | 0.92 | 0.83 | 4,021 | 8 |
| mget16 | shardcoredb-base | 0.91 | 0.72 | 4,071 | 8 |
| mget16 | valkey-io2 | 1.07 | 0.92 | 4 | 21 |
| mixed-hot | shardcoredb | 0.10 | 1.58 | 5,076 | 11 |
| mixed-hot | shardcoredb-base | 0.11 | 1.58 | 4,982 | 15 |
| mixed-hot | valkey-io2 | 0.91 | 1.07 | 10 | 15 |
| mset16 | shardcoredb | 0.95 | 0.78 | 1,962 | 9 |
| mset16 | valkey-io2 | 1.24 | 0.74 | 7 | 9 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get: memtier used 74% of its cores - the row measures the client, not the server.
- shardcoredb-base/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/set: memtier used 77% of its cores - the row measures the client, not the server.
- shardcoredb-base/set: memtier used 74% of its cores - the row measures the client, not the server.
- shardcoredb-base/set: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed: memtier used 77% of its cores - the row measures the client, not the server.
- shardcoredb/mixed: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mixed: memtier used 74% of its cores - the row measures the client, not the server.
- shardcoredb/get-hot: memtier used 82% of its cores - the row measures the client, not the server.
- shardcoredb/get-zipf-e1.5: memtier used 81% of its cores - the row measures the client, not the server.
- shardcoredb-base/get-zipf-e1.5: memtier used 79% of its cores - the row measures the client, not the server.
- shardcoredb/mget16: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mixed-hot: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io2/mixed-hot: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io2/mset16: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=combined-2c-p1
date_utc=2026-12-30T08:49:11Z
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
tests: get set mixed mget16 get-zipf-e1.5 get-hot mixed-hot mset16 (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=1000000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base valkey-io2
source: 77b89feba05e738a6d502e2749f032a5b214d397
shardcoredb binaries (sha256): shardcoredb=54124d9851ac4a46dd0e7e99b08965e5eff04c00e70c3ab5ac0e031b37d60356 shardcoredb-base=b9a28a0d0ab28d5926d7389304478ddbc8d12a7877994931be6b92fd95c8cad2
shardcoredb-base: ref=83d3e5b commit=83d3e5b643a371883cb30d3e3cc38bf1a4ee838b
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb-base:local sha256:20d122fbdb67a8be3e91651d6939c4bfc381351adf5bba8bff7e93ebb4d12f19
  scbench-shardcoredb:local sha256:52cca0a211ea7e699f19b01ed367688255e4ff29bef60a5d946dcd777d2e3aa0
  scbench-tools:local sha256:c5fed232622bc1227394f67aaddc1ef4f32a71e6f00588d9ace5d8658b18baf7
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=5.98 12.13 11.00
  container scbench-client cpu=0.00% mem=260KiB / 7.667GiB
  container rtl-load cpu=0.00% mem=324.9MiB / 7.667GiB
  container rtl-a cpu=0.00% mem=217.1MiB / 7.667GiB
machine state at end:
  load_average=7.71 8.16 8.00
  container scbench-client cpu=0.00% mem=712KiB / 7.667GiB
  container rtl-a cpu=0.00% mem=217.1MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.81 4.47 5.08 1/699 20
    swap_total_kb=1048572 swap_used_kb=464008 swap_pages_in_sample=0 (2 s)
      (464008 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=6993996 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    container rtl-load (shardcoredb-dev, paused): not part of this harness, not touched
    container rtl-a (shardcoredb-dev, paused): not part of this harness, not touched
  warnings: 0
  waited 30s for the load average before this report
```
