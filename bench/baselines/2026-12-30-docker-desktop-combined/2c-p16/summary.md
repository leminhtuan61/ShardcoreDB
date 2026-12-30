# Baseline combined-2c-p16

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

Not run, because the server does not implement the command:

- shardcoredb-base/mset16: server replied `-ERR unknown command 'MSET', with args beginning with: 'scbench:probe' 'x' 'scbench:probe2' 'y'`

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 2,560,880 | 1,280,440 | ±0.4% (0.8%) | 0.895 | 1.607 | 2.431 | ±12.8% (25.6%) | 97 | 1.80 | 54% |
| shardcoredb-base | 0-1 | 2 | 1,907,837 | 953,918 | ±1.2% (2.5%) | 1.183 | 2.287 | 3.263 | ±2.4% (4.9%) | 96 | 1.66 | 40% |
| valkey-io2 | 0-1 | 2 | 1,654,863 | 827,432 | ±0.4% (0.9%) | 1.439 | 1.751 | 2.783 | ±12.6% (25.1%) | 129 | 1.99 | 32% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 2,374,153 | 1,187,076 | ±0.3% (0.7%) | 0.975 | 1.703 | 2.399 | ±7.0% (14.0%) | 98 | 1.82 | 56% |
| shardcoredb-base | 0-1 | 2 | 1,844,541 | 922,270 | ±0.8% (1.6%) | 1.215 | 2.367 | 3.551 | ±10.7% (21.3%) | 97 | 1.68 | 43% |
| valkey-io2 | 0-1 | 2 | 1,370,437 | 685,218 | ±0.4% (0.9%) | 1.695 | 2.271 | 4.127 | ±9.7% (19.4%) | 129 | 1.99 | 29% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 2,533,359 | 1,266,680 | ±0.2% (0.4%) | 0.911 | 1.623 | 2.495 | ±9.8% (19.6%) | 99 | 1.81 | 56% |
| shardcoredb-base | 0-1 | 2 | 1,908,476 | 954,238 | ±1.1% (2.2%) | 1.183 | 2.271 | 3.007 | ±7.8% (15.7%) | 97 | 1.69 | 43% |
| valkey-io2 | 0-1 | 2 | 1,603,507 | 801,753 | ±0.4% (0.9%) | 1.479 | 1.871 | 3.231 | ±10.2% (20.4%) | 129 | 1.99 | 33% |

## get-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 4,244,234 | 2,122,117 | ±0.9% (1.7%) | 0.455 | 1.695 | 2.431 | ±10.7% (21.3%) | 187 | 1.86 | 87% |
| shardcoredb-base | 0-1 | 2 | 3,530,445 | 1,765,222 | ±1.5% (2.9%) | 0.655 | 1.343 | 2.415 | ±3.3% (6.6%) | 190 | 1.76 | 74% |
| valkey-io2 | 0-1 | 2 | 1,711,252 | 855,626 | ±0.5% (1.0%) | 1.375 | 1.751 | 3.487 | ±22.0% (44.0%) | 245 | 1.99 | 33% |

## get-zipf-e1.5

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 3,718,223 | 1,859,111 | ±5.4% (10.9%) | 0.583 | 1.791 | 3.519 | ±8.6% (17.3%) | 187 | 1.91 | 84% |
| shardcoredb-base | 0-1 | 2 | 3,231,140 | 1,615,570 | ±1.7% (3.4%) | 0.727 | 1.359 | 2.255 | ±19.7% (39.3%) | 190 | 1.79 | 69% |
| valkey-io2 | 0-1 | 2 | 1,701,834 | 850,917 | ±0.6% (1.2%) | 1.391 | 1.831 | 2.959 | ±20.9% (41.7%) | 245 | 1.99 | 34% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 290,813 | 145,406 | ±8.2% (16.4%) | 8.575 | 14.207 | 18.943 | ±20.6% (41.3%) | 152 | 1.68 | 32% |
| shardcoredb-base | 0-1 | 2 | 209,506 | 104,753 | ±5.9% (11.7%) | 12.031 | 19.455 | 24.703 | ±18.7% (37.4%) | 126 | 1.54 | 23% |
| valkey-io2 | 0-1 | 2 | 370,254 | 185,127 | ±0.5% (1.1%) | 6.367 | 8.831 | 15.743 | ±9.3% (18.6%) | 132 | 1.99 | 41% |

## mixed-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 2,994,654 | 1,497,327 | ±3.8% (7.6%) | 0.799 | 1.439 | 2.511 | ±15.8% (31.7%) | 184 | 1.71 | 66% |
| shardcoredb-base | 0-1 | 2 | 3,533,653 | 1,766,827 | ±0.8% (1.6%) | 0.655 | 1.455 | 2.415 | ±1.6% (3.3%) | 190 | 1.78 | 79% |
| valkey-io2 | 0-1 | 2 | 1,650,960 | 825,480 | ±1.0% (2.1%) | 1.431 | 1.799 | 2.975 | ±14.6% (29.2%) | 244 | 1.99 | 34% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 206,259 | 103,129 | ±0.7% (1.4%) | 12.479 | 17.279 | 23.935 | ±34.9% (69.7%) | 300 | 1.58 | 22% |
| valkey-io2 | 0-1 | 2 | 165,477 | 82,739 | ±0.3% (0.7%) | 14.335 | 17.919 | 45.311 | ±26.9% (53.8%) | 304 | 1.99 | 18% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 91.6 | 94 | ±0.2% (0.3%) | 2,033,883 |
| shardcoredb-base | 1.8 | 92.0 | 95 | ±0.2% (0.3%) | 2,137,457 |
| valkey-io2 | 12.4 | 131.1 | 125 | ±0.0% (0.1%) | 906,509 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.85 | 0.95 | 2,781 | 8 |
| get | shardcoredb-base | 0.97 | 0.69 | 2,447 | 7 |
| get | valkey-io2 | 1.20 | 0.79 | 19 | 41 |
| set | shardcoredb | 0.90 | 0.92 | 2,456 | 8 |
| set | shardcoredb-base | 0.97 | 0.71 | 2,545 | 9 |
| set | valkey-io2 | 1.45 | 0.54 | 3 | 22 |
| mixed | shardcoredb | 0.87 | 0.93 | 2,707 | 9 |
| mixed | shardcoredb-base | 0.99 | 0.70 | 2,481 | 8 |
| mixed | valkey-io2 | 1.23 | 0.76 | 8 | 25 |
| get-hot | shardcoredb | 0.54 | 1.32 | 1,477 | 23 |
| get-hot | shardcoredb-base | 0.49 | 1.30 | 4,111 | 13 |
| get-hot | valkey-io2 | 1.18 | 0.81 | 13 | 36 |
| get-zipf-e1.5 | shardcoredb | 0.78 | 1.13 | 1,049 | 22 |
| get-zipf-e1.5 | shardcoredb-base | 0.65 | 1.14 | 3,916 | 17 |
| get-zipf-e1.5 | valkey-io2 | 1.18 | 0.80 | 9 | 28 |
| mget16 | shardcoredb | 1.48 | 0.20 | 403 | 10 |
| mget16 | shardcoredb-base | 1.37 | 0.16 | 2,172 | 9 |
| mget16 | valkey-io2 | 1.73 | 0.26 | 2 | 21 |
| mixed-hot | shardcoredb | 0.67 | 1.07 | 4,626 | 11 |
| mixed-hot | shardcoredb-base | 0.55 | 1.24 | 3,460 | 19 |
| mixed-hot | valkey-io2 | 1.21 | 0.78 | 3 | 25 |
| mset16 | shardcoredb | 1.40 | 0.18 | 364 | 10 |
| mset16 | valkey-io2 | 1.84 | 0.15 | 3 | 20 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/set: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mixed: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/get-hot: memtier used 87% of its cores - the row measures the client, not the server.
- shardcoredb/get-hot: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get-hot: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb-base/get-hot: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/get-zipf-e1.5: memtier used 88% of its cores - the row measures the client, not the server.
- shardcoredb-base/get-zipf-e1.5: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed-hot: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mixed-hot: memtier used 80% of its cores - the row measures the client, not the server.
- shardcoredb/mset16: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=combined-2c-p16
date_utc=2026-12-30T10:15:09Z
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
  load_average=3.41 7.25 9.77
  container scbench-client cpu=0.00% mem=264KiB / 7.667GiB
  container rtl-b cpu=0.00% mem=356.4MiB / 7.667GiB
  container lin-membership cpu=0.00% mem=111.6MiB / 7.667GiB
  container membership-storage cpu=0.00% mem=1.08GiB / 7.667GiB
machine state at end:
  load_average=5.11 6.68 7.08
  container scbench-client cpu=0.00% mem=8.227MiB / 7.667GiB
  container rtl-b cpu=0.00% mem=356.4MiB / 7.667GiB
  container lin-membership cpu=0.00% mem=111.5MiB / 7.667GiB
  container membership-storage cpu=0.00% mem=1.08GiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.86 4.50 5.45 1/729 20
    swap_total_kb=1048572 swap_used_kb=463592 swap_pages_in_sample=0 (2 s)
      (463592 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7326016 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    container rtl-b (shardcoredb-dev, paused): not part of this harness, not touched
    container lin-membership (shardcoredb-dev, paused): not part of this harness, not touched
    container membership-storage (shardcoredb-dev, paused): not part of this harness, not touched
  warnings: 0
  waited 60s for the load average before this report
```
