# Baseline combined-4c-p16

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

Not run, because the server does not implement the command:

- shardcoredb-base/mset16: server replied `-ERR unknown command 'MSET', with args beginning with: 'scbench:probe' 'x' 'scbench:probe2' 'y'`

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 3,044,292 | 761,073 | ±1.1% (2.1%) | 0.759 | 1.535 | 2.703 | ±26.3% (52.6%) | 99 | 3.18 | 84% |
| shardcoredb-base | 0-3 | 4 | 2,789,055 | 697,264 | ±2.8% (5.6%) | 0.815 | 1.687 | 3.055 | ±49.1% (98.1%) | 100 | 3.23 | 80% |
| valkey-io3 | 0-3 | 3 | 2,794,360 | 698,590 | ±2.0% (4.0%) | 0.815 | 2.031 | 6.687 | ±14.8% (29.5%) | 129 | 2.98 | 82% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 2,746,110 | 686,528 | ±1.2% (2.4%) | 0.847 | 1.703 | 3.263 | ±20.4% (40.7%) | 101 | 3.14 | 85% |
| shardcoredb-base | 0-3 | 4 | 2,586,380 | 646,595 | ±0.7% (1.4%) | 0.887 | 1.839 | 3.599 | ±16.1% (32.1%) | 101 | 3.19 | 82% |
| valkey-io3 | 0-3 | 3 | 1,393,804 | 348,451 | ±1.0% (2.0%) | 1.743 | 2.287 | 5.215 | ±20.6% (41.2%) | 129 | 2.98 | 46% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 2,821,817 | 705,454 | ±1.9% (3.8%) | 0.807 | 1.791 | 3.807 | ±16.7% (33.3%) | 100 | 3.07 | 84% |
| shardcoredb-base | 0-3 | 4 | 2,656,672 | 664,168 | ±1.3% (2.6%) | 0.855 | 1.807 | 3.551 | ±13.0% (26.1%) | 101 | 3.18 | 80% |
| valkey-io3 | 0-3 | 3 | 2,478,338 | 619,584 | ±0.7% (1.5%) | 0.935 | 1.815 | 4.319 | ±8.3% (16.7%) | 129 | 2.98 | 77% |

## get-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 3,991,683 | 997,921 | ±1.0% (2.0%) | 0.391 | 12.351 | 13.759 | ±0.2% (0.5%) | 196 | 2.74 | 99% |
| shardcoredb-base | 0-3 | 4 | 3,627,884 | 906,971 | ±1.9% (3.7%) | 0.511 | 3.183 | 6.367 | ±17.9% (35.9%) | 208 | 2.89 | 93% |
| valkey-io3 | 0-3 | 3 | 2,935,399 | 733,850 | ±0.5% (1.0%) | 0.775 | 1.911 | 5.471 | ±2.9% (5.9%) | 245 | 2.97 | 84% |

## get-zipf-e1.5

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 3,343,926 | 835,981 | ±1.3% (2.6%) | 0.687 | 2.111 | 3.583 | ±12.2% (24.4%) | 196 | 3.11 | 93% |
| shardcoredb-base | 0-3 | 4 | 3,173,535 | 793,384 | ±2.2% (4.4%) | 0.743 | 1.591 | 2.991 | ±15.9% (31.7%) | 208 | 3.00 | 89% |
| valkey-io3 | 0-3 | 3 | 2,835,944 | 708,986 | ±1.4% (2.8%) | 0.799 | 1.991 | 5.407 | ±11.1% (22.1%) | 246 | 2.98 | 84% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 497,995 | 124,499 | ±2.4% (4.7%) | 4.639 | 9.215 | 15.871 | ±27.1% (54.1%) | 170 | 3.41 | 80% |
| shardcoredb-base | 0-3 | 4 | 443,961 | 110,990 | ±2.0% (4.0%) | 5.119 | 10.943 | 27.391 | ±21.1% (42.2%) | 195 | 3.41 | 73% |
| valkey-io3 | 0-3 | 3 | 381,765 | 95,441 | ±0.3% (0.5%) | 6.143 | 8.767 | 15.807 | ±12.7% (25.3%) | 133 | 2.98 | 63% |

## mixed-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 3,219,881 | 804,970 | ±1.8% (3.5%) | 0.695 | 2.383 | 4.319 | ±11.9% (23.7%) | 196 | 2.83 | 90% |
| shardcoredb-base | 0-3 | 4 | 3,427,877 | 856,969 | ±1.0% (1.9%) | 0.575 | 3.007 | 5.535 | ±2.3% (4.7%) | 208 | 2.84 | 94% |
| valkey-io3 | 0-3 | 3 | 2,685,026 | 671,257 | ±7.3% (14.6%) | 0.831 | 2.367 | 6.559 | ±25.2% (50.4%) | 245 | 2.97 | 83% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 432,564 | 108,141 | ±0.3% (0.6%) | 5.407 | 10.751 | 16.767 | ±7.8% (15.5%) | 328 | 3.44 | 71% |
| valkey-io3 | 0-3 | 3 | 166,892 | 41,723 | ±3.1% (6.3%) | 14.143 | 19.327 | 44.543 | ±29.0% (58.0%) | 305 | 2.99 | 27% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.6 | 97.9 | 101 | ±0.6% (1.1%) | 2,331,108 |
| shardcoredb-base | 1.6 | 97.2 | 100 | ±0.2% (0.3%) | 2,543,071 |
| valkey-io3 | 12.6 | 131.4 | 125 | ±0.0% (0.1%) | 909,771 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 1.66 | 1.51 | 15,578 | 76 |
| get | shardcoredb-base | 1.93 | 1.33 | 12,451 | 72 |
| get | valkey-io3 | 1.94 | 1.04 | 32 | 28 |
| set | shardcoredb | 1.80 | 1.30 | 14,632 | 70 |
| set | shardcoredb-base | 1.95 | 1.27 | 12,968 | 74 |
| set | valkey-io3 | 2.40 | 0.59 | 10 | 21 |
| mixed | shardcoredb | 1.69 | 1.38 | 15,342 | 83 |
| mixed | shardcoredb-base | 1.98 | 1.19 | 12,532 | 73 |
| mixed | valkey-io3 | 2.04 | 0.94 | 30 | 33 |
| get-hot | shardcoredb | 0.83 | 1.90 | 13,166 | 108 |
| get-hot | shardcoredb-base | 0.88 | 2.01 | 15,102 | 90 |
| get-hot | valkey-io3 | 1.90 | 1.08 | 53 | 44 |
| get-zipf-e1.5 | shardcoredb | 1.54 | 1.58 | 17,590 | 85 |
| get-zipf-e1.5 | shardcoredb-base | 1.30 | 1.71 | 20,258 | 81 |
| get-zipf-e1.5 | valkey-io3 | 1.91 | 1.07 | 62 | 45 |
| mget16 | shardcoredb | 3.01 | 0.38 | 2,921 | 91 |
| mget16 | shardcoredb-base | 3.08 | 0.34 | 2,471 | 79 |
| mget16 | valkey-io3 | 2.73 | 0.26 | 3 | 10 |
| mixed-hot | shardcoredb | 1.09 | 1.76 | 17,259 | 81 |
| mixed-hot | shardcoredb-base | 0.88 | 1.95 | 17,052 | 92 |
| mixed-hot | valkey-io3 | 1.97 | 1.00 | 60 | 36 |
| mset16 | shardcoredb | 3.07 | 0.37 | 2,052 | 72 |
| mset16 | valkey-io3 | 2.84 | 0.15 | 4 | 4 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 85% of its cores - the row measures the client, not the server.
- shardcoredb/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get: memtier used 80% of its cores - the row measures the client, not the server.
- valkey-io3/get: memtier used 82% of its cores - the row measures the client, not the server.
- valkey-io3/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/set: memtier used 85% of its cores - the row measures the client, not the server.
- shardcoredb/set: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/set: memtier used 83% of its cores - the row measures the client, not the server.
- shardcoredb-base/set: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed: memtier used 85% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed: memtier used 82% of its cores - the row measures the client, not the server.
- valkey-io3/mixed: memtier used 78% of its cores - the row measures the client, not the server.
- valkey-io3/mixed: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/get-hot: memtier used 99% of its cores - the row measures the client, not the server.
- shardcoredb/get-hot: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get-hot: memtier used 95% of its cores - the row measures the client, not the server.
- valkey-io3/get-hot: memtier used 85% of its cores - the row measures the client, not the server.
- valkey-io3/get-hot: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/get-zipf-e1.5: memtier used 93% of its cores - the row measures the client, not the server.
- shardcoredb/get-zipf-e1.5: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get-zipf-e1.5: memtier used 89% of its cores - the row measures the client, not the server.
- shardcoredb-base/get-zipf-e1.5: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io3/get-zipf-e1.5: memtier used 85% of its cores - the row measures the client, not the server.
- valkey-io3/get-zipf-e1.5: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mget16: memtier used 81% of its cores - the row measures the client, not the server.
- shardcoredb-base/mget16: memtier used 74% of its cores - the row measures the client, not the server.
- shardcoredb/mixed-hot: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb/mixed-hot: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mixed-hot: memtier used 94% of its cores - the row measures the client, not the server.
- valkey-io3/mixed-hot: memtier used 83% of its cores - the row measures the client, not the server.
- shardcoredb/mset16: memtier used 72% of its cores - the row measures the client, not the server.

## environment

```
run_id=combined-4c-p16
date_utc=2026-12-30T13:13:24Z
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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=16 duration=30 warmup=10 runs=3 profile=hw
tests: get set mixed mget16 get-zipf-e1.5 get-hot mixed-hot mset16 (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=1000000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base valkey-io3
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
  load_average=3.44 6.85 13.57
  container scbench-client cpu=0.00% mem=256KiB / 7.667GiB
  container membership-sim cpu=0.00% mem=252.6MiB / 7.667GiB
  container membership-storage cpu=0.00% mem=406.6MiB / 7.667GiB
  container lin-membership cpu=0.00% mem=581.4MiB / 7.667GiB
  container membership-commands cpu=0.00% mem=667MiB / 7.667GiB
machine state at end:
  load_average=10.80 9.91 9.72
  container scbench-client cpu=0.00% mem=8.219MiB / 7.667GiB
  container membership-sim cpu=0.00% mem=252.6MiB / 7.667GiB
  container membership-storage cpu=0.00% mem=406.6MiB / 7.667GiB
  container lin-membership cpu=0.00% mem=581.4MiB / 7.667GiB
  container membership-commands cpu=0.00% mem=667MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.50 7.03 12.12 2/1018 20
    swap_total_kb=1048572 swap_used_kb=468048 swap_pages_in_sample=0 (2 s)
      (468048 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=6456044 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-3 (4 logical CPUs on 4 physical cores)
    client_cpus=4-7 (4 logical CPUs on 4 physical cores)
    numa: no node information (a single node, or not exposed)
    container membership-sim (shardcoredb-dev, paused): not part of this harness, not touched
    container membership-storage (shardcoredb-dev, paused): not part of this harness, not touched
    container lin-membership (shardcoredb-dev, paused): not part of this harness, not touched
    container membership-commands (shardcoredb-dev, paused): not part of this harness, not touched
  warnings: 0
```
