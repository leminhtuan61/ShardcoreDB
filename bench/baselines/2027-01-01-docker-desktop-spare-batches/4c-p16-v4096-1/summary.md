# Baseline spare-4c-p16-v4096

5 run(s); key 16B, value 4096B, 250,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 530,918 | 132,730 | ±5.3% (10.6%) | 3.903 | 15.551 | 66.559 | ±35.5% (71.0%) | 1150 | 3.13 | 79% |
| shardcoredb-base | 0-3 | 4 | 471,586 | 117,896 | ±9.1% (18.2%) | 4.511 | 15.615 | 65.279 | ±46.3% (92.6%) | 1118 | 2.97 | 69% |
| shardcoredb-base2 | 0-3 | 4 | 518,494 | 129,623 | ±5.2% (10.4%) | 3.935 | 15.999 | 67.071 | ±18.6% (37.2%) | 1168 | 3.11 | 78% |
| shardcoredb-base3 | 0-3 | 4 | 511,708 | 127,927 | ±1.7% (3.4%) | 3.999 | 17.023 | 81.407 | ±39.4% (78.8%) | 1153 | 3.10 | 77% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 558,311 | 139,578 | ±11.2% (22.3%) | 3.727 | 14.335 | 69.631 | ±29.0% (58.1%) | 1148 | 3.30 | 66% |
| shardcoredb-base | 0-3 | 4 | 515,871 | 128,968 | ±14.1% (28.2%) | 4.015 | 15.295 | 76.287 | ±33.8% (67.6%) | 1115 | 3.25 | 62% |
| shardcoredb-base2 | 0-3 | 4 | 542,945 | 135,736 | ±5.5% (11.1%) | 3.871 | 14.975 | 80.895 | ±35.8% (71.6%) | 1180 | 3.26 | 65% |
| shardcoredb-base3 | 0-3 | 4 | 563,914 | 140,979 | ±2.2% (4.4%) | 3.791 | 12.927 | 54.527 | ±24.2% (48.5%) | 1155 | 3.32 | 66% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 534,315 | 133,579 | ±12.0% (24.1%) | 3.791 | 16.639 | 57.343 | ±54.9% (109.9%) | 1149 | 3.17 | 77% |
| shardcoredb-base | 0-3 | 4 | 498,893 | 124,723 | ±13.7% (27.4%) | 4.191 | 15.423 | 73.215 | ±38.5% (77.0%) | 1119 | 3.04 | 70% |
| shardcoredb-base2 | 0-3 | 4 | 549,062 | 137,265 | ±3.8% (7.5%) | 3.727 | 14.975 | 63.743 | ±29.1% (58.3%) | 1168 | 3.12 | 78% |
| shardcoredb-base3 | 0-3 | 4 | 558,077 | 139,519 | ±3.0% (6.1%) | 3.695 | 14.463 | 60.671 | ±25.4% (50.8%) | 1156 | 3.20 | 78% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 1095.4 | 4587 | ±0.4% (0.9%) | 235,933 |
| shardcoredb-base | 1.8 | 1077.0 | 4510 | ±0.2% (0.3%) | 226,602 |
| shardcoredb-base2 | 1.8 | 1105.2 | 4628 | ±0.3% (0.7%) | 248,560 |
| shardcoredb-base3 | 1.8 | 1096.4 | 4591 | ±0.4% (0.8%) | 256,912 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 1.68 | 1.47 | 5,456 | 314 |
| get | shardcoredb-base | 1.55 | 1.40 | 9,125 | 179 |
| get | shardcoredb-base2 | 1.70 | 1.42 | 5,477 | 277 |
| get | shardcoredb-base3 | 1.64 | 1.46 | 6,339 | 300 |
| set | shardcoredb | 1.52 | 1.78 | 2,966 | 171 |
| set | shardcoredb-base | 1.49 | 1.73 | 3,666 | 287 |
| set | shardcoredb-base2 | 1.49 | 1.84 | 3,181 | 249 |
| set | shardcoredb-base3 | 1.44 | 1.86 | 3,512 | 204 |
| mixed | shardcoredb | 1.73 | 1.44 | 4,804 | 132 |
| mixed | shardcoredb-base | 1.62 | 1.44 | 8,007 | 184 |
| mixed | shardcoredb-base2 | 1.70 | 1.42 | 5,030 | 144 |
| mixed | shardcoredb-base3 | 1.71 | 1.48 | 6,048 | 203 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 80% of its cores - the row measures the client, not the server.
- shardcoredb/get: 2 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base2/get: memtier used 80% of its cores - the row measures the client, not the server.
- shardcoredb-base3/get: memtier used 77% of its cores - the row measures the client, not the server.
- shardcoredb-base3/get: 3 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed: memtier used 79% of its cores - the row measures the client, not the server.
- shardcoredb/mixed: 2 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mixed: memtier used 71% of its cores - the row measures the client, not the server.
- shardcoredb-base2/mixed: memtier used 80% of its cores - the row measures the client, not the server.
- shardcoredb-base2/mixed: 2 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base3/mixed: memtier used 78% of its cores - the row measures the client, not the server.

## environment

```
run_id=spare-4c-p16-v4096
date_utc=2026-12-31T18:16:28Z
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
workload: keys=250000 key_bytes=16 value_bytes=4096 ttl_seconds=3600 conns=150 pipeline=16 duration=30 warmup=10 runs=5 profile=hw
tests: get set mixed (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=250000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base shardcoredb-base2 shardcoredb-base3
source: 1e65b979eac39ad50684d7f8f1a58330a8642ede
shardcoredb binaries (sha256): shardcoredb=c6b540a9279d55d3543cbacd57687c9a760288091e61acd15bb97394cf43befa shardcoredb-base=572523f955769ce568d629b3afc78f20f8ba83b86f30f325a75e2fc5cd0f3040 shardcoredb-base2=35ac127675d9800b48d092d830c4810db232cc01d6c96d5d006b4620b32a64a1 shardcoredb-base3=cd392429f1a12fe3271fc71d5ca7b23bc260d4742adb6edfc8f12d4845bf4d89
shardcoredb-base: ref=63641ef8d7cdc64079da0b6f990ede1f7a43b3d2 commit=63641ef8d7cdc64079da0b6f990ede1f7a43b3d2
shardcoredb-base2: ref=c18abffcbe1388592893d189c0219d005f7e2c1d commit=c18abffcbe1388592893d189c0219d005f7e2c1d
shardcoredb-base3: ref=59b49e001f35e965c10394720fee9bf484258efe commit=59b49e001f35e965c10394720fee9bf484258efe
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-tools:local sha256:c5b6da6b2fbe3c659e356c8f1fa537f46cd0bee77a63266d5a4663aa0374c100
  scbench-valkey-cluster:9.2.2 not pulled
  scdb-spare-shardcoredb-base2:local sha256:6155449ddce58febfa193d03e0fa1d7554675ba634e47922d52f93f87cff8f01
  scdb-spare-shardcoredb-base3:local sha256:35ea66e8093918cb4559d86cd21c5526c28d9751d7e60f0bbc47e4c2474b10d0
  scdb-spare-shardcoredb-base:local sha256:8a2782546b2d4e89a91dd63c1814cb098dc0eb5c189d4093fc86a206904883f7
  scdb-spare-shardcoredb-features:local not pulled
  scdb-spare-shardcoredb:local sha256:95a3635cb4450c4649159d548080a32a4bf4a3f950a7399a00ad0d13dd4e8f40
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=5.12 9.78 11.06
  container scbench-client cpu=0.00% mem=252KiB / 7.667GiB
  container leader-stall cpu=0.00% mem=550.5MiB / 7.667GiB
  container scdb-spare-dev cpu=0.00% mem=601.4MiB / 7.667GiB
machine state at end:
  load_average=17.26 17.72 18.14
  container scbench-client cpu=0.00% mem=1.863MiB / 7.667GiB
  container leader-stall cpu=0.00% mem=548.5MiB / 7.667GiB
  container scdb-spare-dev cpu=0.00% mem=597.8MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.97 6.60 6.58 1/780 20
    swap_total_kb=1048572 swap_used_kb=462964 swap_pages_in_sample=0 (2 s)
      (462964 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=6890288 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-3 (4 logical CPUs on 4 physical cores)
    client_cpus=4-7 (4 logical CPUs on 4 physical cores)
    numa: no node information (a single node, or not exposed)
    container leader-stall (shardcoredb-dev, paused): not part of this harness, not touched
    container scdb-xshard-dev (shardcoredb-dev, exited): not part of this harness, not touched
    container scdb-spare-dev (shardcoredb-dev, paused): not part of this harness, not touched
    container lin-membership (shardcoredb-dev, exited): not part of this harness, not touched
  warnings: 0
  waited 60s for the load average before this report
```
