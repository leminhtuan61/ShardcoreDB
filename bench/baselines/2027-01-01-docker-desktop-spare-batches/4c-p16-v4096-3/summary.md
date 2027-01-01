# Baseline spare-4c-p16-v4096-b

6 run(s); key 16B, value 4096B, 250,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 489,585 | 122,396 | ±12.1% (24.2%) | 4.071 | 19.071 | 84.735 | ±47.4% (94.7%) | 1151 | 3.04 | 76% |
| shardcoredb-base | 0-3 | 4 | 447,767 | 111,942 | ±4.5% (8.9%) | 4.575 | 17.855 | 81.407 | ±23.8% (47.7%) | 1119 | 2.93 | 68% |
| shardcoredb-base2 | 0-3 | 4 | 484,936 | 121,234 | ±9.1% (18.1%) | 3.999 | 20.927 | 83.199 | ±18.2% (36.4%) | 1172 | 3.04 | 77% |
| shardcoredb-base3 | 0-3 | 4 | 449,390 | 112,347 | ±6.7% (13.3%) | 4.399 | 20.415 | 99.071 | ±9.3% (18.6%) | 1132 | 2.95 | 70% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 520,811 | 130,203 | ±8.1% (16.2%) | 3.863 | 16.703 | 60.671 | ±51.5% (103.1%) | 1149 | 3.10 | 76% |
| shardcoredb-base | 0-3 | 4 | 463,439 | 115,860 | ±4.3% (8.7%) | 4.335 | 18.943 | 80.895 | ±30.2% (60.3%) | 1118 | 3.00 | 68% |
| shardcoredb-base2 | 0-3 | 4 | 499,410 | 124,852 | ±8.8% (17.6%) | 3.903 | 19.327 | 83.455 | ±28.9% (57.9%) | 1175 | 3.08 | 75% |
| shardcoredb-base3 | 0-3 | 4 | 488,933 | 122,233 | ±9.5% (18.9%) | 4.111 | 17.471 | 81.919 | ±44.0% (88.0%) | 1130 | 3.04 | 72% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 1091.1 | 4569 | ±0.9% (1.9%) | 204,440 |
| shardcoredb-base | 1.8 | 1076.5 | 4508 | ±0.1% (0.2%) | 238,101 |
| shardcoredb-base2 | 1.7 | 1103.0 | 4619 | ±1.0% (2.1%) | 229,909 |
| shardcoredb-base3 | 1.8 | 1085.2 | 4544 | ±0.1% (0.1%) | 260,467 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 1.64 | 1.40 | 4,935 | 195 |
| get | shardcoredb-base | 1.50 | 1.44 | 8,592 | 139 |
| get | shardcoredb-base2 | 1.65 | 1.42 | 5,014 | 193 |
| get | shardcoredb-base3 | 1.55 | 1.42 | 7,224 | 167 |
| mixed | shardcoredb | 1.67 | 1.44 | 4,586 | 195 |
| mixed | shardcoredb-base | 1.58 | 1.43 | 7,546 | 156 |
| mixed | shardcoredb-base2 | 1.69 | 1.40 | 4,775 | 200 |
| mixed | shardcoredb-base3 | 1.62 | 1.40 | 6,637 | 171 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 78% of its cores - the row measures the client, not the server.
- shardcoredb/get: 1 of 6 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base2/get: memtier used 79% of its cores - the row measures the client, not the server.
- shardcoredb-base3/get: memtier used 73% of its cores - the row measures the client, not the server.
- shardcoredb-base3/get: 1 of 6 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed: memtier used 80% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed: 1 of 6 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base2/mixed: memtier used 78% of its cores - the row measures the client, not the server.
- shardcoredb-base2/mixed: 3 of 6 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base3/mixed: memtier used 73% of its cores - the row measures the client, not the server.
- shardcoredb-base3/mixed: 1 of 6 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=spare-4c-p16-v4096-b
date_utc=2027-01-01T01:07:03Z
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
workload: keys=250000 key_bytes=16 value_bytes=4096 ttl_seconds=3600 conns=150 pipeline=16 duration=30 warmup=10 runs=6 profile=hw
tests: get mixed (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=250000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base shardcoredb-base2 shardcoredb-base3
source: 1e65b979eac39ad50684d7f8f1a58330a8642ede
shardcoredb binaries (sha256): shardcoredb=c6b540a9279d55d3543cbacd57687c9a760288091e61acd15bb97394cf43befa shardcoredb-base=572523f955769ce568d629b3afc78f20f8ba83b86f30f325a75e2fc5cd0f3040 shardcoredb-base2=35ac127675d9800b48d092d830c4810db232cc01d6c96d5d006b4620b32a64a1 shardcoredb-base3=f6444a00900438b0c15d2c21650c4a79d0a3891a388e7a6ce2cf479339fbc12a
shardcoredb-base: ref=63641ef8d7cdc64079da0b6f990ede1f7a43b3d2 commit=63641ef8d7cdc64079da0b6f990ede1f7a43b3d2
shardcoredb-base2: ref=c18abffcbe1388592893d189c0219d005f7e2c1d commit=c18abffcbe1388592893d189c0219d005f7e2c1d
shardcoredb-base3: ref=ba4c7fe8cead4567340c44d456d388a9f9f46816 commit=ba4c7fe8cead4567340c44d456d388a9f9f46816
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-tools:local sha256:c5b6da6b2fbe3c659e356c8f1fa537f46cd0bee77a63266d5a4663aa0374c100
  scbench-valkey-cluster:9.2.2 not pulled
  scdb-spare-shardcoredb-base2:local sha256:6155449ddce58febfa193d03e0fa1d7554675ba634e47922d52f93f87cff8f01
  scdb-spare-shardcoredb-base3:local sha256:96b7ff9d6aed53ff9c50ade589a93ad9a0b7395fb9a48f5884d549f40fcbde01
  scdb-spare-shardcoredb-base:local sha256:8a2782546b2d4e89a91dd63c1814cb098dc0eb5c189d4093fc86a206904883f7
  scdb-spare-shardcoredb-features:local not pulled
  scdb-spare-shardcoredb:local sha256:95a3635cb4450c4649159d548080a32a4bf4a3f950a7399a00ad0d13dd4e8f40
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=6.22 13.45 20.50
  container scbench-client cpu=0.00% mem=472KiB / 7.667GiB
  container scdb-evict-dev cpu=0.00% mem=88MiB / 7.667GiB
  container scdb-snapstall-dev cpu=0.00% mem=48.29MiB / 4GiB
  container scdb-review114-dev cpu=0.00% mem=31.86MiB / 3GiB
  container scdb-spare-check cpu=0.00% mem=129.9MiB / 7.667GiB
  container scdb-dtypes-dev cpu=0.00% mem=192.9MiB / 7.667GiB
  container leader-stall cpu=0.00% mem=681.5MiB / 7.667GiB
  container scdb-spare-dev cpu=0.00% mem=99.23MiB / 7.667GiB
machine state at end:
  load_average=13.28 25.98 26.41
  container scbench-client cpu=0.00% mem=8.434MiB / 7.667GiB
  container scdb-snapstall-dev cpu=0.00% mem=48.3MiB / 4GiB
  container scdb-review114-dev cpu=0.00% mem=31.86MiB / 3GiB
  container scdb-spare-check cpu=0.00% mem=129.9MiB / 7.667GiB
  container scdb-dtypes-dev cpu=0.00% mem=192.9MiB / 7.667GiB
  container leader-stall cpu=0.00% mem=681.5MiB / 7.667GiB
  container scdb-spare-dev cpu=0.00% mem=99.23MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.53 4.73 12.80 1/796 20
    swap_total_kb=1048572 swap_used_kb=486380 swap_pages_in_sample=0 (2 s)
      (486380 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7055584 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-3 (4 logical CPUs on 4 physical cores)
    client_cpus=4-7 (4 logical CPUs on 4 physical cores)
    numa: no node information (a single node, or not exposed)
    container scdb-evict-dev (shardcoredb-dev, paused): not part of this harness, not touched
    container scdb-snapstall-dev (shardcoredb-dev, paused): not part of this harness, not touched
    container scdb-review114-dev (shardcoredb-dev, paused): not part of this harness, not touched
    container scdb-spare-check (shardcoredb-dev, paused): not part of this harness, not touched
    container scdb-dtypes-dev (shardcoredb-dev, paused): not part of this harness, not touched
    container scdb-evict-diff (shardcoredb-dev, exited): not part of this harness, not touched
    container leader-stall (shardcoredb-dev, paused): not part of this harness, not touched
    container scdb-xshard-dev (shardcoredb-dev, exited): not part of this harness, not touched
    container scdb-spare-dev (shardcoredb-dev, paused): not part of this harness, not touched
    container lin-membership (shardcoredb-dev, exited): not part of this harness, not touched
  warnings: 0
```
