# Baseline repeat-spare-2c-p16

5 run(s); key 16B, value 4096B, 250,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 270,464 | 135,232 | ±28.8% (57.7%) | 7.167 | 41.727 | 143.359 | ±25.3% (50.5%) | 1075 | 1.77 | 33% |
| shardcoredb-base | 0-1 | 2 | 245,170 | 122,585 | ±51.8% (103.5%) | 7.583 | 45.055 | 143.359 | ±81.1% (162.3%) | 1080 | 1.77 | 32% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 198,761 | 99,380 | ±46.0% (91.9%) | 7.423 | 67.071 | 228.351 | ±45.6% (91.1%) | 1071 | 1.84 | 24% |
| shardcoredb-base | 0-1 | 2 | 187,761 | 93,880 | ±42.0% (84.0%) | 8.127 | 80.895 | 187.391 | ±76.9% (153.8%) | 1078 | 1.88 | 21% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 199,795 | 99,897 | ±54.0% (108.1%) | 7.967 | 59.647 | 141.311 | ±66.3% (132.5%) | 1073 | 1.83 | 28% |
| shardcoredb-base | 0-1 | 2 | 167,816 | 83,908 | ±39.8% (79.5%) | 9.663 | 74.239 | 184.319 | ±51.4% (102.7%) | 1081 | 1.85 | 27% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 5,682 | 2,841 | ±37.3% (74.5%) | 380.927 | 1236.991 | 1556.479 | ±73.2% (146.4%) | 1117 | 1.42 | 7% |
| shardcoredb-base | 0-1 | 2 | 4,941 | 2,471 | ±7.3% (14.7%) | 425.983 | 1196.031 | 1359.871 | ±24.9% (49.9%) | 1107 | 1.42 | 6% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 15,168 | 7,584 | ±43.7% (87.5%) | 143.359 | 569.343 | 999.423 | ±72.4% (144.8%) | 2037 | 1.91 | 22% |
| shardcoredb-base | 0-1 | 2 | 16,118 | 8,059 | ±8.8% (17.6%) | 134.143 | 458.751 | 860.159 | ±21.2% (42.3%) | 2036 | 1.92 | 22% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 1039.1 | 4351 | ±0.1% (0.1%) | 104,825 |
| shardcoredb-base | 1.8 | 1041.0 | 4359 | ±0.4% (0.8%) | 96,651 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.95 | 0.82 | 968 | 68 |
| get | shardcoredb-base | 1.00 | 0.78 | 869 | 57 |
| set | shardcoredb | 1.19 | 0.69 | 154 | 61 |
| set | shardcoredb-base | 1.24 | 0.64 | 137 | 52 |
| mixed | shardcoredb | 1.22 | 0.61 | 487 | 65 |
| mixed | shardcoredb-base | 1.27 | 0.58 | 358 | 62 |
| mget16 | shardcoredb | 0.96 | 0.46 | 92 | 43 |
| mget16 | shardcoredb-base | 0.95 | 0.47 | 90 | 47 |
| mset16 | shardcoredb | 1.15 | 0.76 | 28 | 58 |
| mset16 | shardcoredb-base | 1.15 | 0.78 | 41 | 61 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb-base/get: 1 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mixed: 2 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=repeat-spare-2c-p16
date_utc=2026-12-31T20:12:48Z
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
workload: keys=250000 key_bytes=16 value_bytes=4096 ttl_seconds=3600 conns=150 pipeline=16 duration=30 warmup=10 runs=5 profile=hw
tests: get set mixed mget16 mset16 (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=250000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base
source: ea5c8c3869ac007abd06e01106a35c2c64ed49fe
shardcoredb binaries (sha256): shardcoredb=d287d32fb93527c01ff11e01efa9af9d7820d72cf8847352c1b07d70d7776217 shardcoredb-base=c65fdfba46a68b7d219301933f681e1eee1d252301bd337fdbc5dcae4edeaae2
shardcoredb-base: ref=9e2a9758c819ca8677eee5003e739c4749b1624d commit=9e2a9758c819ca8677eee5003e739c4749b1624d
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb-base:local sha256:aab7d0a4ea44dab778b1d4f807c6b106106f0cfbf5a35367984ee77f37a68718
  scbench-shardcoredb:local sha256:5016de3340ad73989c4ed86c14f8ee0933e2e4305a5a9e9029e916167fbf363b
  scbench-tools:local sha256:c5b6da6b2fbe3c659e356c8f1fa537f46cd0bee77a63266d5a4663aa0374c100
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=4.35 7.80 11.17
  container scbench-client cpu=0.00% mem=300KiB / 7.667GiB
  container scdb-evict-dev cpu=0.00% mem=341MiB / 7.667GiB
  container scdb-dtypes-dev cpu=0.00% mem=316.1MiB / 7.667GiB
  container leader-stall cpu=0.00% mem=491.2MiB / 7.667GiB
  container scdb-spare-dev cpu=100.28% mem=978.6MiB / 7.667GiB
machine state at end:
  load_average=8.18 8.87 9.64
  container scbench-client cpu=0.00% mem=9.207MiB / 7.667GiB
  container scdb-evict-dev cpu=0.00% mem=337.6MiB / 7.667GiB
  container scdb-dtypes-dev cpu=0.00% mem=312.9MiB / 7.667GiB
  container leader-stall cpu=0.00% mem=489.3MiB / 7.667GiB
  container scdb-spare-dev cpu=101.88% mem=956.4MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=1.07 7.95 13.26 2/919 20
    swap_total_kb=1048572 swap_used_kb=473480 swap_pages_in_sample=0 (2 s)
      (473480 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=6299220 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    container scdb-evict-dev (shardcoredb-dev, paused): not part of this harness, not touched
    container scdb-dtypes-dev (shardcoredb-dev, paused): not part of this harness, not touched
    container leader-stall (shardcoredb-dev, paused): not part of this harness, not touched
    container scdb-xshard-dev (shardcoredb-dev, exited): not part of this harness, not touched
    container scdb-spare-dev (shardcoredb-dev, paused): not part of this harness, not touched
    container lin-membership (shardcoredb-dev, exited): not part of this harness, not touched
  warnings: 0
```
