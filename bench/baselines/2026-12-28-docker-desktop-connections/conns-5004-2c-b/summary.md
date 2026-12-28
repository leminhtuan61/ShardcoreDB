# Baseline conns-5004-2c-b

3 run(s); key 16B, value 32B, 1,000,800 keys with TTL; 5004 connections (6 threads x 834), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 250,567 | 125,284 | ±0.9% (1.8%) | 23.039 | 45.823 | 89.087 | ±23.5% (47.0%) | 101 | 1.90 | 67% |
| valkey-io2 | 0-1 | 2 | 120,273 | 60,136 | ±0.2% (0.4%) | 39.167 | 78.335 | 114.687 | ±32.7% (65.5%) | 145 | 1.93 | 36% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 252,159 | 126,079 | ±1.9% (3.7%) | 23.167 | 43.519 | 82.431 | ±22.2% (44.3%) | 101 | 1.90 | 67% |
| valkey-io2 | 0-1 | 2 | 111,359 | 55,680 | ±2.4% (4.8%) | 42.239 | 91.647 | 268.287 | ±43.7% (87.4%) | 146 | 1.95 | 37% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 90.5 | 93 | ±1.1% (2.3%) | 260,784 |
| valkey-io2 | 13.0 | 154.6 | 148 | ±1.3% (2.6%) | 108,653 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.25 | 1.65 | 117 | 13 |
| get | valkey-io2 | 0.67 | 1.26 | 53 | 9 |
| set | shardcoredb | 0.25 | 1.64 | 114 | 14 |
| set | valkey-io2 | 0.72 | 1.23 | 54 | 20 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## environment

```
run_id=conns-5004-2c-b
date_utc=2026-12-28T04:56:06Z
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
workload: keys=1000800 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=5004 pipeline=1 duration=30 warmup=10 runs=3 profile=hw
tests: get set (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 churn_requests=4)
valkey_maxclients=20000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb valkey-io2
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
  load_average=2.77 5.31 6.69
  container scbench-client cpu=0.00% mem=256KiB / 7.667GiB
machine state at end:
  load_average=5.97 6.41 6.76
  container scbench-client cpu=0.00% mem=392KiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.78 2.49 3.63 2/629 20
    swap_total_kb=1048572 swap_used_kb=295392 swap_pages_in_sample=0 (2 s)
      (295392 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7063340 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    containers: none
  warnings: 0
  waited 75s for the load average before this report
```
