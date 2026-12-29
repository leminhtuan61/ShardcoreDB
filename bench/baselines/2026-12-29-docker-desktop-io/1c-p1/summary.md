# Baseline io-1c-p1

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 1-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 189,604 | 189,604 | ±2.3% (4.5%) | 0.775 | 1.415 | 1.927 | ±3.1% (6.2%) | 80 | 0.99 | 27% |
| shardcoredb-base | 0 | 1 | 183,034 | 183,034 | ±1.6% (3.2%) | 0.807 | 1.095 | 1.815 | ±7.6% (15.1%) | 80 | 0.99 | 28% |
| valkey-io1 | 0 | 1 | 129,177 | 129,177 | ±2.3% (4.6%) | 1.127 | 2.223 | 3.631 | ±16.8% (33.6%) | 128 | 0.99 | 24% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 188,852 | 188,852 | ±1.3% (2.7%) | 0.775 | 1.375 | 1.879 | ±7.2% (14.4%) | 80 | 0.99 | 27% |
| shardcoredb-base | 0 | 1 | 183,144 | 183,144 | ±3.4% (6.7%) | 0.807 | 1.119 | 2.143 | ±12.4% (24.7%) | 80 | 0.99 | 28% |
| valkey-io1 | 0 | 1 | 120,097 | 120,097 | ±1.7% (3.5%) | 1.207 | 2.399 | 2.911 | ±22.2% (44.4%) | 128 | 0.99 | 22% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 189,517 | 189,517 | ±0.8% (1.5%) | 0.775 | 1.391 | 1.895 | ±12.9% (25.8%) | 80 | 0.99 | 27% |
| shardcoredb-base | 0 | 1 | 185,300 | 185,300 | ±0.6% (1.2%) | 0.791 | 1.135 | 2.111 | ±11.6% (23.2%) | 80 | 0.99 | 28% |
| valkey-io1 | 0 | 1 | 130,337 | 130,337 | ±1.5% (3.1%) | 1.103 | 2.223 | 3.231 | ±15.9% (31.8%) | 128 | 0.98 | 24% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 79.6 | 82 | ±0.1% (0.1%) | 208,208 |
| shardcoredb-base | 1.8 | 79.9 | 82 | ±0.1% (0.1%) | 188,467 |
| valkey-io1 | 11.5 | 129.7 | 124 | ±0.1% (0.2%) | 119,179 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.13 | 0.85 | 3 | 6 |
| get | shardcoredb-base | 0.13 | 0.85 | 4 | 6 |
| get | valkey-io1 | 0.23 | 0.76 | 3 | 6 |
| set | shardcoredb | 0.15 | 0.84 | 3 | 6 |
| set | shardcoredb-base | 0.16 | 0.83 | 4 | 6 |
| set | valkey-io1 | 0.28 | 0.70 | 3 | 7 |
| mixed | shardcoredb | 0.15 | 0.83 | 4 | 6 |
| mixed | shardcoredb-base | 0.16 | 0.83 | 4 | 6 |
| mixed | valkey-io1 | 0.25 | 0.74 | 3 | 7 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: 2 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/set: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io1/set: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=io-1c-p1
date_utc=2026-12-29T00:27:03Z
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
server_cpus=0 client_cpus=1-7 single_cpu(redis-1t)=0
threads: redis-1t_io=1 redis_io=2 valkey_io=1 valkey_io_sweep=off valkey-cluster_nodes=1 dragonfly=1 shardcoredb=1 kevy=1 memtier=6
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=1 duration=30 warmup=10 runs=3 profile=hw
tests: get set mixed (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base valkey-io1
source: 250e49b0b90b7e9551d44e2dfafdaff0522bc739
shardcoredb binaries (sha256): shardcoredb=1844311783e9bf0f9aa25019164c321e97a9e8ff3592729f85aca06e02498552 shardcoredb-base=b9a28a0d0ab28d5926d7389304478ddbc8d12a7877994931be6b92fd95c8cad2
shardcoredb-base: ref=main commit=c56622c4d740ce0bb449d3e1b9dae3a515e48e1d
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb-base:local sha256:20d122fbdb67a8be3e91651d6939c4bfc381351adf5bba8bff7e93ebb4d12f19
  scbench-shardcoredb:local sha256:31a56f3d87d58d0c74d1e4823883f1a88f2be299e7f9644e3c0fac193f30fad5
  scbench-tools:local sha256:c5fed232622bc1227394f67aaddc1ef4f32a71e6f00588d9ace5d8658b18baf7
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=4.68 6.20 6.89
  container scbench-client cpu=0.00% mem=252KiB / 7.667GiB
machine state at end:
  load_average=7.90 5.72 5.73
  container scbench-client cpu=0.00% mem=476KiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.08 0.68 2.53 1/630 20
    swap_total_kb=1048572 swap_used_kb=296160 swap_pages_in_sample=0 (2 s)
      (296160 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7238232 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0 (1 logical CPUs on 1 physical cores)
    client_cpus=1-7 (7 logical CPUs on 7 physical cores)
    numa: no node information (a single node, or not exposed)
    container scdb-dev-perf-io (shardcoredb-dev, exited): not part of this harness, not touched
  warnings: 0
```
