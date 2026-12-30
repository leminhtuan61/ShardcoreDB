# Baseline combined-1c-p1

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 1-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

Not run, because the server does not implement the command:

- shardcoredb-base/mset16: server replied `-ERR unknown command 'MSET', with args beginning with: 'scbench:probe' 'x' 'scbench:probe2' 'y'`

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 197,943 | 197,943 | ±5.0% (10.0%) | 0.751 | 1.239 | 1.639 | ±13.0% (26.1%) | 80 | 0.99 | 28% |
| shardcoredb-base | 0 | 1 | 190,964 | 190,964 | ±6.0% (12.0%) | 0.775 | 1.031 | 1.823 | ±10.5% (21.1%) | 80 | 0.99 | 28% |
| valkey-io1 | 0 | 1 | 131,576 | 131,576 | ±0.7% (1.3%) | 1.103 | 2.175 | 2.575 | ±5.0% (9.9%) | 127 | 0.99 | 24% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 198,348 | 198,348 | ±4.4% (8.9%) | 0.743 | 1.359 | 1.791 | ±5.1% (10.2%) | 80 | 0.99 | 28% |
| shardcoredb-base | 0 | 1 | 191,023 | 191,023 | ±6.3% (12.6%) | 0.775 | 0.983 | 1.591 | ±8.8% (17.6%) | 80 | 0.99 | 29% |
| valkey-io1 | 0 | 1 | 123,865 | 123,865 | ±0.2% (0.3%) | 1.175 | 2.319 | 2.591 | ±1.5% (3.1%) | 127 | 0.99 | 23% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 193,496 | 193,496 | ±5.5% (10.9%) | 0.759 | 1.159 | 1.919 | ±9.2% (18.4%) | 80 | 0.99 | 29% |
| shardcoredb-base | 0 | 1 | 189,662 | 189,662 | ±6.5% (13.0%) | 0.775 | 1.087 | 2.095 | ±16.6% (33.3%) | 80 | 0.99 | 28% |
| valkey-io1 | 0 | 1 | 131,264 | 131,264 | ±0.6% (1.2%) | 1.111 | 2.175 | 2.479 | ±2.9% (5.8%) | 128 | 0.99 | 24% |

## get-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 216,562 | 216,562 | ±6.1% (12.2%) | 0.679 | 1.199 | 1.655 | ±2.4% (4.8%) | 153 | 0.99 | 31% |
| shardcoredb-base | 0 | 1 | 208,427 | 208,427 | ±5.2% (10.3%) | 0.703 | 0.983 | 1.655 | ±5.7% (11.4%) | 153 | 0.99 | 31% |
| valkey-io1 | 0 | 1 | 141,254 | 141,254 | ±0.9% (1.9%) | 1.031 | 2.039 | 2.367 | ±23.3% (46.6%) | 243 | 0.99 | 26% |

## get-zipf-e1.5

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 211,382 | 211,382 | ±4.1% (8.2%) | 0.695 | 1.159 | 1.783 | ±5.2% (10.3%) | 153 | 0.99 | 31% |
| shardcoredb-base | 0 | 1 | 206,974 | 206,974 | ±6.1% (12.1%) | 0.719 | 1.023 | 1.623 | ±8.7% (17.4%) | 153 | 0.99 | 31% |
| valkey-io1 | 0 | 1 | 138,053 | 138,053 | ±0.5% (1.0%) | 1.055 | 2.111 | 2.367 | ±6.2% (12.4%) | 243 | 0.99 | 26% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 112,844 | 112,844 | ±3.6% (7.2%) | 1.255 | 2.607 | 3.199 | ±14.6% (29.1%) | 80 | 0.99 | 24% |
| shardcoredb-base | 0 | 1 | 88,501 | 88,501 | ±4.1% (8.3%) | 1.663 | 2.719 | 3.439 | ±12.9% (25.8%) | 80 | 0.99 | 20% |
| valkey-io1 | 0 | 1 | 97,488 | 97,488 | ±0.6% (1.1%) | 1.471 | 2.895 | 3.295 | ±2.9% (5.8%) | 128 | 0.99 | 24% |

## mixed-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 215,583 | 215,583 | ±5.3% (10.7%) | 0.687 | 1.135 | 1.623 | ±9.3% (18.5%) | 153 | 0.99 | 31% |
| shardcoredb-base | 0 | 1 | 213,208 | 213,208 | ±7.2% (14.5%) | 0.695 | 1.071 | 1.703 | ±12.5% (24.9%) | 153 | 0.99 | 32% |
| valkey-io1 | 0 | 1 | 140,472 | 140,472 | ±0.3% (0.6%) | 1.039 | 2.039 | 2.367 | ±4.3% (8.6%) | 243 | 0.99 | 26% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 89,485 | 89,485 | ±3.0% (6.1%) | 1.607 | 3.247 | 3.871 | ±7.2% (14.4%) | 218 | 0.99 | 19% |
| valkey-io1 | 0 | 1 | 69,181 | 69,181 | ±0.4% (0.9%) | 2.031 | 4.047 | 5.151 | ±6.9% (13.9%) | 300 | 0.99 | 17% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 79.9 | 82 | ±0.1% (0.1%) | 200,441 |
| shardcoredb-base | 1.8 | 79.8 | 82 | ±0.4% (0.8%) | 190,563 |
| valkey-io1 | 11.5 | 129.6 | 124 | ±0.1% (0.2%) | 120,354 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.13 | 0.85 | 2 | 6 |
| get | shardcoredb-base | 0.14 | 0.85 | 3 | 7 |
| get | valkey-io1 | 0.22 | 0.77 | 2 | 8 |
| set | shardcoredb | 0.12 | 0.87 | 4 | 7 |
| set | shardcoredb-base | 0.15 | 0.84 | 3 | 6 |
| set | valkey-io1 | 0.26 | 0.73 | 2 | 7 |
| mixed | shardcoredb | 0.14 | 0.85 | 3 | 6 |
| mixed | shardcoredb-base | 0.12 | 0.87 | 4 | 7 |
| mixed | valkey-io1 | 0.22 | 0.77 | 2 | 8 |
| get-hot | shardcoredb | 0.07 | 0.92 | 4 | 7 |
| get-hot | shardcoredb-base | 0.06 | 0.93 | 3 | 6 |
| get-hot | valkey-io1 | 0.18 | 0.81 | 2 | 7 |
| get-zipf-e1.5 | shardcoredb | 0.08 | 0.91 | 3 | 6 |
| get-zipf-e1.5 | shardcoredb-base | 0.06 | 0.93 | 4 | 7 |
| get-zipf-e1.5 | valkey-io1 | 0.18 | 0.81 | 2 | 8 |
| mget16 | shardcoredb | 0.46 | 0.53 | 3 | 7 |
| mget16 | shardcoredb-base | 0.55 | 0.44 | 3 | 6 |
| mget16 | valkey-io1 | 0.39 | 0.60 | 2 | 7 |
| mixed-hot | shardcoredb | 0.06 | 0.93 | 3 | 6 |
| mixed-hot | shardcoredb-base | 0.06 | 0.93 | 4 | 7 |
| mixed-hot | valkey-io1 | 0.18 | 0.81 | 3 | 8 |
| mset16 | shardcoredb | 0.56 | 0.43 | 3 | 7 |
| mset16 | valkey-io1 | 0.53 | 0.45 | 2 | 7 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io1/mixed: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io1/get-hot: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io1/mget16: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io1/mixed-hot: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=combined-1c-p1
date_utc=2026-12-30T06:57:19Z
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
tests: get set mixed mget16 get-zipf-e1.5 get-hot mixed-hot mset16 (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=1000000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base valkey-io1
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
  load_average=4.02 6.76 8.43
  container scbench-client cpu=0.00% mem=308KiB / 7.667GiB
  container rtl-load cpu=0.00% mem=85.35MiB / 7.667GiB
  container rtl-a cpu=0.00% mem=719.3MiB / 7.667GiB
machine state at end:
  load_average=4.59 5.09 5.26
  container scbench-client cpu=0.00% mem=8.297MiB / 7.667GiB
  container rtl-load cpu=0.00% mem=85.35MiB / 7.667GiB
  container rtl-a cpu=0.00% mem=719.3MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.84 6.12 7.26 1/719 20
    swap_total_kb=1048572 swap_used_kb=470152 swap_pages_in_sample=0 (2 s)
      (470152 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=6935300 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0 (1 logical CPUs on 1 physical cores)
    client_cpus=1-7 (7 logical CPUs on 7 physical cores)
    numa: no node information (a single node, or not exposed)
    container rtl-load (shardcoredb-dev, paused): not part of this harness, not touched
    container rtl-a (shardcoredb-dev, paused): not part of this harness, not touched
  warnings: 0
  waited 75s for the load average before this report
```
