# Baseline combined-1c-p16

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 1-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

Not run, because the server does not implement the command:

- shardcoredb-base/mset16: server replied `-ERR unknown command 'MSET', with args beginning with: 'scbench:probe' 'x' 'scbench:probe2' 'y'`

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 1,917,317 | 1,917,317 | ±1.3% (2.7%) | 1.159 | 2.463 | 2.943 | ±8.0% (16.0%) | 80 | 0.99 | 30% |
| shardcoredb-base | 0 | 1 | 1,270,463 | 1,270,463 | ±1.5% (3.0%) | 1.831 | 3.135 | 4.191 | ±2.6% (5.3%) | 80 | 0.99 | 20% |
| valkey-io1 | 0 | 1 | 1,217,570 | 1,217,570 | ±1.5% (2.9%) | 1.839 | 3.631 | 4.223 | ±10.0% (20.0%) | 128 | 0.99 | 21% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 1,757,189 | 1,757,189 | ±1.9% (3.8%) | 1.215 | 2.687 | 3.343 | ±18.8% (37.5%) | 80 | 0.99 | 31% |
| shardcoredb-base | 0 | 1 | 1,262,705 | 1,262,705 | ±1.1% (2.3%) | 1.799 | 3.279 | 4.063 | ±8.1% (16.2%) | 80 | 0.99 | 23% |
| valkey-io1 | 0 | 1 | 762,400 | 762,400 | ±1.1% (2.3%) | 2.783 | 5.535 | 7.423 | ±8.2% (16.5%) | 128 | 0.99 | 15% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 1,886,181 | 1,886,181 | ±1.7% (3.5%) | 1.143 | 2.495 | 3.071 | ±7.3% (14.6%) | 80 | 0.99 | 31% |
| shardcoredb-base | 0 | 1 | 1,281,741 | 1,281,741 | ±0.9% (1.7%) | 1.799 | 3.199 | 3.967 | ±2.0% (4.0%) | 80 | 0.99 | 22% |
| valkey-io1 | 0 | 1 | 1,141,281 | 1,141,281 | ±1.5% (3.0%) | 1.919 | 3.775 | 4.959 | ±31.2% (62.4%) | 128 | 0.99 | 21% |

## get-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 2,475,666 | 2,475,666 | ±1.2% (2.4%) | 0.887 | 1.919 | 2.383 | ±7.2% (14.4%) | 157 | 0.99 | 38% |
| shardcoredb-base | 0 | 1 | 2,613,599 | 2,613,599 | ±2.1% (4.3%) | 0.879 | 1.775 | 2.447 | ±16.9% (33.8%) | 157 | 0.99 | 42% |
| valkey-io1 | 0 | 1 | 1,410,580 | 1,410,580 | ±1.6% (3.2%) | 1.583 | 3.103 | 3.695 | ±4.8% (9.7%) | 243 | 0.99 | 24% |

## get-zipf-e1.5

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 2,352,917 | 2,352,917 | ±1.2% (2.3%) | 0.903 | 2.023 | 3.423 | ±23.5% (47.1%) | 157 | 0.99 | 38% |
| shardcoredb-base | 0 | 1 | 2,442,484 | 2,442,484 | ±1.2% (2.4%) | 0.935 | 1.887 | 2.207 | ±4.6% (9.2%) | 157 | 0.99 | 40% |
| valkey-io1 | 0 | 1 | 1,336,374 | 1,336,374 | ±0.9% (1.8%) | 1.647 | 3.279 | 3.903 | ±16.2% (32.4%) | 243 | 0.99 | 24% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 241,824 | 241,824 | ±2.6% (5.2%) | 10.495 | 14.783 | 22.783 | ±19.5% (39.0%) | 84 | 0.99 | 20% |
| shardcoredb-base | 0 | 1 | 163,036 | 163,036 | ±1.1% (2.2%) | 14.591 | 20.991 | 26.495 | ±27.5% (55.0%) | 84 | 0.99 | 13% |
| valkey-io1 | 0 | 1 | 260,766 | 260,766 | ±1.3% (2.6%) | 9.215 | 12.159 | 22.655 | ±14.5% (29.1%) | 129 | 0.99 | 24% |

## mixed-hot

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 2,431,244 | 2,431,244 | ±1.6% (3.2%) | 0.871 | 1.967 | 2.607 | ±5.9% (11.8%) | 157 | 0.99 | 40% |
| shardcoredb-base | 0 | 1 | 2,603,989 | 2,603,989 | ±2.2% (4.4%) | 0.855 | 1.807 | 2.591 | ±19.2% (38.4%) | 157 | 0.99 | 44% |
| valkey-io1 | 0 | 1 | 1,339,431 | 1,339,431 | ±1.0% (2.0%) | 1.631 | 3.167 | 3.807 | ±4.2% (8.4%) | 243 | 0.99 | 24% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 150,597 | 150,597 | ±2.0% (4.0%) | 17.023 | 23.807 | 51.199 | ±22.1% (44.2%) | 230 | 0.99 | 13% |
| valkey-io1 | 0 | 1 | 131,865 | 131,865 | ±0.5% (1.1%) | 18.047 | 23.935 | 45.567 | ±1.4% (2.8%) | 300 | 0.99 | 12% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 79.8 | 82 | ±0.1% (0.1%) | 1,330,445 |
| shardcoredb-base | 1.8 | 80.0 | 82 | ±0.1% (0.1%) | 1,410,695 |
| valkey-io1 | 11.5 | 130.5 | 125 | ±0.1% (0.2%) | 554,281 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.42 | 0.57 | 3 | 6 |
| get | shardcoredb-base | 0.59 | 0.40 | 3 | 7 |
| get | valkey-io1 | 0.50 | 0.48 | 2 | 8 |
| set | shardcoredb | 0.46 | 0.53 | 3 | 7 |
| set | shardcoredb-base | 0.59 | 0.40 | 2 | 6 |
| set | valkey-io1 | 0.65 | 0.33 | 2 | 7 |
| mixed | shardcoredb | 0.43 | 0.56 | 3 | 6 |
| mixed | shardcoredb-base | 0.58 | 0.41 | 3 | 7 |
| mixed | valkey-io1 | 0.54 | 0.45 | 2 | 8 |
| get-hot | shardcoredb | 0.29 | 0.69 | 5 | 6 |
| get-hot | shardcoredb-base | 0.24 | 0.75 | 5 | 7 |
| get-hot | valkey-io1 | 0.47 | 0.52 | 2 | 7 |
| get-zipf-e1.5 | shardcoredb | 0.29 | 0.70 | 4 | 7 |
| get-zipf-e1.5 | shardcoredb-base | 0.27 | 0.71 | 3 | 7 |
| get-zipf-e1.5 | valkey-io1 | 0.49 | 0.50 | 2 | 8 |
| mget16 | shardcoredb | 0.86 | 0.13 | 3 | 7 |
| mget16 | shardcoredb-base | 0.91 | 0.07 | 3 | 6 |
| mget16 | valkey-io1 | 0.84 | 0.15 | 15 | 20 |
| mixed-hot | shardcoredb | 0.30 | 0.68 | 5 | 7 |
| mixed-hot | shardcoredb-base | 0.22 | 0.77 | 5 | 6 |
| mixed-hot | valkey-io1 | 0.50 | 0.49 | 2 | 8 |
| mset16 | shardcoredb | 0.88 | 0.10 | 3 | 6 |
| mset16 | valkey-io1 | 0.91 | 0.08 | 15 | 20 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- valkey-io1/get: 1 of 3 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=combined-1c-p16
date_utc=2026-12-30T07:52:40Z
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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=16 duration=30 warmup=10 runs=3 profile=hw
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
  load_average=5.67 12.71 10.05
  container scbench-client cpu=0.00% mem=256KiB / 7.667GiB
  container rtl-load cpu=0.00% mem=24.87MiB / 7.667GiB
  container rtl-a cpu=0.00% mem=514.5MiB / 7.667GiB
machine state at end:
  load_average=8.05 5.57 5.38
  container scbench-client cpu=0.00% mem=712KiB / 7.667GiB
  container rtl-load cpu=0.00% mem=24.87MiB / 7.667GiB
  container rtl-a cpu=0.00% mem=514.5MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.91 5.97 6.17 1/716 20
    swap_total_kb=1048572 swap_used_kb=465800 swap_pages_in_sample=0 (2 s)
      (465800 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7267048 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0 (1 logical CPUs on 1 physical cores)
    client_cpus=1-7 (7 logical CPUs on 7 physical cores)
    numa: no node information (a single node, or not exposed)
    container rtl-load (shardcoredb-dev, paused): not part of this harness, not touched
    container rtl-a (shardcoredb-dev, paused): not part of this harness, not touched
  warnings: 0
```
