# Baseline combined-afterdel-2

1 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 307,399 | 153,699 | n/a | 0.471 | 1.279 | 2.735 | n/a | 122 | 1.93 | 65% |

## del1

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 248,845 | 124,422 | n/a | 0.511 | 2.559 | 10.687 | n/a | 118 | 1.69 | 57% |

## del16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 155,817 | 77,909 | n/a | 0.919 | 1.775 | 2.303 | n/a | 122 | 1.36 | 36% |

## del4

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 227,528 | 113,764 | n/a | 0.615 | 1.375 | 3.007 | n/a | 117 | 1.48 | 44% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 125,116 | 62,558 | n/a | 1.111 | 2.511 | 6.783 | n/a | 122 | 1.68 | 37% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 85.0 | 87 | n/a | 301,888 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.20 | 1.73 | 245 | 30 |
| del1 | shardcoredb | 0.37 | 1.31 | 677 | 34 |
| del16 | shardcoredb | 0.66 | 0.70 | 2,043 | 32 |
| del4 | shardcoredb | 0.45 | 1.03 | 1,757 | 20 |
| mget16 | shardcoredb | 0.90 | 0.78 | 4,090 | 25 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: 1 of 1 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=combined-afterdel-2
date_utc=2026-12-30T14:09:44Z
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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=1 duration=30 warmup=10 runs=1 profile=hw
tests: del1 del4 del16 get mget16 (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=2400000 tag_keys=1000000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb
source: 77b89feba05e738a6d502e2749f032a5b214d397
shardcoredb binaries (sha256): shardcoredb=54124d9851ac4a46dd0e7e99b08965e5eff04c00e70c3ab5ac0e031b37d60356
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
  load_average=5.27 7.34 13.35
  container scbench-client cpu=0.00% mem=252KiB / 7.667GiB
  container bp-outlier cpu=0.00% mem=358.6MiB / 7.667GiB
  container membership-storage cpu=0.00% mem=565.9MiB / 7.667GiB
  container lin-membership cpu=0.00% mem=244.6MiB / 7.667GiB
  container membership-commands cpu=0.00% mem=660.2MiB / 7.667GiB
machine state at end:
  load_average=11.03 8.64 13.00
  container scbench-client cpu=0.00% mem=336KiB / 7.667GiB
  container bp-outlier cpu=0.00% mem=358.6MiB / 7.667GiB
  container membership-storage cpu=0.00% mem=565.9MiB / 7.667GiB
  container lin-membership cpu=0.00% mem=244.6MiB / 7.667GiB
  container membership-commands cpu=0.00% mem=660.2MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.99 2.78 6.96 1/771 20
    swap_total_kb=1048572 swap_used_kb=466188 swap_pages_in_sample=0 (2 s)
      (466188 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=6981592 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    container bp-outlier (shardcoredb-dev, paused): not part of this harness, not touched
    container membership-storage (shardcoredb-dev, paused): not part of this harness, not touched
    container lin-membership (shardcoredb-dev, paused): not part of this harness, not touched
    container membership-commands (shardcoredb-dev, paused): not part of this harness, not touched
  warnings: 0
  waited 30s for the load average before this report
```
