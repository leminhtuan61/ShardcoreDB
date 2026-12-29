# Baseline lat-2c-p1-set-mixed

5 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 85.0 | 87 | ±0.2% (0.4%) | 345,609 |
| valkey-io2 | 12.4 | 131.1 | 124 | ±0.2% (0.3%) | 147,274 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## latency at a fixed rate

| test | target | cpus | share of peak | peak ops/s | target ops/s | ops/s | share reached | p50 ms | p99 ms | p99.9 ms | p99.9 spread | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| set | shardcoredb | 0-1 | 50% | 150,162 | 75,150 | 74,192 | 49% | 0.247 | 0.735 | 1.791 | ±53.1% (106.2%) | 0.72 | 15% |
| set | shardcoredb | 0-1 | 80% | 150,162 | 120,150 | 119,640 | 80% | 0.207 | 0.575 | 1.511 | ±37.3% (74.6%) | 0.86 | 18% |
| set | valkey-io2 | 0-1 | 50% | 150,162 | 75,150 | 74,092 | 49% | 0.247 | 0.679 | 1.687 | ±35.4% (70.9%) | 1.46 | 11% |
| set | valkey-io2 | 0-1 | 80% | 150,162 | 120,150 | 119,509 | 80% | 0.287 | 0.967 | 1.959 | ±19.5% (39.0%) | 1.76 | 19% |
| mixed | shardcoredb | 0-1 | 50% | 146,977 | 73,500 | 73,344 | 50% | 0.263 | 0.847 | 2.495 | ±22.3% (44.6%) | 0.71 | 15% |
| mixed | shardcoredb | 0-1 | 80% | 146,977 | 117,600 | 117,380 | 80% | 0.215 | 0.615 | 1.551 | ±34.3% (68.7%) | 0.84 | 19% |
| mixed | valkey-io2 | 0-1 | 50% | 146,977 | 73,500 | 73,467 | 50% | 0.231 | 0.751 | 1.599 | ±72.8% (145.5%) | 1.45 | 12% |
| mixed | valkey-io2 | 0-1 | 80% | 146,977 | 117,600 | 117,283 | 80% | 0.303 | 0.991 | 1.839 | ±58.0% (115.9%) | 1.73 | 19% |

The peak is the closed-loop result of the same test in the same run, except where it was given (RATE_PEAKS: mixed=146,977, set=150,162): every target is then measured at the same rates. The rate is set per connection in whole requests per second (memtier `--rate-limiting`), so the target is a multiple of the connection count. "share reached" is the rate that was reached as a share of the peak: the latencies belong to that rate. "not held" = more than 5% below the target (20% in cluster mode, where memtier itself stays below the rate it is asked for). Latency is measured from the moment a request is sent, not from the moment it was due.

## environment

```
run_id=lat-2c-p1-set-mixed
date_utc=2026-12-28T06:53:12Z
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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=1 duration=60 warmup=10 runs=5 profile=hw
tests: set mixed (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 churn_requests=4)
valkey_maxclients=10000
fixed rate: 50 80 percent of the peak, tests: set mixed, peaks: set=150162 mixed=146977, closed loop: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb valkey-io2
source: 4c87453eb3b5bc026cc240fe50902ab2359536b8
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb:local sha256:2d6abf4dd8be6e500fb91c8a7cfc82203280a067451f0abaf57a8774445ea403
  scbench-tools:local sha256:c5fed232622bc1227394f67aaddc1ef4f32a71e6f00588d9ace5d8658b18baf7
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=3.14 4.11 4.71
  container scbench-client cpu=0.00% mem=260KiB / 7.667GiB
machine state at end:
  load_average=4.55 3.89 3.81
  container scbench-client cpu=0.00% mem=4.805MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.25 1.35 2.12 1/635 20
    swap_total_kb=1048572 swap_used_kb=295136 swap_pages_in_sample=0 (2 s)
      (295136 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7217752 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    containers: none
  warnings: 0
```
