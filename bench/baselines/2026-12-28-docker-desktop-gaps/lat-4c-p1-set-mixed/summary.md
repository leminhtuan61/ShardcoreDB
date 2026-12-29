# Baseline lat-4c-p1-set-mixed

5 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.8 | 93.5 | 96 | ±0.3% (0.7%) | 360,396 |
| valkey-io3 | 12.6 | 131.6 | 125 | ±0.1% (0.3%) | 258,146 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## latency at a fixed rate

| test | target | cpus | share of peak | peak ops/s | target ops/s | ops/s | share reached | p50 ms | p99 ms | p99.9 ms | p99.9 spread | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| set | shardcoredb | 0-3 | 50% | 268,165 | 134,100 | 131,736 | 49% | 0.223 | 0.735 | 2.007 | ±49.7% (99.4%) | 1.60 | 35% |
| set | shardcoredb | 0-3 | 80% | 268,165 | 214,500 | 212,246 | 79% | 0.215 | 0.639 | 1.839 | ±47.9% (95.8%) | 2.45 | 54% |
| set | valkey-io3 | 0-3 | 50% | 268,165 | 134,100 | 131,978 | 49% | 0.207 | 0.671 | 1.999 | ±20.9% (41.8%) | 2.55 | 30% |
| set | valkey-io3 | 0-3 | 80% | 268,165 | 214,500 | 211,993 | 79% | 0.223 | 0.647 | 1.783 | ±45.5% (91.0%) | 2.86 | 50% |
| mixed | shardcoredb | 0-3 | 50% | 262,500 | 131,250 | 129,378 | 49% | 0.207 | 0.623 | 2.175 | ±32.4% (64.9%) | 1.65 | 33% |
| mixed | shardcoredb | 0-3 | 80% | 262,500 | 210,000 | 208,903 | 80% | 0.215 | 0.687 | 2.047 | ±48.2% (96.3%) | 2.39 | 53% |
| mixed | valkey-io3 | 0-3 | 50% | 262,500 | 131,250 | 129,272 | 49% | 0.191 | 0.567 | 1.799 | ±16.0% (32.0%) | 2.53 | 29% |
| mixed | valkey-io3 | 0-3 | 80% | 262,500 | 210,000 | 208,815 | 80% | 0.263 | 0.815 | 2.143 | ±20.2% (40.3%) | 2.82 | 52% |

The peak is the closed-loop result of the same test in the same run, except where it was given (RATE_PEAKS: mixed=262,500, set=268,165): every target is then measured at the same rates. The rate is set per connection in whole requests per second (memtier `--rate-limiting`), so the target is a multiple of the connection count. "share reached" is the rate that was reached as a share of the peak: the latencies belong to that rate. "not held" = more than 5% below the target (20% in cluster mode, where memtier itself stays below the rate it is asked for). Latency is measured from the moment a request is sent, not from the moment it was due.

## environment

```
run_id=lat-4c-p1-set-mixed
date_utc=2026-12-28T07:37:34Z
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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=1 duration=60 warmup=10 runs=5 profile=hw
tests: set mixed (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 churn_requests=4)
valkey_maxclients=10000
fixed rate: 50 80 percent of the peak, tests: set mixed, peaks: set=268165 mixed=262500, closed loop: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb valkey-io3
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
  load_average=3.03 3.53 3.68
  container scbench-client cpu=0.00% mem=260KiB / 7.667GiB
machine state at end:
  load_average=6.04 5.98 5.87
  container scbench-client cpu=0.00% mem=552KiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.89 1.93 2.12 2/628 20
    swap_total_kb=1048572 swap_used_kb=295136 swap_pages_in_sample=0 (2 s)
      (295136 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7220432 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-3 (4 logical CPUs on 4 physical cores)
    client_cpus=4-7 (4 logical CPUs on 4 physical cores)
    numa: no node information (a single node, or not exposed)
    containers: none
  warnings: 0
  waited 30s for the load average before this report
```
