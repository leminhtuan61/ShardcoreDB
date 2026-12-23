# Baseline screen-4c-p1-a1

2 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| valkey-io2 | 0-3 | 2 | 145,617 | 36,404 | ±0.7% (1.3%) | 0.983 | 2.479 | 5.455 | ±6.7% (13.5%) | 129 | 1.96 | 39% |
| valkey-io3 | 0-3 | 3 | 233,800 | 58,450 | ±5.9% (11.7%) | 0.535 | 3.047 | 7.167 | ±8.0% (16.1%) | 129 | 2.92 | 72% |
| valkey-io4 | 0-3 | 4 | 211,013 | 52,753 | ±14.4% (28.8%) | 0.411 | 5.263 | 12.735 | ±21.1% (42.2%) | 130 | 3.78 | 74% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| valkey-io2 | 0-3 | 2 | 138,886 | 34,721 | ±2.2% (4.4%) | 1.003 | 2.887 | 7.983 | ±6.6% (13.2%) | 129 | 1.96 | 39% |
| valkey-io3 | 0-3 | 3 | 221,958 | 55,490 | ±1.7% (3.4%) | 0.543 | 3.151 | 8.255 | ±0.8% (1.6%) | 129 | 2.90 | 71% |
| valkey-io4 | 0-3 | 4 | 212,664 | 53,166 | ±5.9% (11.7%) | 0.411 | 5.119 | 11.647 | ±7.7% (15.4%) | 129 | 3.81 | 75% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| valkey-io2 | 12.8 | 131.3 | 124 | ±0.1% (0.3%) | 135,945 |
| valkey-io3 | 12.9 | 131.1 | 124 | ±0.1% (0.3%) | 207,276 |
| valkey-io4 | 13.0 | 131.6 | 124 | ±0.2% (0.3%) | 192,607 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | valkey-io2 | 0.96 | 1.00 | 22 | 29 |
| get | valkey-io3 | 1.30 | 1.62 | 127 | 39 |
| get | valkey-io4 | 2.13 | 1.66 | 674 | 60 |
| set | valkey-io2 | 0.99 | 0.97 | 17 | 14 |
| set | valkey-io3 | 1.36 | 1.53 | 115 | 18 |
| set | valkey-io4 | 2.21 | 1.61 | 656 | 94 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- valkey-io3/get: memtier used 72% of its cores - the row measures the client, not the server.
- valkey-io4/get: memtier used 78% of its cores - the row measures the client, not the server.
- valkey-io3/set: memtier used 72% of its cores - the row measures the client, not the server.
- valkey-io3/set: 1 of 2 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io4/set: memtier used 76% of its cores - the row measures the client, not the server.
- valkey-io4/set: 1 of 2 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=screen-4c-p1-a1
date_utc=2026-12-23T14:59:11Z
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
threads: redis-1t_io=1 redis_io=5 valkey_io=4 valkey_io_sweep=off valkey-cluster_nodes=4 dragonfly=4 overkilldb=4 kevy=4 memtier=6
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=1 duration=20 warmup=5 runs=2 profile=hw
tests: get set (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1)
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: valkey-io2 valkey-io3 valkey-io4
source: 75fed9f6baf3f7f07619abb92801cdcbfef24b5c
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  okbench-kevy:6.0.0 sha256:1a00ec4d7b8492daafb07be18348450ab7614432b00dca4b9cb7654bd8c36e38
  okbench-overkilldb:local sha256:75dcd537450c85158daa7db06027a1e3eaa046e4eadf3f44754e1cd969f560f1
  okbench-tools:local sha256:afe97af3f293ce68c2570d843338163a51009c89ddbffd51a28ec199064960db
  okbench-valkey-cluster:9.2.2 sha256:1ec884ec7cc8920ba81a6dd5bf2dd73497ce5ab672ab9cdf930420f98f02d348
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=5.69 7.78 7.66
  container okbench-client cpu=0.00% mem=252KiB / 7.667GiB
machine state at end:
  load_average=16.19 12.20 9.73
  container okbench-client cpu=0.00% mem=392KiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.88 1.69 1.80 2/623 20
    swap_total_kb=1048572 swap_used_kb=295392 swap_pages_in_sample=0 (2 s)
      (295392 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7078620 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-3 (4 logical CPUs on 4 physical cores)
    client_cpus=4-7 (4 logical CPUs on 4 physical cores)
    numa: no node information (a single node, or not exposed)
    containers: none
  warnings: 0
  waited 45s for the load average before this report
```
