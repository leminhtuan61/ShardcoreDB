# Baseline main-1c-p1-a1

5 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 1-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-0 | 1 | 177,686 | 177,686 | ±2.7% (5.4%) | 0.815 | 1.799 | 4.159 | ±28.4% (56.8%) | 80 | 0.98 | 27% |
| valkey-io1 | 0-0 | 1 | 133,446 | 133,446 | ±5.1% (10.2%) | 1.063 | 2.319 | 4.671 | ±72.9% (145.8%) | 128 | 0.98 | 22% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-0 | 1 | 177,619 | 177,619 | ±2.5% (4.9%) | 0.799 | 1.895 | 4.639 | ±28.3% (56.5%) | 80 | 0.98 | 27% |
| valkey-io1 | 0-0 | 1 | 123,996 | 123,996 | ±5.1% (10.2%) | 1.127 | 2.575 | 6.143 | ±88.4% (176.7%) | 128 | 0.98 | 21% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-0 | 1 | 179,509 | 179,509 | ±1.7% (3.4%) | 0.791 | 1.823 | 4.351 | ±17.1% (34.3%) | 80 | 0.98 | 27% |
| valkey-io1 | 0-0 | 1 | 130,767 | 130,767 | ±5.6% (11.1%) | 1.063 | 2.303 | 4.639 | ±59.5% (119.1%) | 128 | 0.98 | 23% |

## overwrite-random

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| overkilldb | 0-0 | 1 | 150,747 | 150,747 | ±4.6% (9.1%) | 0.903 | 2.023 | 10.303 | ±48.7% (97.4%) | 193 | 0.99 | 25% |
| valkey-io1 | 0-0 | 1 | 116,710 | 116,710 | ±4.1% (8.2%) | 1.159 | 2.559 | 6.239 | ±51.1% (102.1%) | 282 | 0.98 | 20% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| overkilldb | 1.8 | 79.8 | 82 | ±0.2% (0.4%) | 176,182 |
| valkey-io1 | 11.8 | 129.8 | 124 | ±0.1% (0.3%) | 118,171 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | overkilldb | 0.16 | 0.83 | 19 | 6 |
| get | valkey-io1 | 0.25 | 0.73 | 12 | 7 |
| set | overkilldb | 0.18 | 0.81 | 22 | 6 |
| set | valkey-io1 | 0.31 | 0.67 | 11 | 7 |
| mixed | overkilldb | 0.15 | 0.83 | 22 | 6 |
| mixed | valkey-io1 | 0.27 | 0.71 | 10 | 7 |
| overwrite-random | overkilldb | 0.23 | 0.76 | 11 | 6 |
| overwrite-random | valkey-io1 | 0.31 | 0.67 | 12 | 7 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- valkey-io1/get: 2 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- overkilldb/set: 1 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- overkilldb/mixed: 2 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io1/mixed: 2 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- overkilldb/overwrite-random: 1 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- valkey-io1/overwrite-random: 1 of 5 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=main-1c-p1-a1
date_utc=2026-12-23T15:52:42Z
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
server_cpus=0-0 client_cpus=1-7 single_cpu(redis-1t)=0
threads: redis-1t_io=1 redis_io=2 valkey_io=1 valkey_io_sweep=off valkey-cluster_nodes=1 dragonfly=1 overkilldb=1 kevy=1 memtier=6
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=1 duration=60 warmup=10 runs=5 profile=hw
tests: get set mixed overwrite-random (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1)
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: overkilldb valkey-io1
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
  load_average=6.55 8.58 8.94
  container okbench-client cpu=0.00% mem=244KiB / 7.667GiB
machine state at end:
  load_average=5.44 6.99 7.36
  container okbench-client cpu=0.00% mem=532KiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.92 3.00 2.91 1/622 20
    swap_total_kb=1048572 swap_used_kb=295392 swap_pages_in_sample=0 (2 s)
      (295392 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7073216 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0 (1 logical CPUs on 1 physical cores)
    client_cpus=1-7 (7 logical CPUs on 7 physical cores)
    numa: no node information (a single node, or not exposed)
    containers: none
  warnings: 0
  waited 90s for the load average before this report
```
