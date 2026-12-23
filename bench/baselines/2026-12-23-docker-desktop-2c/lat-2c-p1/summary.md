# Baseline lat-2c-p1-a1

5 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| overkilldb | 1.8 | 85.0 | 87 | ±0.5% (1.0%) | 318,519 |
| valkey-io2 | 12.6 | 131.4 | 125 | ±0.4% (0.8%) | 144,702 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## latency at a fixed rate

| test | target | cpus | share of peak | peak ops/s | target ops/s | ops/s | share reached | p50 ms | p99 ms | p99.9 ms | p99.9 spread | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| get | overkilldb | 0-1 | 50% | 152,941 | 76,500 | 75,882 | 50% | 0.247 | 0.687 | 1.183 | ±45.0% (90.0%) | 0.77 | 15% |
| get | overkilldb | 0-1 | 80% | 152,941 | 122,400 | 122,325 | 80% | 0.207 | 0.647 | 1.423 | ±35.7% (71.5%) | 0.92 | 20% |
| get | valkey-io2 | 0-1 | 50% | 152,941 | 76,500 | 75,807 | 50% | 0.295 | 0.911 | 1.911 | ±35.0% (69.9%) | 1.47 | 12% |
| get | valkey-io2 | 0-1 | 80% | 152,941 | 122,400 | 122,200 | 80% | 0.295 | 0.935 | 1.663 | ±22.3% (44.5%) | 1.75 | 19% |

The peak is the closed-loop result of the same test in the same run, except where it was given (RATE_PEAKS: get=152,941): every target is then measured at the same rates. The rate is set per connection in whole requests per second (memtier `--rate-limiting`), so the target is a multiple of the connection count. "share reached" is the rate that was reached as a share of the peak: the latencies belong to that rate. "not held" = more than 5% below the target (20% in cluster mode, where memtier itself stays below the rate it is asked for). Latency is measured from the moment a request is sent, not from the moment it was due.

## environment

```
run_id=lat-2c-p1-a1
date_utc=2026-12-23T20:17:19Z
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
threads: redis-1t_io=1 redis_io=3 valkey_io=2 valkey_io_sweep=off valkey-cluster_nodes=2 dragonfly=2 overkilldb=2 kevy=2 memtier=6
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=1 duration=60 warmup=10 runs=5 profile=hw
tests: get (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1)
fixed rate: 50 80 percent of the peak, tests: get, peaks: get=152941, closed loop: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: overkilldb valkey-io2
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
  load_average=2.70 6.83 8.22
  container okbench-client cpu=0.00% mem=256KiB / 7.667GiB
machine state at end:
  load_average=6.10 4.98 5.41
  container okbench-client cpu=0.00% mem=456KiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.88 4.36 5.37 1/630 20
    swap_total_kb=1048572 swap_used_kb=295392 swap_pages_in_sample=0 (2 s)
      (295392 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7083012 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    containers: none
  warnings: 0
  waited 90s for the load average before this report
```
