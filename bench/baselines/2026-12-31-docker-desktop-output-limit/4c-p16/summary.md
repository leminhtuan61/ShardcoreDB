# Baseline output-limit-4c-p16-1025

3 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 16; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 500,547 | 125,137 | ±1.0% (1.9%) | 4.607 | 9.791 | 18.815 | ±3.4% (6.9%) | 132 | 3.40 | 81% |
| shardcoredb-base | 0-3 | 4 | 492,229 | 123,057 | ±1.8% (3.7%) | 4.671 | 9.919 | 23.551 | ±8.5% (16.9%) | 132 | 3.37 | 80% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 451,958 | 112,989 | ±1.0% (2.0%) | 5.087 | 10.559 | 16.255 | ±23.1% (46.1%) | 233 | 3.42 | 75% |
| shardcoredb-base | 0-3 | 4 | 444,023 | 111,006 | ±1.6% (3.2%) | 5.151 | 11.647 | 26.879 | ±4.6% (9.2%) | 234 | 3.37 | 74% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 1.9 | 97.4 | 100 | ±0.2% (0.3%) | 2,501,883 |
| shardcoredb-base | 1.8 | 98.8 | 102 | ±0.6% (1.1%) | 2,476,769 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| mget16 | shardcoredb | 2.98 | 0.41 | 3,169 | 59 |
| mget16 | shardcoredb-base | 2.96 | 0.41 | 3,264 | 70 |
| mset16 | shardcoredb | 2.98 | 0.43 | 2,238 | 45 |
| mset16 | shardcoredb-base | 2.94 | 0.42 | 2,194 | 47 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/mget16: memtier used 81% of its cores - the row measures the client, not the server.
- shardcoredb-base/mget16: memtier used 81% of its cores - the row measures the client, not the server.
- shardcoredb/mset16: memtier used 75% of its cores - the row measures the client, not the server.
- shardcoredb-base/mset16: memtier used 75% of its cores - the row measures the client, not the server.

## environment

```
run_id=output-limit-4c-p16-1025
date_utc=2026-12-31T03:34:54Z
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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=16 duration=30 warmup=10 runs=3 profile=hw
tests: mget16 mset16 (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=1000000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: skipped, the server host has no hardware counters (not counted: cycles instructions cache-misses dTLB-load-misses); PERF=1 runs perf with the events that are left
targets: shardcoredb shardcoredb-base
source: 62d026b6adcb9b226606e09521c24d1224a7ab0b
shardcoredb binaries (sha256): shardcoredb=514264f138516ba34ca03aa7e627a8cdda0d6d9b803c20b3d70f5f15d6e8dc24 shardcoredb-base=c217455bf05462d64db07ae3771576f0b8dde9afc31dd46bb93effdad56294f4
shardcoredb-base: ref=84fa3634b3ae487997bad5677eb3f18212e096bf commit=84fa3634b3ae487997bad5677eb3f18212e096bf
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb-base:local sha256:82f1410012a957e291bba71792bdf3c9d62b2fabfb7cf8db33e3248508e97425
  scbench-shardcoredb-features:local not pulled
  scbench-shardcoredb:local sha256:94632f52ea1f9c235a677652657aac46667ea323f2ed662672397818d09af781
  scbench-tools:local sha256:c5fed232622bc1227394f67aaddc1ef4f32a71e6f00588d9ace5d8658b18baf7
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=3.78 5.77 12.30
  container scbench-client cpu=0.00% mem=248KiB / 7.667GiB
  container membership-commands cpu=0.00% mem=732.3MiB / 7.667GiB
  container lin-membership cpu=0.00% mem=405.4MiB / 7.667GiB
machine state at end:
  load_average=9.84 10.19 11.86
  container scbench-client cpu=0.00% mem=396KiB / 7.667GiB
  container membership-commands cpu=0.00% mem=732.3MiB / 7.667GiB
  container lin-membership cpu=0.00% mem=405.4MiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.97 3.12 5.01 1/761 20
    swap_total_kb=1048572 swap_used_kb=473912 swap_pages_in_sample=0 (2 s)
      (473912 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7216856 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-3 (4 logical CPUs on 4 physical cores)
    client_cpus=4-7 (4 logical CPUs on 4 physical cores)
    numa: no node information (a single node, or not exposed)
    container membership-commands (shardcoredb-dev, paused): not part of this harness, not touched
    container lin-membership (shardcoredb-dev, paused): not part of this harness, not touched
  warnings: 0
  waited 60s for the load average before this report
```
