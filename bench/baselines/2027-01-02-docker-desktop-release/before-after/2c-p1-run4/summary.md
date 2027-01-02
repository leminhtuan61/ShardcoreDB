# Baseline release-558477c/before-after/2c-p1-run4

1 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 348,802 | 174,401 | n/a | 0.439 | 0.903 | 1.751 | n/a | 86 | 1.96 | 76% |
| shardcoredb-base | 0-1 | 2 | 349,854 | 174,927 | n/a | 0.431 | 0.911 | 1.959 | n/a | 85 | 1.95 | 78% |
| shardcoredb-split | 0-1 | 2 | 347,106 | 173,553 | n/a | 0.431 | 0.927 | 2.039 | n/a | 85 | 1.95 | 77% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 345,570 | 172,785 | n/a | 0.439 | 0.927 | 1.807 | n/a | 86 | 1.95 | 76% |
| shardcoredb-base | 0-1 | 2 | 332,168 | 166,084 | n/a | 0.431 | 1.023 | 3.759 | n/a | 85 | 1.92 | 75% |
| shardcoredb-split | 0-1 | 2 | 344,950 | 172,475 | n/a | 0.439 | 0.943 | 2.039 | n/a | 85 | 1.95 | 75% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 347,711 | 173,855 | n/a | 0.423 | 0.943 | 1.847 | n/a | 86 | 1.95 | 75% |
| shardcoredb-base | 0-1 | 2 | 352,062 | 176,031 | n/a | 0.431 | 0.887 | 1.711 | n/a | 85 | 1.96 | 77% |
| shardcoredb-split | 0-1 | 2 | 330,990 | 165,495 | n/a | 0.439 | 1.127 | 5.023 | n/a | 85 | 1.93 | 70% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 120,964 | 60,482 | n/a | 1.159 | 2.207 | 11.903 | n/a | 89 | 1.75 | 35% |
| shardcoredb-base | 0-1 | 2 | 147,732 | 73,866 | n/a | 0.959 | 1.919 | 3.519 | n/a | 88 | 1.75 | 41% |
| shardcoredb-split | 0-1 | 2 | 151,877 | 75,938 | n/a | 0.943 | 1.767 | 4.447 | n/a | 87 | 1.73 | 42% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 96,228 | 48,114 | n/a | 1.543 | 2.655 | 4.895 | n/a | 157 | 1.67 | 27% |
| shardcoredb-base | 0-1 | 2 | 135,513 | 67,757 | n/a | 1.039 | 1.991 | 3.327 | n/a | 156 | 1.73 | 40% |
| shardcoredb-split | 0-1 | 2 | 123,650 | 61,825 | n/a | 1.143 | 2.271 | 3.855 | n/a | 154 | 1.69 | 34% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 2.1 | 85.4 | 87 | n/a | 338,267 |
| shardcoredb-base | 1.8 | 85.0 | 87 | n/a | 340,276 |
| shardcoredb-split | 2.1 | 85.1 | 87 | n/a | 338,550 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.19 | 1.77 | 71 | 8 |
| get | shardcoredb-base | 0.19 | 1.76 | 61 | 10 |
| get | shardcoredb-split | 0.33 | 1.62 | 84 | 28 |
| set | shardcoredb | 0.20 | 1.75 | 80 | 26 |
| set | shardcoredb-base | 0.21 | 1.71 | 185 | 13 |
| set | shardcoredb-split | 0.25 | 1.70 | 74 | 15 |
| mixed | shardcoredb | 0.29 | 1.66 | 142 | 10 |
| mixed | shardcoredb-base | 0.19 | 1.77 | 77 | 14 |
| mixed | shardcoredb-split | 0.24 | 1.69 | 128 | 16 |
| mget16 | shardcoredb | 1.09 | 0.66 | 1,508 | 7 |
| mget16 | shardcoredb-base | 0.91 | 0.84 | 3,928 | 8 |
| mget16 | shardcoredb-split | 0.94 | 0.80 | 2,189 | 14 |
| mset16 | shardcoredb | 1.10 | 0.58 | 1,476 | 7 |
| mset16 | shardcoredb-base | 0.92 | 0.81 | 2,067 | 8 |
| mset16 | shardcoredb-split | 0.96 | 0.73 | 1,990 | 8 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb-base/get: memtier used 78% of its cores - the row measures the client, not the server.
- shardcoredb-base/get: 1 of 1 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-split/get: memtier used 77% of its cores - the row measures the client, not the server.
- shardcoredb/set: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb-base/set: memtier used 75% of its cores - the row measures the client, not the server.
- shardcoredb-split/set: memtier used 75% of its cores - the row measures the client, not the server.
- shardcoredb-split/set: 1 of 1 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mixed: memtier used 75% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed: memtier used 77% of its cores - the row measures the client, not the server.
- shardcoredb-base/mget16: 1 of 1 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-split/mset16: 1 of 1 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.

## environment

```
run_id=release-558477c/before-after/2c-p1-run4
date_utc=2027-01-01T22:39:20Z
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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=1 duration=20 warmup=5 runs=1 profile=hw
tests: get set mixed mget16 mset16 (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=1000000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: off (PERF=0)
targets: shardcoredb-base shardcoredb shardcoredb-split
source: 558477cab8f3f812da07cc431d4bb8d7b2c410d2
shardcoredb binaries (sha256): shardcoredb-base=572523f955769ce568d629b3afc78f20f8ba83b86f30f325a75e2fc5cd0f3040 shardcoredb=292a65cedd5b1800afe8a99b02679043866551c1d8eadd02bb65da4d9c65df91 shardcoredb-split=292a65cedd5b1800afe8a99b02679043866551c1d8eadd02bb65da4d9c65df91
shardcoredb-base: ref=e782384 commit=e782384a0de7ee75317dd840491c1a9f5788cc91
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-hotkey:local sha256:e9d13e06c3a088c218ecc854b44259f8200dc42f2c39df04b80adc1a97f4e45f
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb-base2:local not pulled
  scbench-shardcoredb-base3:local not pulled
  scbench-shardcoredb-base:local sha256:8a2782546b2d4e89a91dd63c1814cb098dc0eb5c189d4093fc86a206904883f7
  scbench-shardcoredb-features:local not pulled
  scbench-shardcoredb-split:local sha256:c2bd4b1ebb4151ca9b8cfe0252fdfe175f6ec9cd4105c2ee80507ac2dfc3d543
  scbench-shardcoredb:local sha256:2d5a85d58aff48341144224b7025fb5c39e5ecd08da6b2ffb17fb81b34079112
  scbench-tools:local sha256:c5b6da6b2fbe3c659e356c8f1fa537f46cd0bee77a63266d5a4663aa0374c100
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
machine state at start:
  load_average=6.46 7.27 7.68
  container scbench-client cpu=0.00% mem=252KiB / 7.667GiB
  container (other work) cpu=0.00% mem=900KiB / 7.667GiB
  container (other work) cpu=0.00% mem=349.7MiB / 3GiB
machine state at end:
  load_average=7.14 7.53 7.68
  container scbench-client cpu=0.00% mem=384KiB / 7.667GiB
  container (other work) cpu=0.00% mem=900KiB / 7.667GiB
  container (other work) cpu=0.00% mem=349.7MiB / 3GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=3.58 5.18 5.28 1/678 20
    swap_total_kb=1048572 swap_used_kb=465140 swap_pages_in_sample=0 (2 s)
      (465140 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7264500 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    container (other work, exited): not part of this harness, not touched
    container (other work, exited): not part of this harness, not touched
    container (other work, exited): not part of this harness, not touched
    container (other work, paused): not part of this harness, not touched
    container (other work, exited): not part of this harness, not touched
    container (other work, paused): not part of this harness, not touched
    container (other work, exited): not part of this harness, not touched
    container (other work, exited): not part of this harness, not touched
    container (other work, exited): not part of this harness, not touched
    container (other work, exited): not part of this harness, not touched
  warnings: 0
```
