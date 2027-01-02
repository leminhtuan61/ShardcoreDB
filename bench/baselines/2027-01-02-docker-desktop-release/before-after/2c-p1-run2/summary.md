# Baseline release-558477c/before-after/2c-p1-run2

1 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 2-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 333,829 | 166,915 | n/a | 0.423 | 1.135 | 2.895 | n/a | 86 | 1.92 | 75% |
| shardcoredb-base | 0-1 | 2 | 344,583 | 172,291 | n/a | 0.431 | 0.975 | 2.223 | n/a | 85 | 1.94 | 77% |
| shardcoredb-split | 0-1 | 2 | 341,124 | 170,562 | n/a | 0.439 | 0.935 | 3.231 | n/a | 85 | 1.93 | 77% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 334,299 | 167,150 | n/a | 0.439 | 1.087 | 4.159 | n/a | 86 | 1.91 | 76% |
| shardcoredb-base | 0-1 | 2 | 344,671 | 172,336 | n/a | 0.431 | 0.975 | 2.023 | n/a | 85 | 1.94 | 75% |
| shardcoredb-split | 0-1 | 2 | 342,220 | 171,110 | n/a | 0.431 | 0.935 | 1.863 | n/a | 85 | 1.95 | 76% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 345,513 | 172,756 | n/a | 0.423 | 0.959 | 1.703 | n/a | 86 | 1.95 | 75% |
| shardcoredb-base | 0-1 | 2 | 344,804 | 172,402 | n/a | 0.423 | 0.999 | 2.287 | n/a | 85 | 1.94 | 72% |
| shardcoredb-split | 0-1 | 2 | 350,581 | 175,290 | n/a | 0.431 | 0.903 | 1.759 | n/a | 85 | 1.96 | 77% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 125,556 | 62,778 | n/a | 1.143 | 2.095 | 4.319 | n/a | 88 | 1.78 | 36% |
| shardcoredb-base | 0-1 | 2 | 149,218 | 74,609 | n/a | 0.927 | 1.903 | 10.943 | n/a | 88 | 1.75 | 43% |
| shardcoredb-split | 0-1 | 2 | 154,856 | 77,428 | n/a | 0.927 | 1.727 | 2.847 | n/a | 87 | 1.76 | 46% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-1 | 2 | 98,602 | 49,301 | n/a | 1.527 | 2.399 | 4.895 | n/a | 156 | 1.68 | 27% |
| shardcoredb-base | 0-1 | 2 | 135,821 | 67,910 | n/a | 1.039 | 1.999 | 3.935 | n/a | 156 | 1.72 | 37% |
| shardcoredb-split | 0-1 | 2 | 120,078 | 60,039 | n/a | 1.143 | 2.383 | 13.567 | n/a | 154 | 1.68 | 36% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 2.1 | 85.5 | 87 | n/a | 335,846 |
| shardcoredb-base | 1.8 | 84.9 | 87 | n/a | 339,900 |
| shardcoredb-split | 2.1 | 85.1 | 87 | n/a | 341,082 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.44 | 1.47 | 442 | 16 |
| get | shardcoredb-base | 0.19 | 1.74 | 129 | 12 |
| get | shardcoredb-split | 0.20 | 1.73 | 79 | 12 |
| set | shardcoredb | 0.20 | 1.71 | 150 | 11 |
| set | shardcoredb-base | 0.21 | 1.73 | 140 | 13 |
| set | shardcoredb-split | 0.36 | 1.59 | 108 | 11 |
| mixed | shardcoredb | 0.20 | 1.75 | 239 | 13 |
| mixed | shardcoredb-base | 0.20 | 1.75 | 200 | 9 |
| mixed | shardcoredb-split | 0.33 | 1.63 | 85 | 14 |
| mget16 | shardcoredb | 1.11 | 0.67 | 1,349 | 7 |
| mget16 | shardcoredb-base | 0.89 | 0.86 | 2,336 | 15 |
| mget16 | shardcoredb-split | 0.95 | 0.82 | 2,215 | 7 |
| mset16 | shardcoredb | 1.08 | 0.59 | 1,542 | 8 |
| mset16 | shardcoredb-base | 0.99 | 0.73 | 2,178 | 8 |
| mset16 | shardcoredb-split | 0.94 | 0.74 | 1,835 | 7 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 75% of its cores - the row measures the client, not the server.
- shardcoredb-base/get: memtier used 77% of its cores - the row measures the client, not the server.
- shardcoredb-split/get: memtier used 77% of its cores - the row measures the client, not the server.
- shardcoredb/set: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb-base/set: memtier used 75% of its cores - the row measures the client, not the server.
- shardcoredb-split/set: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb/mixed: memtier used 75% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed: memtier used 72% of its cores - the row measures the client, not the server.
- shardcoredb-split/mixed: memtier used 77% of its cores - the row measures the client, not the server.

## environment

```
run_id=release-558477c/before-after/2c-p1-run2
date_utc=2027-01-01T22:09:19Z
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
targets: shardcoredb shardcoredb-split shardcoredb-base
source: 558477cab8f3f812da07cc431d4bb8d7b2c410d2
shardcoredb binaries (sha256): shardcoredb=292a65cedd5b1800afe8a99b02679043866551c1d8eadd02bb65da4d9c65df91 shardcoredb-split=292a65cedd5b1800afe8a99b02679043866551c1d8eadd02bb65da4d9c65df91 shardcoredb-base=572523f955769ce568d629b3afc78f20f8ba83b86f30f325a75e2fc5cd0f3040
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
  load_average=7.04 8.08 9.36
  container scbench-client cpu=0.00% mem=252KiB / 7.667GiB
  container (other work) cpu=0.00% mem=900KiB / 7.667GiB
  container (other work) cpu=0.00% mem=349.7MiB / 3GiB
machine state at end:
  load_average=6.99 7.96 8.89
  container scbench-client cpu=0.00% mem=388KiB / 7.667GiB
  container (other work) cpu=0.00% mem=900KiB / 7.667GiB
  container (other work) cpu=0.00% mem=349.7MiB / 3GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=4.05 5.12 3.93 2/679 20
    swap_total_kb=1048572 swap_used_kb=465140 swap_pages_in_sample=0 (2 s)
      (465140 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7276352 thp=always [madvise] never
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
