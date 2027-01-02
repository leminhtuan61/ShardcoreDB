# Baseline release-558477c/before-after/4c-p1-run3

1 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 335,800 | 83,950 | n/a | 0.359 | 1.583 | 4.079 | n/a | 94 | 2.74 | 92% |
| shardcoredb-base | 0-3 | 4 | 339,792 | 84,948 | n/a | 0.351 | 1.599 | 3.727 | n/a | 93 | 3.12 | 90% |
| shardcoredb-split | 0-3 | 4 | 353,973 | 88,493 | n/a | 0.351 | 1.519 | 2.975 | n/a | 94 | 3.20 | 93% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 344,116 | 86,029 | n/a | 0.359 | 1.551 | 3.087 | n/a | 94 | 3.13 | 92% |
| shardcoredb-base | 0-3 | 4 | 341,196 | 85,299 | n/a | 0.359 | 1.583 | 3.535 | n/a | 93 | 3.14 | 92% |
| shardcoredb-split | 0-3 | 4 | 346,142 | 86,535 | n/a | 0.359 | 1.511 | 2.975 | n/a | 94 | 3.11 | 93% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 344,988 | 86,247 | n/a | 0.351 | 1.703 | 3.503 | n/a | 94 | 3.16 | 92% |
| shardcoredb-base | 0-3 | 4 | 345,946 | 86,487 | n/a | 0.359 | 1.519 | 3.071 | n/a | 93 | 3.04 | 92% |
| shardcoredb-split | 0-3 | 4 | 340,484 | 85,121 | n/a | 0.351 | 1.583 | 4.159 | n/a | 94 | 2.96 | 92% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 163,268 | 40,817 | n/a | 0.855 | 1.847 | 11.071 | n/a | 98 | 3.00 | 71% |
| shardcoredb-base | 0-3 | 4 | 181,111 | 45,278 | n/a | 0.775 | 1.671 | 4.767 | n/a | 94 | 2.86 | 76% |
| shardcoredb-split | 0-3 | 4 | 193,968 | 48,492 | n/a | 0.727 | 1.623 | 3.215 | n/a | 96 | 3.20 | 80% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 154,330 | 38,582 | n/a | 0.927 | 1.975 | 4.735 | n/a | 166 | 3.11 | 72% |
| shardcoredb-base | 0-3 | 4 | 182,157 | 45,539 | n/a | 0.775 | 1.703 | 4.015 | n/a | 162 | 3.05 | 76% |
| shardcoredb-split | 0-3 | 4 | 183,165 | 45,791 | n/a | 0.775 | 1.623 | 3.695 | n/a | 164 | 3.20 | 77% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 2.1 | 93.9 | 96 | n/a | 337,648 |
| shardcoredb-base | 1.8 | 93.4 | 96 | n/a | 341,313 |
| shardcoredb-split | 2.1 | 93.9 | 96 | n/a | 349,492 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.50 | 2.24 | 17,661 | 57 |
| get | shardcoredb-base | 0.53 | 2.58 | 15,783 | 50 |
| get | shardcoredb-split | 0.76 | 2.44 | 16,149 | 50 |
| set | shardcoredb | 0.94 | 2.19 | 15,742 | 71 |
| set | shardcoredb-base | 0.57 | 2.58 | 15,889 | 64 |
| set | shardcoredb-split | 0.56 | 2.55 | 16,992 | 55 |
| mixed | shardcoredb | 0.81 | 2.35 | 16,045 | 72 |
| mixed | shardcoredb-base | 0.52 | 2.52 | 17,234 | 63 |
| mixed | shardcoredb-split | 0.52 | 2.44 | 17,230 | 66 |
| mget16 | shardcoredb | 1.92 | 1.09 | 10,905 | 39 |
| mget16 | shardcoredb-base | 1.44 | 1.42 | 18,145 | 43 |
| mget16 | shardcoredb-split | 1.88 | 1.32 | 12,877 | 47 |
| mset16 | shardcoredb | 1.99 | 1.12 | 10,845 | 35 |
| mset16 | shardcoredb-base | 1.57 | 1.48 | 13,530 | 41 |
| mset16 | shardcoredb-split | 2.12 | 1.08 | 11,448 | 50 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb/get: 1 of 1 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get: memtier used 90% of its cores - the row measures the client, not the server.
- shardcoredb-split/get: memtier used 93% of its cores - the row measures the client, not the server.
- shardcoredb-split/get: 1 of 1 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/set: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb-base/set: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb-split/set: memtier used 93% of its cores - the row measures the client, not the server.
- shardcoredb/mixed: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb-split/mixed: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb/mget16: memtier used 71% of its cores - the row measures the client, not the server.
- shardcoredb-base/mget16: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb-split/mget16: memtier used 80% of its cores - the row measures the client, not the server.
- shardcoredb/mset16: memtier used 72% of its cores - the row measures the client, not the server.
- shardcoredb-base/mset16: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb-split/mset16: memtier used 77% of its cores - the row measures the client, not the server.

## environment

```
run_id=release-558477c/before-after/4c-p1-run3
date_utc=2027-01-01T22:30:27Z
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
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=1 duration=20 warmup=5 runs=1 profile=hw
tests: get set mixed mget16 mset16 (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=1000000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: off (PERF=0)
targets: shardcoredb-split shardcoredb-base shardcoredb
source: 558477cab8f3f812da07cc431d4bb8d7b2c410d2
shardcoredb binaries (sha256): shardcoredb-split=292a65cedd5b1800afe8a99b02679043866551c1d8eadd02bb65da4d9c65df91 shardcoredb-base=572523f955769ce568d629b3afc78f20f8ba83b86f30f325a75e2fc5cd0f3040 shardcoredb=292a65cedd5b1800afe8a99b02679043866551c1d8eadd02bb65da4d9c65df91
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
  load_average=5.74 6.99 7.73
  container scbench-client cpu=0.00% mem=256KiB / 7.667GiB
  container (other work) cpu=0.00% mem=900KiB / 7.667GiB
  container (other work) cpu=0.00% mem=349.7MiB / 3GiB
machine state at end:
  load_average=8.48 8.15 8.04
  container scbench-client cpu=0.00% mem=388KiB / 7.667GiB
  container (other work) cpu=0.00% mem=900KiB / 7.667GiB
  container (other work) cpu=0.00% mem=349.7MiB / 3GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=3.81 4.88 4.92 1/679 20
    swap_total_kb=1048572 swap_used_kb=465140 swap_pages_in_sample=0 (2 s)
      (465140 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7286552 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-3 (4 logical CPUs on 4 physical cores)
    client_cpus=4-7 (4 logical CPUs on 4 physical cores)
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
