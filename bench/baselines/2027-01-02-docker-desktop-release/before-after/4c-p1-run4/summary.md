# Baseline release-558477c/before-after/4c-p1-run4

1 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 348,940 | 87,235 | n/a | 0.351 | 1.583 | 3.055 | n/a | 94 | 3.17 | 93% |
| shardcoredb-base | 0-3 | 4 | 347,599 | 86,900 | n/a | 0.359 | 1.519 | 3.199 | n/a | 94 | 3.02 | 92% |
| shardcoredb-split | 0-3 | 4 | 366,510 | 91,627 | n/a | 0.295 | 1.847 | 3.647 | n/a | 94 | 3.23 | 89% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 346,013 | 86,503 | n/a | 0.359 | 1.551 | 2.863 | n/a | 94 | 3.24 | 93% |
| shardcoredb-base | 0-3 | 4 | 339,464 | 84,866 | n/a | 0.367 | 1.535 | 2.911 | n/a | 94 | 2.99 | 92% |
| shardcoredb-split | 0-3 | 4 | 350,889 | 87,722 | n/a | 0.319 | 1.791 | 3.519 | n/a | 94 | 3.16 | 93% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 343,467 | 85,867 | n/a | 0.335 | 1.687 | 4.031 | n/a | 94 | 3.19 | 91% |
| shardcoredb-base | 0-3 | 4 | 348,178 | 87,044 | n/a | 0.351 | 1.535 | 3.055 | n/a | 94 | 3.06 | 92% |
| shardcoredb-split | 0-3 | 4 | 360,521 | 90,130 | n/a | 0.327 | 1.599 | 2.831 | n/a | 94 | 3.38 | 93% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 165,736 | 41,434 | n/a | 0.863 | 1.799 | 4.639 | n/a | 98 | 2.88 | 72% |
| shardcoredb-base | 0-3 | 4 | 173,137 | 43,284 | n/a | 0.807 | 1.735 | 8.063 | n/a | 95 | 2.70 | 74% |
| shardcoredb-split | 0-3 | 4 | 196,166 | 49,042 | n/a | 0.719 | 1.511 | 3.903 | n/a | 96 | 3.06 | 80% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 157,266 | 39,317 | n/a | 0.903 | 1.863 | 4.255 | n/a | 165 | 3.02 | 73% |
| shardcoredb-base | 0-3 | 4 | 179,862 | 44,966 | n/a | 0.791 | 1.679 | 4.511 | n/a | 161 | 2.85 | 75% |
| shardcoredb-split | 0-3 | 4 | 183,970 | 45,992 | n/a | 0.759 | 1.607 | 7.519 | n/a | 164 | 3.24 | 77% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 2.1 | 94.0 | 96 | n/a | 342,286 |
| shardcoredb-base | 1.6 | 93.5 | 96 | n/a | 346,787 |
| shardcoredb-split | 2.1 | 93.8 | 96 | n/a | 353,812 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.73 | 2.43 | 16,063 | 51 |
| get | shardcoredb-base | 0.53 | 2.49 | 17,469 | 54 |
| get | shardcoredb-split | 1.10 | 2.14 | 15,393 | 59 |
| set | shardcoredb | 0.59 | 2.65 | 16,238 | 55 |
| set | shardcoredb-base | 0.51 | 2.48 | 16,418 | 61 |
| set | shardcoredb-split | 0.59 | 2.57 | 18,389 | 60 |
| mixed | shardcoredb | 0.57 | 2.62 | 14,518 | 49 |
| mixed | shardcoredb-base | 0.55 | 2.51 | 15,680 | 70 |
| mixed | shardcoredb-split | 0.61 | 2.77 | 17,356 | 60 |
| mget16 | shardcoredb | 1.73 | 1.15 | 11,624 | 44 |
| mget16 | shardcoredb-base | 1.37 | 1.33 | 19,467 | 30 |
| mget16 | shardcoredb-split | 1.58 | 1.48 | 15,897 | 44 |
| mset16 | shardcoredb | 1.93 | 1.09 | 11,141 | 51 |
| mset16 | shardcoredb-base | 1.52 | 1.33 | 14,701 | 41 |
| mset16 | shardcoredb-split | 1.80 | 1.44 | 12,022 | 52 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 93% of its cores - the row measures the client, not the server.
- shardcoredb-base/get: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb-split/get: memtier used 89% of its cores - the row measures the client, not the server.
- shardcoredb/set: memtier used 93% of its cores - the row measures the client, not the server.
- shardcoredb-base/set: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb-split/set: memtier used 93% of its cores - the row measures the client, not the server.
- shardcoredb/mixed: memtier used 91% of its cores - the row measures the client, not the server.
- shardcoredb-base/mixed: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb-split/mixed: memtier used 93% of its cores - the row measures the client, not the server.
- shardcoredb/mget16: memtier used 72% of its cores - the row measures the client, not the server.
- shardcoredb/mget16: 1 of 1 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mget16: memtier used 74% of its cores - the row measures the client, not the server.
- shardcoredb-split/mget16: memtier used 80% of its cores - the row measures the client, not the server.
- shardcoredb-split/mget16: 1 of 1 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mset16: memtier used 73% of its cores - the row measures the client, not the server.
- shardcoredb-base/mset16: memtier used 75% of its cores - the row measures the client, not the server.
- shardcoredb-split/mset16: memtier used 77% of its cores - the row measures the client, not the server.

## environment

```
run_id=release-558477c/before-after/4c-p1-run4
date_utc=2027-01-01T22:45:29Z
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
  load_average=6.73 7.41 7.64
  container scbench-client cpu=0.00% mem=252KiB / 7.667GiB
  container (other work) cpu=0.00% mem=900KiB / 7.667GiB
  container (other work) cpu=0.00% mem=349.7MiB / 3GiB
machine state at end:
  load_average=9.16 8.39 8.00
  container scbench-client cpu=0.00% mem=384KiB / 7.667GiB
  container (other work) cpu=0.00% mem=900KiB / 7.667GiB
  container (other work) cpu=0.00% mem=349.7MiB / 3GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=3.30 4.54 4.98 1/676 20
    swap_total_kb=1048572 swap_used_kb=465140 swap_pages_in_sample=0 (2 s)
      (465140 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7282692 thp=always [madvise] never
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
