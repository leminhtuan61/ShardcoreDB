# Baseline release-558477c/before-after/4c-p1-run2

1 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 4-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 338,934 | 84,733 | n/a | 0.351 | 1.647 | 5.023 | n/a | 94 | 3.24 | 91% |
| shardcoredb-base | 0-3 | 4 | 356,528 | 89,132 | n/a | 0.351 | 1.527 | 2.495 | n/a | 94 | 3.33 | 93% |
| shardcoredb-split | 0-3 | 4 | 347,850 | 86,963 | n/a | 0.351 | 1.551 | 2.895 | n/a | 94 | 2.94 | 93% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 350,571 | 87,643 | n/a | 0.351 | 1.535 | 2.783 | n/a | 94 | 3.10 | 93% |
| shardcoredb-base | 0-3 | 4 | 347,581 | 86,895 | n/a | 0.359 | 1.559 | 2.623 | n/a | 94 | 3.28 | 92% |
| shardcoredb-split | 0-3 | 4 | 345,573 | 86,393 | n/a | 0.359 | 1.535 | 2.911 | n/a | 94 | 3.25 | 92% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 346,632 | 86,658 | n/a | 0.359 | 1.479 | 2.799 | n/a | 94 | 2.98 | 93% |
| shardcoredb-base | 0-3 | 4 | 333,250 | 83,312 | n/a | 0.359 | 1.583 | 4.895 | n/a | 94 | 2.73 | 91% |
| shardcoredb-split | 0-3 | 4 | 354,856 | 88,714 | n/a | 0.351 | 1.511 | 2.687 | n/a | 94 | 3.20 | 93% |

## mget16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 170,328 | 42,582 | n/a | 0.839 | 1.671 | 3.983 | n/a | 97 | 3.24 | 73% |
| shardcoredb-base | 0-3 | 4 | 174,601 | 43,650 | n/a | 0.815 | 1.775 | 3.935 | n/a | 95 | 2.70 | 74% |
| shardcoredb-split | 0-3 | 4 | 178,225 | 44,556 | n/a | 0.767 | 1.775 | 10.495 | n/a | 96 | 3.02 | 76% |

## mset16

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0-3 | 4 | 157,971 | 39,493 | n/a | 0.895 | 1.823 | 6.687 | n/a | 166 | 3.41 | 74% |
| shardcoredb-base | 0-3 | 4 | 178,505 | 44,626 | n/a | 0.799 | 1.663 | 4.031 | n/a | 161 | 2.85 | 74% |
| shardcoredb-split | 0-3 | 4 | 176,617 | 44,154 | n/a | 0.791 | 1.727 | 5.279 | n/a | 164 | 3.04 | 75% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 2.1 | 93.9 | 96 | n/a | 353,474 |
| shardcoredb-base | 1.9 | 93.9 | 96 | n/a | 354,192 |
| shardcoredb-split | 2.1 | 94.4 | 97 | n/a | 314,202 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.56 | 2.68 | 15,300 | 61 |
| get | shardcoredb-base | 0.57 | 2.76 | 16,181 | 64 |
| get | shardcoredb-split | 0.51 | 2.43 | 17,636 | 57 |
| set | shardcoredb | 0.56 | 2.55 | 16,169 | 61 |
| set | shardcoredb-base | 0.98 | 2.30 | 16,091 | 62 |
| set | shardcoredb-split | 0.65 | 2.60 | 16,048 | 40 |
| mixed | shardcoredb | 0.82 | 2.16 | 16,481 | 59 |
| mixed | shardcoredb-base | 0.60 | 2.13 | 17,551 | 50 |
| mixed | shardcoredb-split | 0.58 | 2.62 | 15,695 | 67 |
| mget16 | shardcoredb | 2.15 | 1.09 | 9,833 | 48 |
| mget16 | shardcoredb-base | 1.34 | 1.36 | 20,583 | 34 |
| mget16 | shardcoredb-split | 1.64 | 1.38 | 13,667 | 41 |
| mset16 | shardcoredb | 2.24 | 1.17 | 8,868 | 67 |
| mset16 | shardcoredb-base | 1.48 | 1.37 | 14,610 | 48 |
| mset16 | shardcoredb-split | 1.65 | 1.39 | 12,027 | 41 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## warnings

- shardcoredb/get: memtier used 91% of its cores - the row measures the client, not the server.
- shardcoredb/get: 1 of 1 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/get: memtier used 93% of its cores - the row measures the client, not the server.
- shardcoredb-split/get: memtier used 93% of its cores - the row measures the client, not the server.
- shardcoredb/set: memtier used 93% of its cores - the row measures the client, not the server.
- shardcoredb-base/set: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb-split/set: memtier used 92% of its cores - the row measures the client, not the server.
- shardcoredb/mixed: memtier used 93% of its cores - the row measures the client, not the server.
- shardcoredb/mixed: 1 of 1 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb-base/mixed: memtier used 91% of its cores - the row measures the client, not the server.
- shardcoredb-split/mixed: memtier used 93% of its cores - the row measures the client, not the server.
- shardcoredb-split/mixed: 1 of 1 run(s) contain a latency sample pinned at memtier's histogram ceiling (max_ms = 603979.775). Percentiles are unaffected; any mean latency for these runs is not.
- shardcoredb/mget16: memtier used 73% of its cores - the row measures the client, not the server.
- shardcoredb-base/mget16: memtier used 74% of its cores - the row measures the client, not the server.
- shardcoredb-split/mget16: memtier used 76% of its cores - the row measures the client, not the server.
- shardcoredb/mset16: memtier used 74% of its cores - the row measures the client, not the server.
- shardcoredb-base/mset16: memtier used 74% of its cores - the row measures the client, not the server.
- shardcoredb-split/mset16: memtier used 75% of its cores - the row measures the client, not the server.

## environment

```
run_id=release-558477c/before-after/4c-p1-run2
date_utc=2027-01-01T22:15:25Z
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
  load_average=6.05 7.70 8.78
  container scbench-client cpu=0.00% mem=252KiB / 7.667GiB
  container (other work) cpu=0.00% mem=900KiB / 7.667GiB
  container (other work) cpu=0.00% mem=349.7MiB / 3GiB
machine state at end:
  load_average=7.54 8.11 8.63
  container scbench-client cpu=0.00% mem=384KiB / 7.667GiB
  container (other work) cpu=0.00% mem=900KiB / 7.667GiB
  container (other work) cpu=0.00% mem=349.7MiB / 3GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=5.31 5.14 4.31 1/679 20
    swap_total_kb=1048572 swap_used_kb=465140 swap_pages_in_sample=0 (2 s)
      (465140 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7286244 thp=always [madvise] never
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
