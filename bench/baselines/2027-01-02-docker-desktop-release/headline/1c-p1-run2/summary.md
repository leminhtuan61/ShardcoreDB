# Baseline release-558477c/headline/1c-p1-run2

1 run(s); key 16B, value 32B, 1,000,000 keys with TTL; 150 connections (6 threads x 25), pipeline 1; client cpus 1-7. Each row shows the cpuset its server was pinned to and its thread setting (io-threads for Redis/Valkey, shard threads for the others).

Values are the median over runs. Spread = half-range as ±%, with the full (max-min)/mean in parentheses.

## get

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 197,741 | 197,741 | n/a | 0.743 | 1.447 | 3.695 | n/a | 81 | 0.99 | 28% |
| valkey-io1 | 0 | 1 | 130,551 | 130,551 | n/a | 1.087 | 2.223 | 8.255 | n/a | 127 | 0.98 | 24% |

## set

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 187,792 | 187,792 | n/a | 0.775 | 1.495 | 3.455 | n/a | 81 | 0.98 | 28% |
| valkey-io1 | 0 | 1 | 123,132 | 123,132 | n/a | 1.159 | 2.351 | 3.951 | n/a | 127 | 0.98 | 23% |

## mixed

| target | cpus | threads | ops/s | ops/s per core | ops/s spread | p50 ms | p99 ms | p99.9 ms | p99.9 spread | RSS MB | server CPU (cores) | client CPU |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shardcoredb | 0 | 1 | 194,482 | 194,482 | n/a | 0.743 | 1.447 | 3.951 | n/a | 81 | 0.98 | 28% |
| valkey-io1 | 0 | 1 | 136,221 | 136,221 | n/a | 1.047 | 2.127 | 3.551 | n/a | 127 | 0.99 | 24% |

## memory after load

| target | RSS empty MB | RSS loaded MB | bytes/key (RSS delta) | bytes/key spread | load ops/s |
|---|---|---|---|---|---|
| shardcoredb | 2.1 | 80.5 | 82 | n/a | 199,885 |
| valkey-io1 | 11.6 | 129.7 | 124 | n/a | 126,724 |

bytes/key = (RSS after load - RSS empty) / keys. It includes allocator slack and per-thread preallocation, so treat it as an upper bound.

## server threads and counters

| test | target | user CPU (cores) | system CPU (cores) | voluntary switches/s | involuntary switches/s |
|---|---|---|---|---|---|
| get | shardcoredb | 0.12 | 0.86 | 5 | 6 |
| get | valkey-io1 | 0.24 | 0.75 | 4 | 8 |
| set | shardcoredb | 0.13 | 0.86 | 6 | 6 |
| set | valkey-io1 | 0.28 | 0.70 | 5 | 7 |
| mixed | shardcoredb | 0.14 | 0.84 | 5 | 7 |
| mixed | valkey-io1 | 0.24 | 0.74 | 3 | 8 |

CPU time and context switches are summed over the server's threads, from `/proc/<pid>/task/` before and after the step; `threads.csv` has them per thread. An involuntary switch is the kernel taking the CPU away from a thread that wanted to go on.

## environment

```
run_id=release-558477c/headline/1c-p1-run2
date_utc=2027-01-01T23:05:18Z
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
server_cpus=0 client_cpus=1-7 single_cpu(redis-1t)=0
threads: redis-1t_io=1 redis_io=2 valkey_io=1 valkey_io_sweep=off valkey-cluster_nodes=1 dragonfly=1 shardcoredb=1 kevy=1 memtier=6
workload: keys=1000000 key_bytes=16 value_bytes=32 ttl_seconds=3600 conns=150 pipeline=1 duration=30 warmup=10 runs=1 profile=hw
tests: get set mixed (incr_keys=1000 setnx_keys=10000000 setnx_px=60000 overwrite_sizes=20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 zipf_exp=1 distinct_client_seed=1 hot_keys=1 del_keys=4800000 tag_keys=1000000 churn_requests=4)
valkey_maxclients=10000
fixed rate: off
perf: off (PERF=0)
targets: valkey-io1 shardcoredb
source: 558477cab8f3f812da07cc431d4bb8d7b2c410d2
shardcoredb binaries (sha256): shardcoredb=292a65cedd5b1800afe8a99b02679043866551c1d8eadd02bb65da4d9c65df91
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
  load_average=6.59 6.88 6.83
  container scbench-client cpu=0.00% mem=252KiB / 7.667GiB
  container (other work) cpu=0.00% mem=900KiB / 7.667GiB
  container (other work) cpu=0.00% mem=349.7MiB / 3GiB
machine state at end:
  load_average=5.01 5.88 6.40
  container scbench-client cpu=0.00% mem=340KiB / 7.667GiB
  container (other work) cpu=0.00% mem=900KiB / 7.667GiB
  container (other work) cpu=0.00% mem=349.7MiB / 3GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=5.22 5.08 4.83 1/678 20
    swap_total_kb=1048572 swap_used_kb=465140 swap_pages_in_sample=0 (2 s)
      (465140 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7293772 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0 (1 logical CPUs on 1 physical cores)
    client_cpus=1-7 (7 logical CPUs on 7 physical cores)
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
