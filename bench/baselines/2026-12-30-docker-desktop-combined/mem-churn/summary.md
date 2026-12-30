# Memory combined-mem-churn

Up to 3 repeat(s) per cell, each in a fresh server; keys are 16B; loaded over 100 connections, every key written once. Values are the median over repeats; spread = half-range as ±%, with the full (max-min)/mean in parentheses.

Value content: random (`random` = random bytes, `repeat` = one repeated byte). Baseline for relative cost: `shardcoredb` (recorded with the results).

- payload = key bytes + value bytes of every key stored.
- memory (RSS) = RSS after the load - RSS of the empty server; memory (used_memory) = the same from the server's own `INFO` figure.
- bytes/key = memory / keys; overhead B/key = bytes/key (RSS) - payload per key; ratio = bytes/key (RSS) / payload per key.
- efficiency = payload / memory: the share of the server's memory that is the user's data. Above 100% the server stores the values in less than their size.
- overhead % = (memory - payload) / payload.
- vs `shardcoredb` = memory (RSS) / memory (RSS) of `shardcoredb` in the same cell - 1.
- MB = 2^20 bytes.

## memory: churn

At 1,000,000 keys: load, delete a random 90% of the keys, wait for RSS to settle, then load as many new keys with 100B values. Memory columns are RSS minus the RSS of the empty server. "survivors, fresh" is a fresh server loaded with only the keys that survived the delete; "held / fresh" is the memory held after the delete as a multiple of that. A target named `<server>+<feature>` is the same server with an opt-in reclaim feature on.

| value B | content | TTL | target | loaded MB | after delete MB | used_memory after delete MB | live keys | settle s | survivors, fresh MB | held / fresh | spread | held / fresh (used_memory) | after reload MB | repeats |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 32 | random | yes | shardcoredb | 82.9 | 32.4 | 13.7 | 100,000 | 0 | 11.6 | 2.79 | ±0.6% (1.2%) | 1.51 | 143.2 | 3 |
| mixed | random | yes | shardcoredb | 160.1 | 43.6 | 23.7 | 100,000 | 0 | 19.2 | 2.27 | ±0.3% (0.7%) | 1.57 | 153.7 | 3 |

The same in percent. "payload deleted" is the share of the loaded payload that the delete removed; "memory returned" is the share of the loaded memory that was given back when RSS had settled (negative = it grew). Efficiency is payload / memory by RSS for what the server holds at that point.

| value B | content | TTL | target | payload deleted | memory returned (RSS) | memory returned (used_memory) | efficiency loaded | efficiency after delete | efficiency after reload | after delete vs shardcoredb | after reload vs shardcoredb |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 32 | random | yes | shardcoredb | 90.0% | 60.9% | 81.2% | 55.2% | 14.1% | 72.7% | +0.0% | +0.0% |
| mixed | random | yes | shardcoredb | 90.0% | 72.8% | 84.1% | 76.5% | 28.1% | 72.7% | +0.0% | +0.0% |

## warnings

- churn k1000000-v32-ttl random shardcoredb RSS after the delete (MB): repeats differ by 2.3% (31.7, 32.5, 32.4)
- churn k1000000-vmixed-ttl random shardcoredb RSS after the delete (MB): repeats differ by 1.2% (43.3, 43.9, 43.6)

## environment

```
run_id=combined-mem-churn
suite=memory
date_utc=2026-12-30T05:34:51Z
host_os=Darwin 23.5.0 arm64
docker_server=24.0.6
docker_os=Docker Desktop
docker_kernel=6.4.16-linuxkit
docker_ncpu=8
docker_mem_bytes=8232906752
host_cpu=Apple M1 Pro
thp=always [madvise] never
memtier=memtier_benchmark v=2.6.2 sha=00000000:0 bits=64 libevent=2.1.12-stable openssl=OpenSSL 3.0.2 15 Mar 2022 prometheus=yes
server_cpus=0-1 client_cpus=2-7
targets: shardcoredb
parts: churn (repeats=3)
static: key_counts=1000000 4000000 cells=8:ttl 32:ttl 64:ttl 128:ttl 256:ttl 1024:ttl 32:nottl mixed:ttl mixed:nottl
mixed value sizes (memtier --data-size-list): 20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 (mean 112.5000 bytes)
value content: random
baseline for relative cost: shardcoredb
load: memtier threads=4 clients=25 conns=100 pipeline=1 key_bytes=16 ttl_seconds=3600 key pattern P, every key written once
pipeline part: cell=32:ttl keys=1000000 pipelines=1,16
churn: cells=32:ttl mixed:ttl keys=1000000 delete_pct=90 seed=1 reload_value_bytes=100 reclaim_rows=1
settle: window=10s pct=1 max=180s
headroom_mb=2048
source: 77b89feba05e738a6d502e2749f032a5b214d397
server source last changed in: 7e8eea62b963e5a0d38cff41f860cd976437da36
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 not pulled
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redis:8.12.2 redis@sha256:f0f308ce3b9a22a57e11df9e8d7fdfc48daf4351c3ca3d2c017a2fb0e9df071a
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  scbench-kevy:6.0.0 not pulled
  scbench-shardcoredb-base:local sha256:20d122fbdb67a8be3e91651d6939c4bfc381351adf5bba8bff7e93ebb4d12f19
  scbench-shardcoredb:local sha256:52cca0a211ea7e699f19b01ed367688255e4ff29bef60a5d946dcd777d2e3aa0
  scbench-tools:local sha256:c5fed232622bc1227394f67aaddc1ef4f32a71e6f00588d9ace5d8658b18baf7
  scbench-valkey-cluster:9.2.2 not pulled
  valkey/valkey:9.2.2 valkey/valkey@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d
server command lines and settings changed at run time:
  shardcoredb: scbench-shardcoredb:local ["shardcoredb","--port","7383","--bind","127.0.0.1","--threads","2","--exact-queue-size"]
machine state at start:
  load_average=4.39 5.93 9.19
  docker_host_mem_available_mb=7153
  container scbench-client cpu=0.00% mem=260KiB / 7.667GiB
machine state at end:
  load_average=3.06 4.08 7.39
  docker_host_mem_available_mb=7164
  container scbench-client cpu=0.00% mem=556KiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.86 3.08 8.24 1/645 20
    swap_total_kb=1048572 swap_used_kb=467032 swap_pages_in_sample=0 (2 s)
      (467032 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7320784 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    containers: none
  warnings: 0
  waited 45s for the load average before this report
memory of the docker host before each cell:
  05:30:09Z churn/k1000000-v32-ttl/shardcoredb/rep1: available=7151MB estimated_need=294MB headroom=2048MB; other containers: 
  05:30:55Z churn/k1000000-vmixed-ttl/shardcoredb/rep1: available=7152MB estimated_need=483MB headroom=2048MB; other containers: 
  05:31:43Z churn/k1000000-v32-ttl/shardcoredb/rep2: available=7147MB estimated_need=294MB headroom=2048MB; other containers: 
  05:32:30Z churn/k1000000-vmixed-ttl/shardcoredb/rep2: available=7158MB estimated_need=483MB headroom=2048MB; other containers: 
  05:33:17Z churn/k1000000-v32-ttl/shardcoredb/rep3: available=7160MB estimated_need=294MB headroom=2048MB; other containers: 
  05:34:04Z churn/k1000000-vmixed-ttl/shardcoredb/rep3: available=7163MB estimated_need=483MB headroom=2048MB; other containers:
```
