# Memory combined-mem-static

Up to 3 repeat(s) per cell, each in a fresh server; keys are 16B; loaded over 100 connections, every key written once. Values are the median over repeats; spread = half-range as ±%, with the full (max-min)/mean in parentheses.

Value content: random (`random` = random bytes, `repeat` = one repeated byte). Baseline for relative cost: `shardcoredb` (recorded with the results).

- payload = key bytes + value bytes of every key stored.
- memory (RSS) = RSS after the load - RSS of the empty server; memory (used_memory) = the same from the server's own `INFO` figure.
- bytes/key = memory / keys; overhead B/key = bytes/key (RSS) - payload per key; ratio = bytes/key (RSS) / payload per key.
- efficiency = payload / memory: the share of the server's memory that is the user's data. Above 100% the server stores the values in less than their size.
- overhead % = (memory - payload) / payload.
- vs `shardcoredb` = memory (RSS) / memory (RSS) of `shardcoredb` in the same cell - 1.
- MB = 2^20 bytes.

## memory: efficiency (payload / memory by RSS)

| keys | value B | content | TTL | shardcoredb | valkey |
|---|---|---|---|---|---|
| 1,000,000 | 32 | random | yes | 55.2% | 38.6% |
| 1,000,000 | mixed | random | yes | 76.5% | 61.2% |

## memory: cost relative to shardcoredb (memory by RSS)

| keys | value B | content | TTL | valkey |
|---|---|---|---|---|
| 1,000,000 | 32 | random | yes | +43.0% |
| 1,000,000 | mixed | random | yes | +24.9% |

## memory: bytes per key (RSS)

| keys | value B | content | TTL | shardcoredb | valkey |
|---|---|---|---|---|---|
| 1,000,000 | 32 | random | yes | 87 | 124 |
| 1,000,000 | mixed | random | yes | 168 | 210 |

## memory: static cells

| keys | value B | content | TTL | target | RSS empty MB | RSS loaded MB | bytes/key (RSS) | spread | bytes/key (used_memory) | payload B/key | overhead B/key | ratio to payload | load ops/s | repeats |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1,000,000 | 32 | random | yes | shardcoredb | 1.8 | 84.6 | 86.9 | ±0.1% (0.1%) | 76.1 | 48.0 | 38.9 | 1.81 | 334,992 | 3 |
| 1,000,000 | 32 | random | yes | valkey | 12.4 | 130.9 | 124.3 | ±0.3% (0.6%) | 124.1 | 48.0 | 76.3 | 2.59 | 141,845 | 3 |
| 1,000,000 | mixed | random | yes | shardcoredb | 1.8 | 161.9 | 167.9 | ±0.1% (0.2%) | 155.8 | 128.5 | 39.4 | 1.31 | 310,526 | 3 |
| 1,000,000 | mixed | random | yes | valkey | 12.4 | 212.5 | 209.8 | ±0.2% (0.4%) | 210.2 | 128.5 | 81.3 | 1.63 | 138,758 | 3 |

## memory: static cells, in percent

| keys | value B | content | TTL | target | payload MB | memory MB (RSS) | memory MB (used_memory) | efficiency (RSS) | efficiency (used_memory) | overhead (RSS) | overhead (used_memory) | vs shardcoredb (RSS) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1,000,000 | 32 | random | yes | shardcoredb | 45.8 | 82.9 | 72.6 | 55.2% | 63.0% | 81.0% | 58.6% | +0.0% |
| 1,000,000 | 32 | random | yes | valkey | 45.8 | 118.5 | 118.3 | 38.6% | 38.7% | 158.9% | 158.4% | +43.0% |
| 1,000,000 | mixed | random | yes | shardcoredb | 122.5 | 160.1 | 148.6 | 76.5% | 82.5% | 30.7% | 21.3% | +0.0% |
| 1,000,000 | mixed | random | yes | valkey | 122.5 | 200.1 | 200.5 | 61.2% | 61.1% | 63.3% | 63.6% | +24.9% |

## environment

```
run_id=combined-mem-static
suite=memory
date_utc=2026-12-30T05:29:00Z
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
targets: shardcoredb valkey
parts: static (repeats=3)
static: key_counts=1000000 cells=32:ttl mixed:ttl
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
  valkey: valkey/valkey:9.2.2 ["valkey-server","--port","7380","--bind","127.0.0.1","--save","","--appendonly","no","--io-threads","2","--maxclients","10000","--latency-tracking","no","--protected-mode","no"]
machine state at start:
  load_average=3.79 6.84 10.11
  docker_host_mem_available_mb=7155
  container scbench-client cpu=0.00% mem=280KiB / 7.667GiB
machine state at end:
  load_average=4.91 6.34 9.58
  docker_host_mem_available_mb=7146
  container scbench-client cpu=0.00% mem=480KiB / 7.667GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=0.81 4.12 9.47 1/645 20
    swap_total_kb=1048572 swap_used_kb=467544 swap_pages_in_sample=0 (2 s)
      (467544 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7332212 thp=always [madvise] never
    governor=unknown turbo_disabled=unknown boost=unknown
      (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)
    smt_active=0 smt_control=notimplemented
    server_cpus=0-1 (2 logical CPUs on 2 physical cores)
    client_cpus=2-7 (6 logical CPUs on 6 physical cores)
    numa: no node information (a single node, or not exposed)
    containers: none
  warnings: 0
  waited 75s for the load average before this report
memory of the docker host before each cell:
  05:27:31Z static/k1000000-v32-ttl/shardcoredb/rep1: available=7157MB estimated_need=154MB headroom=2048MB; other containers: 
  05:27:37Z static/k1000000-v32-ttl/valkey/rep1: available=7154MB estimated_need=154MB headroom=2048MB; other containers: 
  05:27:46Z static/k1000000-vmixed-ttl/shardcoredb/rep1: available=7147MB estimated_need=254MB headroom=2048MB; other containers: 
  05:27:51Z static/k1000000-vmixed-ttl/valkey/rep1: available=7155MB estimated_need=254MB headroom=2048MB; other containers: 
  05:28:01Z static/k1000000-v32-ttl/shardcoredb/rep2: available=7151MB estimated_need=154MB headroom=2048MB; other containers: 
  05:28:06Z static/k1000000-v32-ttl/valkey/rep2: available=7150MB estimated_need=154MB headroom=2048MB; other containers: 
  05:28:16Z static/k1000000-vmixed-ttl/shardcoredb/rep2: available=7144MB estimated_need=254MB headroom=2048MB; other containers: 
  05:28:21Z static/k1000000-vmixed-ttl/valkey/rep2: available=7155MB estimated_need=254MB headroom=2048MB; other containers: 
  05:28:30Z static/k1000000-v32-ttl/shardcoredb/rep3: available=7145MB estimated_need=154MB headroom=2048MB; other containers: 
  05:28:35Z static/k1000000-v32-ttl/valkey/rep3: available=7146MB estimated_need=154MB headroom=2048MB; other containers: 
  05:28:44Z static/k1000000-vmixed-ttl/shardcoredb/rep3: available=7148MB estimated_need=254MB headroom=2048MB; other containers: 
  05:28:49Z static/k1000000-vmixed-ttl/valkey/rep3: available=7150MB estimated_need=254MB headroom=2048MB; other containers:
```
