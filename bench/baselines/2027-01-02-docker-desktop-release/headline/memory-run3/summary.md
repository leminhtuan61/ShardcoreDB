# Memory release-558477c/headline/memory-run3

Up to 1 repeat(s) per cell, each in a fresh server; keys are 16B; loaded over 100 connections, every key written once. Values are the median over repeats; spread = half-range as ±%, with the full (max-min)/mean in parentheses.

Value content: random (`random` = random bytes, `repeat` = one repeated byte). Baseline for relative cost: `shardcoredb` (recorded with the results).

- payload = key bytes + value bytes of every key stored.
- memory (RSS) = RSS after the load - RSS of the empty server; memory (used_memory) = the same from the server's own `INFO` figure.
- bytes/key = memory / keys; overhead B/key = bytes/key (RSS) - payload per key; ratio = bytes/key (RSS) / payload per key.
- efficiency = payload / memory: the share of the server's memory that is the user's data. Above 100% the server stores the values in less than their size.
- overhead % = (memory - payload) / payload.
- vs `shardcoredb` = memory (RSS) / memory (RSS) of `shardcoredb` in the same cell - 1.
- MB = 2^20 bytes.

## memory: efficiency (payload / memory by RSS)

| keys | value B | content | TTL | dragonfly | shardcoredb | valkey |
|---|---|---|---|---|---|---|
| 1,000,000 | 8 | random | yes | 24.0% | 38.1% | 26.1% |
| 1,000,000 | 32 | random | yes | 36.4% | 55.3% | 38.7% |
| 1,000,000 | 128 | random | yes | 63.0% | 78.8% | 57.0% |
| 1,000,000 | 1024 | random | yes | 92.4% | 96.2% | 75.6% |
| 1,000,000 | mixed | random | yes | 59.2% | 76.7% | 61.1% |

## memory: cost relative to shardcoredb (memory by RSS)

| keys | value B | content | TTL | dragonfly | valkey |
|---|---|---|---|---|---|
| 1,000,000 | 8 | random | yes | +58.9% | +46.1% |
| 1,000,000 | 32 | random | yes | +52.1% | +43.0% |
| 1,000,000 | 128 | random | yes | +24.9% | +38.3% |
| 1,000,000 | 1024 | random | yes | +4.2% | +27.3% |
| 1,000,000 | mixed | random | yes | +29.5% | +25.5% |

## memory: bytes per key (RSS)

| keys | value B | content | TTL | dragonfly | shardcoredb | valkey |
|---|---|---|---|---|---|---|
| 1,000,000 | 8 | random | yes | 100 | 63 | 92 |
| 1,000,000 | 32 | random | yes | 132 | 87 | 124 |
| 1,000,000 | 128 | random | yes | 228 | 183 | 253 |
| 1,000,000 | 1024 | random | yes | 1,126 | 1,081 | 1,376 |
| 1,000,000 | mixed | random | yes | 217 | 168 | 210 |

## memory: static cells

| keys | value B | content | TTL | target | RSS empty MB | RSS loaded MB | bytes/key (RSS) | spread | bytes/key (used_memory) | payload B/key | overhead B/key | ratio to payload | load ops/s | repeats |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1,000,000 | 8 | random | yes | dragonfly | 13.9 | 109.3 | 100.0 | n/a | 98.6 | 24.0 | 76.0 | 4.17 | 235,333 | 1 |
| 1,000,000 | 8 | random | yes | shardcoredb | 2.1 | 62.1 | 62.9 | n/a | 53.1 | 24.0 | 38.9 | 2.62 | 354,734 | 1 |
| 1,000,000 | 8 | random | yes | valkey | 12.5 | 100.1 | 91.9 | n/a | 92.0 | 24.0 | 67.9 | 3.83 | 152,789 | 1 |
| 1,000,000 | 32 | random | yes | dragonfly | 14.0 | 139.8 | 131.9 | n/a | 130.6 | 48.0 | 84.0 | 2.75 | 228,634 | 1 |
| 1,000,000 | 32 | random | yes | shardcoredb | 2.1 | 84.9 | 86.8 | n/a | 76.1 | 48.0 | 38.8 | 1.81 | 346,759 | 1 |
| 1,000,000 | 32 | random | yes | valkey | 12.5 | 130.8 | 124.0 | n/a | 124.0 | 48.0 | 76.0 | 2.58 | 150,810 | 1 |
| 1,000,000 | 128 | random | yes | dragonfly | 14.0 | 231.8 | 228.4 | n/a | 226.6 | 144.0 | 84.4 | 1.59 | 223,456 | 1 |
| 1,000,000 | 128 | random | yes | shardcoredb | 2.1 | 176.5 | 182.8 | n/a | 172.6 | 144.0 | 38.9 | 1.27 | 348,891 | 1 |
| 1,000,000 | 128 | random | yes | valkey | 12.5 | 253.6 | 252.8 | n/a | 252.1 | 144.0 | 108.8 | 1.76 | 146,712 | 1 |
| 1,000,000 | 1024 | random | yes | dragonfly | 14.0 | 1,087.7 | 1,125.9 | n/a | 1,122.6 | 1,040.0 | 85.9 | 1.08 | 189,973 | 1 |
| 1,000,000 | 1024 | random | yes | shardcoredb | 2.1 | 1,032.9 | 1,080.8 | n/a | 1,069.2 | 1,040.0 | 40.8 | 1.04 | 273,681 | 1 |
| 1,000,000 | 1024 | random | yes | valkey | 12.5 | 1,324.9 | 1,376.2 | n/a | 1,371.9 | 1,040.0 | 336.2 | 1.32 | 117,705 | 1 |
| 1,000,000 | mixed | random | yes | dragonfly | 14.0 | 221.1 | 217.2 | n/a | 214.6 | 128.5 | 88.7 | 1.69 | 222,331 | 1 |
| 1,000,000 | mixed | random | yes | shardcoredb | 2.1 | 162.0 | 167.6 | n/a | 155.8 | 128.5 | 39.1 | 1.30 | 344,877 | 1 |
| 1,000,000 | mixed | random | yes | valkey | 12.5 | 213.1 | 210.4 | n/a | 210.5 | 128.5 | 81.9 | 1.64 | 145,728 | 1 |

## memory: static cells, in percent

| keys | value B | content | TTL | target | payload MB | memory MB (RSS) | memory MB (used_memory) | efficiency (RSS) | efficiency (used_memory) | overhead (RSS) | overhead (used_memory) | vs shardcoredb (RSS) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1,000,000 | 8 | random | yes | dragonfly | 22.9 | 95.3 | 94.0 | 24.0% | 24.3% | 316.6% | 310.8% | +58.9% |
| 1,000,000 | 8 | random | yes | shardcoredb | 22.9 | 60.0 | 50.6 | 38.1% | 45.2% | 162.1% | 121.1% | +0.0% |
| 1,000,000 | 8 | random | yes | valkey | 22.9 | 87.6 | 87.7 | 26.1% | 26.1% | 282.9% | 283.2% | +46.1% |
| 1,000,000 | 32 | random | yes | dragonfly | 45.8 | 125.8 | 124.6 | 36.4% | 36.8% | 174.9% | 172.1% | +52.1% |
| 1,000,000 | 32 | random | yes | shardcoredb | 45.8 | 82.8 | 72.6 | 55.3% | 63.0% | 80.8% | 58.6% | +0.0% |
| 1,000,000 | 32 | random | yes | valkey | 45.8 | 118.3 | 118.3 | 38.7% | 38.7% | 158.4% | 158.4% | +43.0% |
| 1,000,000 | 128 | random | yes | dragonfly | 137.3 | 217.8 | 216.1 | 63.0% | 63.5% | 58.6% | 57.4% | +24.9% |
| 1,000,000 | 128 | random | yes | shardcoredb | 137.3 | 174.4 | 164.6 | 78.8% | 83.4% | 27.0% | 19.9% | +0.0% |
| 1,000,000 | 128 | random | yes | valkey | 137.3 | 241.1 | 240.4 | 57.0% | 57.1% | 75.6% | 75.0% | +38.3% |
| 1,000,000 | 1024 | random | yes | dragonfly | 991.8 | 1,073.7 | 1,070.6 | 92.4% | 92.6% | 8.3% | 7.9% | +4.2% |
| 1,000,000 | 1024 | random | yes | shardcoredb | 991.8 | 1,030.8 | 1,019.7 | 96.2% | 97.3% | 3.9% | 2.8% | +0.0% |
| 1,000,000 | 1024 | random | yes | valkey | 991.8 | 1,312.4 | 1,308.3 | 75.6% | 75.8% | 32.3% | 31.9% | +27.3% |
| 1,000,000 | mixed | random | yes | dragonfly | 122.5 | 207.1 | 204.7 | 59.2% | 59.9% | 69.0% | 67.0% | +29.5% |
| 1,000,000 | mixed | random | yes | shardcoredb | 122.5 | 159.9 | 148.6 | 76.7% | 82.5% | 30.5% | 21.3% | +0.0% |
| 1,000,000 | mixed | random | yes | valkey | 122.5 | 200.6 | 200.7 | 61.1% | 61.0% | 63.7% | 63.8% | +25.5% |

## environment

```
run_id=release-558477c/headline/memory-run3
suite=memory
date_utc=2027-01-01T23:31:16Z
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
targets: shardcoredb valkey dragonfly
parts: static (repeats=1)
static: key_counts=1000000 cells=8:ttl 32:ttl 128:ttl 1024:ttl mixed:ttl
mixed value sizes (memtier --data-size-list): 20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 (mean 112.5000 bytes)
value content: random
baseline for relative cost: shardcoredb
load: memtier threads=4 clients=25 conns=100 pipeline=1 key_bytes=16 ttl_seconds=3600 key pattern P, every key written once
pipeline part: cell=32:ttl keys=1000000 pipelines=1,16
churn: cells=32:ttl mixed:ttl keys=1000000 delete_pct=90 seed=1 reload_value_bytes=100 reclaim_rows=1
settle: window=10s pct=1 max=180s
headroom_mb=2048
source: 558477cab8f3f812da07cc431d4bb8d7b2c410d2
server source last changed in: 31c91c1f6da2f8d2c2353e3d0e18f53e5a19bfa1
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
server command lines and settings changed at run time:
  dragonfly: docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 ["dragonfly","--logtostderr","--port=7381","--bind=127.0.0.1","--proactor_threads=2","--dbfilename=","--version_check=false"]
  shardcoredb: scbench-shardcoredb:local ["shardcoredb","--port","7383","--bind","127.0.0.1","--threads","2","--exact-queue-size"]
  valkey: valkey/valkey:9.2.2 ["valkey-server","--port","7380","--bind","127.0.0.1","--save","","--appendonly","no","--io-threads","2","--maxclients","10000","--latency-tracking","no","--protected-mode","no"]
machine state at start:
  load_average=4.99 6.73 7.13
  docker_host_mem_available_mb=7072
  container scbench-client cpu=0.00% mem=260KiB / 7.667GiB
  container (other work) cpu=0.00% mem=900KiB / 7.667GiB
  container (other work) cpu=0.00% mem=349.7MiB / 3GiB
machine state at end:
  load_average=5.68 6.42 6.95
  docker_host_mem_available_mb=7069
  container scbench-client cpu=0.00% mem=348KiB / 7.667GiB
  container (other work) cpu=0.00% mem=900KiB / 7.667GiB
  container (other work) cpu=0.00% mem=349.7MiB / 3GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=1.67 3.24 3.95 5/682 20
    swap_total_kb=1048572 swap_used_kb=465140 swap_pages_in_sample=0 (2 s)
      (465140 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7241640 thp=always [madvise] never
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
memory of the docker host before each cell:
  23:29:29Z static/k1000000-v8-ttl/shardcoredb/rep1: available=7069MB estimated_need=125MB headroom=2048MB; other containers: 2
  23:29:34Z static/k1000000-v8-ttl/valkey/rep1: available=7069MB estimated_need=125MB headroom=2048MB; other containers: 2
  23:29:42Z static/k1000000-v8-ttl/dragonfly/rep1: available=7068MB estimated_need=125MB headroom=2048MB; other containers: 2
  23:29:49Z static/k1000000-v32-ttl/shardcoredb/rep1: available=7073MB estimated_need=154MB headroom=2048MB; other containers: 2
  23:29:54Z static/k1000000-v32-ttl/valkey/rep1: available=7068MB estimated_need=154MB headroom=2048MB; other containers: 2
  23:30:03Z static/k1000000-v32-ttl/dragonfly/rep1: available=7074MB estimated_need=154MB headroom=2048MB; other containers: 2
  23:30:10Z static/k1000000-v128-ttl/shardcoredb/rep1: available=7073MB estimated_need=273MB headroom=2048MB; other containers: 2
  23:30:14Z static/k1000000-v128-ttl/valkey/rep1: available=7070MB estimated_need=273MB headroom=2048MB; other containers: 2
  23:30:22Z static/k1000000-v128-ttl/dragonfly/rep1: available=7076MB estimated_need=273MB headroom=2048MB; other containers: 2
  23:30:29Z static/k1000000-v1024-ttl/shardcoredb/rep1: available=7069MB estimated_need=1384MB headroom=2048MB; other containers: 2
  23:30:35Z static/k1000000-v1024-ttl/valkey/rep1: available=7071MB estimated_need=1384MB headroom=2048MB; other containers: 2
  23:30:45Z static/k1000000-v1024-ttl/dragonfly/rep1: available=7072MB estimated_need=1384MB headroom=2048MB; other containers: 2
  23:30:53Z static/k1000000-vmixed-ttl/shardcoredb/rep1: available=7072MB estimated_need=254MB headroom=2048MB; other containers: 2
  23:30:59Z static/k1000000-vmixed-ttl/valkey/rep1: available=7074MB estimated_need=254MB headroom=2048MB; other containers: 2
  23:31:07Z static/k1000000-vmixed-ttl/dragonfly/rep1: available=7071MB estimated_need=254MB headroom=2048MB; other containers: 2
```
