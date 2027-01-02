# Memory release-558477c/build/dragonfly

Up to 1 repeat(s) per cell, each in a fresh server; keys are 16B; loaded over 100 connections, every key written once. Values are the median over repeats; spread = half-range as ±%, with the full (max-min)/mean in parentheses.

Value content: random (`random` = random bytes, `repeat` = one repeated byte). Baseline for relative cost: `dragonfly` (recorded with the results).

- payload = key bytes + value bytes of every key stored.
- memory (RSS) = RSS after the load - RSS of the empty server; memory (used_memory) = the same from the server's own `INFO` figure.
- bytes/key = memory / keys; overhead B/key = bytes/key (RSS) - payload per key; ratio = bytes/key (RSS) / payload per key.
- efficiency = payload / memory: the share of the server's memory that is the user's data. Above 100% the server stores the values in less than their size.
- overhead % = (memory - payload) / payload.
- vs `dragonfly` = memory (RSS) / memory (RSS) of `dragonfly` in the same cell - 1.
- MB = 2^20 bytes.

## memory: efficiency (payload / memory by RSS)

| keys | value B | content | TTL | dragonfly |
|---|---|---|---|---|
| 10,000 | 32 | random | yes | 27.3% |

## memory: cost relative to dragonfly (memory by RSS)

| keys | value B | content | TTL |
|---|---|---|---|
| 10,000 | 32 | random | yes |

## memory: bytes per key (RSS)

| keys | value B | content | TTL | dragonfly |
|---|---|---|---|---|
| 10,000 | 32 | random | yes | 176 |

## memory: static cells

| keys | value B | content | TTL | target | RSS empty MB | RSS loaded MB | bytes/key (RSS) | spread | bytes/key (used_memory) | payload B/key | overhead B/key | ratio to payload | load ops/s | repeats |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 10,000 | 32 | random | yes | dragonfly | 14.2 | 15.8 | 175.7 | n/a | 64.0 | 48.0 | 127.7 | 3.66 | 197,894 | 1 |

## memory: static cells, in percent

| keys | value B | content | TTL | target | payload MB | memory MB (RSS) | memory MB (used_memory) | efficiency (RSS) | efficiency (used_memory) | overhead (RSS) | overhead (used_memory) | vs dragonfly (RSS) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 10,000 | 32 | random | yes | dragonfly | 0.5 | 1.7 | 0.6 | 27.3% | 75.0% | 266.1% | 33.3% | +0.0% |

## environment

```
run_id=release-558477c/build/dragonfly
suite=memory
date_utc=2027-01-01T21:47:12Z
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
targets: dragonfly
parts: static (repeats=1)
static: key_counts=10000 cells=32:ttl
mixed value sizes (memtier --data-size-list): 20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 (mean 112.5000 bytes)
value content: random
baseline for relative cost: dragonfly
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
machine state at start:
  load_average=6.74 6.98 11.33
  docker_host_mem_available_mb=7081
  container scbench-client cpu=0.00% mem=260KiB / 7.667GiB
  container (other work) cpu=0.00% mem=900KiB / 7.667GiB
  container (other work) cpu=0.00% mem=349.7MiB / 3GiB
machine state at end:
  load_average=6.28 6.88 11.27
  docker_host_mem_available_mb=7070
  container scbench-client cpu=0.00% mem=304KiB / 7.667GiB
  container (other work) cpu=0.00% mem=900KiB / 7.667GiB
  container (other work) cpu=0.00% mem=349.7MiB / 3GiB
preflight:
  host:
    kernel=6.4.16-linuxkit arch=aarch64 cpu=Apple
    cpus_online=0-7 isolated=none
    loadavg=2.33 2.68 1.62 2/677 20
    swap_total_kb=1048572 swap_used_kb=465140 swap_pages_in_sample=0 (2 s)
      (465140 kB in swap from earlier, nothing paged during the sample: no warning)
    mem_total_kb=8039948 mem_available_kb=7252016 thp=always [madvise] never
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
  21:47:07Z static/k10000-v32-ttl/dragonfly/rep1: available=7078MB estimated_need=1MB headroom=2048MB; other containers: 2
```
