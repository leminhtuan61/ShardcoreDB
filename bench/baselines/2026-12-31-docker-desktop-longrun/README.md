# 2026-12-31-docker-desktop-longrun

The two-hour run with overwrites and expiry, repeated: ShardcoreDB and Valkey 9.2.2 (one
process, `io-threads 2`) on 2 cores, one run per server, each in an invocation of its own.
The run of 2026-12-28 ([`2026-12-28-docker-desktop-expiry/`](../2026-12-28-docker-desktop-expiry/README.md#the-two-hour-run-was-disturbed))
was disturbed by other work in the same VM and gave no figure; this one ran with no other
container running.

- `shardcoredb/`: `main` at `77b89fe`, default build (the `replication` feature off). The
  binary is the one of the figures of 2026-12-30: sha256 `54124d98…d60356` in `env.txt` and
  `conditions.txt`, the value in every `env.txt` of
  [`2026-12-30-docker-desktop-combined/`](../2026-12-30-docker-desktop-combined/README.md).
- `valkey/`: Valkey 9.2.2 (`valkey-io2`), the image digest is in `env.txt`.

The test (`TESTS=longrun`): load 4,000,000 keys (16-byte keys, 32-byte values, a TTL of one
hour), then two hours of a closed-loop load of 150 connections at pipeline 1: `SET` with a
5 s TTL, `SET` with a TTL of one hour and values of 20 to 430 bytes, and `GET`, 1 : 1 : 2,
on random keys of the loaded range. memtier records every second; a sampler beside the
server reads its RSS, `DBSIZE` and `INFO memory` once a second.

**These are laptop figures**: Apple M1 Pro, 16 GB, macOS 14.5, Docker Desktop 24.0.6 with a
Linux VM of 8 vCPUs and 7.7 GB (kernel 6.4.16-linuxkit), the load generator (memtier 2.6.2)
in the same VM on the 6 vCPUs the server does not have. They say nothing about more than 4
cores or about real Linux hardware. **One run per server, at different hours of one night**:
there is no run-to-run spread, and the two servers did not see the same machine (see
[the host](#the-host-was-not-idle)). The tables are in [`tables.md`](tables.md), the output
of [`tables.py`](tables.py); what they show is in
[`docs/benchmarks.md`](../../../docs/benchmarks.md#a-two-hour-run-with-overwrites-and-expiry-2026-12-31).

## Invocations

| Directory | Lock held | Load, local time 2026-12-31 | macOS load (1 min): at start, lowest, mean, highest during | Other containers, all paused |
|---|---|---|---|---|
| `shardcoredb/` | 00:15:00 to 02:20:06 | 00:18:56 to 02:18:56 | 7.3, 6.9, 9.6, 13.3 | 3 (1.75 GiB at the start, 1.72 GiB at the end) |
| `valkey/` | 03:15:00 to 05:25:18 | 03:24:24 to 05:24:24 | 3.6, 3.6, 5.8, 11.5 | 3 at the start, 2 at the end (1.84 GiB, then 1.25 GiB) |

`conditions.txt` in each directory has the exact times, the macOS load average and swap, the
power source, `docker ps`, the paused containers with their memory, the free memory of the
VM, the `pmset -g log` check, a summary of the once-a-minute samples and the sha256 of the
server binaries in the images. `host-samples.tsv` has the samples themselves.

## Conditions

- **The lock.** A lock directory shared by every benchmark run on the machine was held for
  each invocation, with 55 minutes between the two.
- **Other containers.** Other work shares the VM; its containers were paused (`docker
  pause`) while the lock was held. No container other than those of the harness was in state
  running at the start, at the end, or in any of the once-a-minute samples (121 and 123).
  Paused containers use no CPU but keep their memory; the VM had 7.0 GB available at the
  start of `shardcoredb/` and 6.4 GB one minute into the load of `valkey/`.
- **Sleep, thermal, CPU limit.** AC power; `caffeinate -s -i` ran for each slot; `pmset -g
  log` showed no sleep, wake, thermal or CPU limit event inside either invocation, and
  `pmset -g therm` recorded no thermal or performance warning.
- **The VM.** The preflight ran with `STRICT=1` and gave no warning in the committed
  invocations (`preflight.txt`). Each server needed a second start: see the notes.
- **By these conditions both runs count as results.** What the conditions do not cover is
  below.

### The host was not idle

No process was stopped for the runs. The Mac ran its desktop applications and its own
background services all night, and 11.6 to 12.8 GB of its swap were in use. Its 1-minute load
average was 6.9 to 13.3 (median 9.4) during ShardcoreDB's run and 3.6 to 11.5 (median 5.6)
during Valkey's. Part of that is the benchmark: ShardcoreDB's run kept the VM process at
about 6 busy cores (2 server threads at 98% each, and memtier at 70% of its 6 vCPUs),
Valkey's at about 3.5 (memtier at 26%). The share of the rest in the load cannot be
separated from the samples. In `host-samples.tsv` the three busiest processes of each minute
are, besides the VM, browser processes (14% to 100% of a core in most samples), macOS
background services (`mediaanalysisd`, `ReportCrash`, `mds`) and desktop applications.
Applications are named by kind in that file; system processes keep their names.

The load generator's memory grows through the run: memtier keeps its per-second figures in
memory. During Valkey's run the memory of its container was read once a minute
(`valkey/client-memory.tsv`): 46 MB of anonymous memory at the start of the load, 1,225 MB
at its end. The VM's available memory fell from 6.41 to 4.75 GB in that run and from 6.47 to
5.39 GB in ShardcoreDB's, where the container was not read. The VM swapped out 2,138 pages
during Valkey's run and none during ShardcoreDB's; it swapped in 447 and 61.

## Files

Each directory holds what `bench/run.sh` wrote: `results.csv` (one row for the load and one
for the two hours), `summary.md`, `env.txt`, `preflight.txt`, `hostinfo.txt`, `threads.csv`
(CPU time and context switches of every server thread), and with them `conditions.txt`,
`host-samples.tsv` and `info-memory.txt` (`INFO memory` before and after each step). Under
`raw/run1/<server>/longrun/`: `samples.txt` (the sampler: RSS, `DBSIZE`, `used_memory`,
`log_dead_bytes`), `memtier-timeseries.json` (memtier's per-second figures), `meta`,
`client.times` and `info_memory.*`; next to them the server's `info_end.txt` and
`server.log`.

A line of `host-samples.tsv`: time; macOS 1-minute load average; containers of other work
in state running; those paused; the three busiest processes of the Mac with their share of
a core in percent; and of the VM: load averages (1, 5, 15 min), available memory and free
swap in MB, and the counters of pages swapped in and out.

`max_ms` in `results.csv` (603,979.775 for both servers, and for the load of ShardcoreDB) is
not a latency that was measured: the per-second series has no second above 67 ms for
ShardcoreDB and none above 69 ms for Valkey in p99.9, and the run of 2026-12-28 has the same
value. Where it comes from was not looked into.

## Commands

From the repository root at `77b89fe`:

```sh
L="PROFILE=hw STRICT=1 RUNS=1 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 KEYS=4000000 TESTS=longrun LONGRUN_SECONDS=7200 PREFLIGHT_MAX_LOAD=3 PREFLIGHT_WAIT=120"
env $L TARGETS=shardcoredb RUN_ID=night-longrun-shardcoredb-a2 ./bench/run.sh
env $L TARGETS=valkey-io2  RUN_ID=night-longrun-valkey-a2 ./bench/run.sh

python3 bench/baselines/2026-12-31-docker-desktop-longrun/tables.py > bench/baselines/2026-12-31-docker-desktop-longrun/tables.md
```

The server image was built before the first slot with `cargo build -j 4` in place of `cargo
build` in `bench/shardcoredb.Dockerfile` (other work shares the machine); nothing else in
the checkout differed from `77b89fe`, and the binary is the one named above.

## How the tables are made

`tables.py` takes memtier's per-second counts and percentiles and the sampler's readings.
A 5-minute figure is the median of the 300 per-second values of the bucket (throughput, and
each of p50, p99 and p99.9, which are themselves percentiles of one second). The drift is
the median of the first 1,800 seconds against that of the last 1,800. A dip is a second
with less than 90% of the median throughput of its own 5 minutes; seconds at most 10 s
apart count as one dip. Every dip is listed with the nearest once-a-minute sample of the
host and the VM.

## Discarded and notes

- `shardcoredb/`: the first start (00:16:18) ended at the strict preflight, before any
  server ran: the VM paged one page during the 2 s sample. The second start, 00:18:19, is
  the committed one. It was given `PREFLIGHT_MAX_LOAD=3 PREFLIGHT_WAIT=120`, but its
  preflight found the VM's 1-minute load average at 0.52, below the default limit of 1.
- `valkey/`: the first start (03:16) ended at the strict preflight as well: after the wait
  of 300 s the VM's 1-minute load average was 1.03, against a limit of 1, with three
  containers of other work paused and none running. The second start, 03:22:20, is the
  committed one, with `PREFLIGHT_MAX_LOAD=3 PREFLIGHT_WAIT=120`; its preflight found 1.17.
- The memory of the load generator's container was read once a minute in Valkey's run only
  (one `docker exec` a minute more than in ShardcoreDB's run).
- Nothing else was discarded.
