# 2026-12-24-docker-desktop-snapshot

Two measurements on a laptop (Apple M1 Pro, 16 GB, macOS 14.5, Docker Desktop 24.0.6 with a
Linux VM of 8 vCPUs and 7.7 GB): the storage microbenchmarks at 10,000,000 keys, inside the
VM and natively on macOS, and the cost of one snapshot under load for ShardcoreDB and Valkey
9.2.2, inside the VM with the load generator in the same VM. These are laptop figures; they
say nothing about real Linux hardware or more than 2 server cores. The tables and what they
show are in [`docs/benchmarks.md`](../../../docs/benchmarks.md#storage-microbenchmarks-and-snapshot-cost-2026-12-24).

| Directory | What it is |
|---|---|
| `storage-microbench/` | criterion output of 6 runs of `benches/store.rs` of the storage crate: `linux-1` to `-3` in the VM, `macos-1` to `-3` on macOS, run in the order linux-1, macos-1, linux-2, ... Per run, `store/<benchmark>/10000000/new/` holds criterion's `estimates.json`, `sample.json`, `tukey.json` and `benchmark.json`, and `<run>.log` the program's output: the load time, bytes per key, criterion's summary, and the macOS load average and the VM's `/proc/loadavg` at the start and the end |
| `snapshot-2c-p1/` | the `snapshot` test of `bench/run.sh`, 3 runs per server, interleaved |
| `snapshot-2c-p1-r3/` | Valkey's run 3 again, in an invocation of its own (`RUNS=1`), after the discarded one; its files are laid out as in `snapshot-2c-p1/`, with the run as `raw/run1/valkey-io2/` |

## Before every measurement

`docker ps` showed no other container; one database server ran at a time (the containers
of each invocation are listed at the start and the end of its `env.txt`). A lock directory
kept other benchmark runs of this project off the machine, `caffeinate -s -i` kept it from
sleeping, and `pmset -g log` was checked for sleep and wake in the range of every step.

**Discarded:** the laptop lid was closed at 23:08:03 local time (`pmset`: `Clamshell Sleep`,
DarkWake), during the last 13 seconds of the load of Valkey's run 3 in `snapshot-2c-p1/`,
after its snapshot and the 30 s after it. The run spans a lid close, so its figures are not
used: `snapshot_report.py` is run with `--skip snapshot-2c-p1/3/valkey-io2`. Its files stay
in `snapshot-2c-p1/` (`results.csv`, `summary.md` and `raw/run3/valkey-io2/` include it).
It was repeated in `snapshot-2c-p1-r3/` on 2026-12-27, 23:18:03 to 23:22:09 local time,
on mains power with the lid open. Before it, `pmset -g log` showed no sleep or wake since
22:30:57, the macOS load average was 2.85 / 4.01 / 4.99 (1, 5, 15 min), and `docker ps`
showed no container; afterwards `pmset -g log` showed no sleep or wake in its range, and the
load average was 6.28 / 5.54 / 5.42 (the VM under load). The Mac was using about 12.5 GB of
swap, as during the first invocation.

The macOS load average was between 5 and 11 throughout, from other applications (a browser
used most of one core), and the Mac was using about 12.5 GB of swap. The VM's own load
average, which the preflight checks, was below 1 at the start of every invocation.

## Files of `snapshot-2c-p1/`

| File | Content |
|---|---|
| `snapshot-summary.csv` | one row per run and server, written by `snapshot_report.py` (with the discarded run and the repeat from `snapshot-2c-p1-r3/`; see its `run_id`, `run` and `target` columns) |
| `snapshot.csv` | one row per second of load: requests, p50/p99/p99.9 and max latency from memtier, the highest RSS and cgroup anonymous memory sampled in the second, whether a snapshot was in progress, and the window (`before`, `during`, `after`) |
| `results.csv`, `summary.md` | the harness's own report: the whole 135 s of each `snapshot` step as one row, plus the load step |
| `env.txt`, `preflight.txt`, `hostinfo.txt`, `threads.csv` | as in the other directories |
| `raw/run<N>/<target>/snapshot/` | `samples.txt` (the sampler, every 200 ms), `bgsave.txt` (when `BGSAVE` was sent and answered, and the reply), `persistence.after` (`INFO persistence` after the load), `snapshot_files.txt` (the files in `/snapshots` and the file system they are on), `memtier-timeseries.json` (memtier's per-second figures and run times from its `memtier.json`), `meta`, `client.times`, `info_memory.*` |
| `raw/run<N>/<target>/` | `info_end.txt` (full `INFO` at the end, with Valkey's `latest_fork_usec` and `rdb_last_cow_size`) and `server.log` (Valkey logs when its save started and ended, to the millisecond, and its copy-on-write) |

## Commands

From the repository root. The microbenchmarks, in this order (`CRITERION_HOME` sets where
criterion writes; the VM runs are pinned to vCPU 2):

```sh
# linux-1, then macos-1; then the same for -2 and -3.
docker run --rm --cpuset-cpus 2 --security-opt seccomp=unconfined -v "$PWD:/work" -w /work \
  -v shardcoredb-dev-target:/target -v shardcoredb-dev-cargo-registry:/usr/local/cargo/registry \
  -e CARGO_TARGET_DIR=/target/Local-final -e CRITERION_HOME=/work/bench/results/micro/linux-1 \
  shardcoredb-dev cargo bench -p shardcoredb-storage --features bench --bench store
CRITERION_HOME="$PWD/bench/results/micro/macos-1" \
  cargo bench -p shardcoredb-storage --features bench --bench store
python3 bench/criterion_table.py bench/results/micro/{linux,macos}-{1,2,3}
```

Runs 1 wrote to criterion's default directory (`$CARGO_TARGET_DIR/criterion`, and
`target/criterion` on macOS) and were copied from there; runs 2 and 3 used `CRITERION_HOME`
as above. `shardcoredb-dev` is the image `docker/dev/run.sh` builds; `docker/dev/run.sh cargo
bench ...` runs the same thing without the pinning.

The snapshot round, one invocation:

```sh
PROFILE=hw STRICT=1 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 \
  RUNS=3 KEYS=10000000 TARGETS="shardcoredb valkey-io2" TESTS=snapshot RUN_ID=snapshot-2c-p1 \
  ./bench/run.sh
```

The repeat of Valkey's run 3:

```sh
PROFILE=hw STRICT=1 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-1 CLIENT_CPUS=2-7 PIPELINE=1 \
  RUNS=1 KEYS=10000000 TARGETS=valkey-io2 TESTS=snapshot RUN_ID=snapshot-2c-p1-r3 \
  ./bench/run.sh
```

The tables in `docs/benchmarks.md`:

```sh
python3 bench/snapshot_report.py --no-write --skip snapshot-2c-p1/3/valkey-io2 \
  bench/baselines/2026-12-24-docker-desktop-snapshot/snapshot-2c-p1 \
  bench/baselines/2026-12-24-docker-desktop-snapshot/snapshot-2c-p1-r3
python3 bench/criterion_table.py bench/baselines/2026-12-24-docker-desktop-snapshot/storage-microbench/{linux,macos}-{1,2,3}
```

The two CSV files in `snapshot-2c-p1/` were written by the same `snapshot_report.py`
command without `--no-write` and `--skip`, so they hold every run.

The source of both is the commit that added the `snapshot` test and the benchmarks
(`3b92edf`); its server and storage engine are those of `main` at `3d1f7a3`. The
microbenchmark runs were made from the same files before they were committed (the commit
only reformatted `benches/store.rs`).
