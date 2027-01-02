# 2027-01-02-docker-desktop-release

The figures of version 0.1.0: [`bench/release.py`](../../release.py) on `main` at `558477c`, on
2027-01-02 from 04:45 to 08:13. What they show is in
[`docs/benchmarks.md`](../../../docs/benchmarks.md#version-010-2027-01-02).

**These are laptop figures**: Apple M1 Pro, 16 GB, macOS 14.5, Docker Desktop 24.0.6 with a Linux
VM of 8 vCPUs and 7.7 GB (kernel 6.4.16-linuxkit), the load generator in the same VM on the vCPUs
the server does not have. They say nothing about more than 4 cores or about real Linux hardware.

## What is here

| | |
|---|---|
| [`summary.md`](summary.md) | Every table, as the script wrote it |
| `before-after/` | `e782384` (`shardcoredb-base`), this commit (`shardcoredb`, `--multi-key atomic`, the default) and this commit with `--multi-key split` (`shardcoredb-split`), 4 runs |
| `headline/` | ShardcoreDB against Valkey 9.2.2 at pipeline 1, 3 runs; memory per key of ShardcoreDB, Valkey and Dragonfly v2.2.1 (`memory-run*`), 3 runs |
| `hotkey-50/`, `snapshot/`, `hotkey-80/` | Latency with a hot key, and a snapshot under load, 3 runs. **Some of these cells ran on a machine that was slower**, see below |
| `build/` | The two cells that build the images |
| `paging.txt` | Load average, swap and the paging counters of the Mac every 15 seconds, recorded beside the script |

Each cell has the files of `run.sh` or `memory.sh` and `conditions.txt`: the time, the load
average of the Mac, power, lid, sleep, other containers, and the sha256 of every server.
`shardcoredb` and `shardcoredb-split` are the same binary (`292a65ce…df91`), `shardcoredb-base` is
`572523f9…3040`.

## Conditions

- All 44 cells are complete. One was repeated, before it had measured anything: the preflight of
  `build/dragonfly` found that the VM was paging.
- The script had been started once before, at 04:37, and was stopped after 8 minutes: its first
  attempt to build had ended early, and it had then recorded the sha256 of an older image, so that
  it would have refused every later cell. Nothing of that start is here. It has been repaired.
- On AC power with the lid open, no sleep, one server at a time, no other container running (two
  were paused). `mongod` ran on the Mac.
- The swap of the Mac was nearly full throughout, 15.4 to 16.1 of 16.4 GB, used by other
  applications. Little was paged during the cells (table below), most during `memory-run1`, whose
  figures agree with those of the other two runs.

## A slower machine from 06:30 on

`run.sh` warms every server up before its tests. Up to `headline` ShardcoreDB reached 345,000 to
371,000 requests/s there on 2 cores at pipeline 1, and 316,000 once. In six later cells it
reached 205,000 to 280,000: `hotkey-50/2c-run3`, `snapshot/mixed-run1`, `snapshot/set-run1`,
`snapshot/mixed-run2`, `hotkey-80/2c-run2` and `hotkey-80/2c-run3`. Valkey was slower in the
warm-up of every hot-key cell than in `headline`. **The cause is not known.** The load average,
the paging, sleep and the thermal log of macOS do not show it. `before-after` and `headline` were
complete by then. The script did not notice it; it now records the warm-ups and names a slow one.

| cell | start | warm-up, requests/s | paging in / out, MB/s | highest 15 s, MB/s |
|---|---|---|---:|---:|
| `before-after/2c-p1-run1` | 04:48 | `shardcoredb` 363,688, `shardcoredb-base` 361,790, `shardcoredb-split` 360,779 | 1.8 / 1.6 | 24 |
| `before-after/4c-p1-run1` | 04:54 | `shardcoredb` 346,373, `shardcoredb-base` 357,427, `shardcoredb-split` 347,166 | 2.0 / 1.8 | 57 |
| `before-after/2c-p16-run1` | 05:00 | `shardcoredb` 2,875,432, `shardcoredb-base` 2,787,870, `shardcoredb-split` 2,719,053 | 1.8 / 1.4 | 9 |
| `before-after/2c-p1-run2` | 05:03 | `shardcoredb` 348,003, `shardcoredb-base` 371,014, `shardcoredb-split` 350,248 | 0.7 / 0.6 | 11 |
| `before-after/4c-p1-run2` | 05:09 | `shardcoredb` 359,724, `shardcoredb-base` 337,830, `shardcoredb-split` 318,875 | 0.7 / 0.5 | 5 |
| `before-after/2c-p16-run2` | 05:15 | `shardcoredb` 2,825,280, `shardcoredb-base` 2,850,430, `shardcoredb-split` 2,738,373 | 0.6 / 0.8 | 7 |
| `before-after/2c-p1-run3` | 05:18 | `shardcoredb` 355,644, `shardcoredb-base` 367,042, `shardcoredb-split` 369,148 | 0.6 / 0.5 | 11 |
| `before-after/4c-p1-run3` | 05:24 | `shardcoredb` 354,236, `shardcoredb-base` 350,686, `shardcoredb-split` 351,327 | 0.7 / 0.6 | 7 |
| `before-after/2c-p16-run3` | 05:30 | `shardcoredb` 2,853,932, `shardcoredb-base` 2,854,629, `shardcoredb-split` 2,811,301 | 0.3 / 0.0 | 1 |
| `before-after/2c-p1-run4` | 05:33 | `shardcoredb` 316,468, `shardcoredb-base` 367,994, `shardcoredb-split` 362,320 | 0.4 / 0.3 | 6 |
| `before-after/4c-p1-run4` | 05:39 | `shardcoredb` 347,965, `shardcoredb-base` 320,654, `shardcoredb-split` 346,004 | 0.2 / 0.2 | 4 |
| `before-after/2c-p16-run4` | 05:45 | `shardcoredb` 2,886,694, `shardcoredb-base` 2,861,905, `shardcoredb-split` 2,848,311 | 1.3 / 1.3 | 9 |
| `headline/1c-p1-run1` | 05:49 | `shardcoredb` 208,728, `valkey-io1` 140,175 | 0.4 / 0.9 | 7 |
| `headline/2c-p1-run1` | 05:53 | `shardcoredb` 344,915, `valkey-io2` 154,787 | 0.2 / 0.0 | 0 |
| `headline/4c-p1-run1` | 05:57 | `shardcoredb` 361,881, `valkey-io3` 266,783 | 0.4 / 0.4 | 5 |
| `headline/1c-p1-run2` | 06:01 | `shardcoredb` 202,210, `valkey-io1` 139,247 | 0.3 / 0.6 | 4 |
| `headline/2c-p1-run2` | 06:05 | `shardcoredb` 365,373, `valkey-io2` 155,624 | 2.3 / 2.1 | 59 |
| `headline/4c-p1-run2` | 06:09 | `shardcoredb` 357,050, `valkey-io3` 274,788 | 0.8 / 1.2 | 16 |
| `headline/1c-p1-run3` | 06:13 | `shardcoredb` 197,849, `valkey-io1` 144,004 | 0.2 / 0.1 | 2 |
| `headline/2c-p1-run3` | 06:17 | `shardcoredb` 365,936, `valkey-io2` 156,186 | 0.6 / 1.2 | 16 |
| `headline/4c-p1-run3` | 06:21 | `shardcoredb` 358,043, `valkey-io3` 273,447 | 1.1 / 0.8 | 12 |
| `headline/memory-run1` | 06:25 | – | 17.9 / 20.1 | 167 |
| `headline/memory-run2` | 06:27 | – | 4.4 / 4.8 | 21 |
| `headline/memory-run3` | 06:29 | – | 2.8 / 1.9 | 12 |
| `hotkey-50/2c-run1` | 06:32 | `shardcoredb` 357,422, `valkey-io2` 142,478 | 1.6 / 1.9 | 21 |
| `hotkey-50/4c-run1` | 06:38 | `shardcoredb` 339,722, `valkey-io3` 233,064 | 0.8 / 0.6 | 8 |
| `hotkey-50/2c-run2` | 06:44 | `shardcoredb` 355,222, `valkey-io2` 133,578 | 1.2 / 1.1 | 12 |
| `hotkey-50/4c-run2` | 06:50 | `shardcoredb` 341,771, `valkey-io3` 249,656 | 1.2 / 1.1 | 10 |
| `hotkey-50/2c-run3` | 06:56 | `shardcoredb` 279,845, `valkey-io2` 128,696 | 1.6 / 1.9 | 36 |
| `hotkey-50/4c-run3` | 07:02 | `shardcoredb` 311,509, `valkey-io3` 215,113 | 0.6 / 0.3 | 5 |
| `snapshot/mixed-run1` | 07:10 | `shardcoredb` 224,311 | 1.2 / 0.4 | 6 |
| `snapshot/set-run1` | 07:14 | `shardcoredb` 230,081 | 0.5 / 0.0 | 3 |
| `snapshot/mixed-run2` | 07:18 | `shardcoredb` 222,819 | 0.6 / 0.0 | 4 |
| `snapshot/set-run2` | 07:22 | `shardcoredb` 347,060 | 0.5 / 0.1 | 2 |
| `snapshot/mixed-run3` | 07:27 | `shardcoredb` 334,429 | 0.2 / 0.2 | 3 |
| `snapshot/set-run3` | 07:31 | `shardcoredb` 359,845 | 0.2 / 0.3 | 3 |
| `hotkey-80/2c-run1` | 07:36 | `shardcoredb` 360,898, `valkey-io2` 144,116 | 0.7 / 1.1 | 12 |
| `hotkey-80/4c-run1` | 07:42 | `shardcoredb` 351,368, `valkey-io3` 226,625 | 0.8 / 0.6 | 7 |
| `hotkey-80/2c-run2` | 07:48 | `shardcoredb` 230,027, `valkey-io2` 127,842 | 0.3 / 0.4 | 6 |
| `hotkey-80/4c-run2` | 07:54 | `shardcoredb` 340,500, `valkey-io3` 204,835 | 1.1 / 1.5 | 13 |
| `hotkey-80/2c-run3` | 08:00 | `shardcoredb` 204,651, `valkey-io2` 144,243 | 1.3 / 1.0 | 25 |
| `hotkey-80/4c-run3` | 08:07 | `shardcoredb` 358,423, `valkey-io3` 232,603 | 0.5 / 0.6 | 8 |

## Repeating it

```sh
git checkout 558477c
python3 bench/release.py
```
