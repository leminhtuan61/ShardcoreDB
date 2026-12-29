#!/usr/bin/env python3
"""Compare ShardcoreDB with one other server, from the results.csv of one or more runs.

    python3 bench/compare.py [--threads] [--memory] <results dir> [<results dir> ...]

Reads `results.csv` (and with --threads `threads.csv`) of every directory given, a
directory of bench/results/ or of bench/baselines/. Rows are grouped by server cores,
connections, pipeline, value size, test and fixed-rate share; within a group, by target.
Every figure is the median over the runs, with the lowest and the highest run in brackets.
Two servers are ranked only where the ranges [min, max] of their runs have no value in
common. A row marked † is client-bound: memtier used 70% or more of its vCPUs in at least
one run.

Tables:

* throughput: ops/s of each server, their ratio, the ranking, and for the del<N>, mget<N>
  and exists<N> tests also keys per second (ops/s x N);
* latency: p50, p99 and p99.9, RSS after the step, server CPU in cores and client CPU;
* with --threads: the CPU each server thread used during the step, in % of one core
  (median over the runs), from threads.csv; threads below 1% are left out;
* with --memory: RSS after the load of the main key set, the RSS of the empty server, and
  (RSS after load - RSS empty) / keys.

Standard library only.
"""

import argparse
import csv
import re
from collections import defaultdict
from pathlib import Path
from statistics import median

CLIENT_BOUND_PCT = 70.0
SERVER = "shardcoredb"
NUMERIC = ["ops_sec", "p50_ms", "p99_ms", "p999_ms", "rss_mb", "rss_empty_mb", "server_cpu_cores",
           "client_cpu_pct", "rate_target_ops_sec", "keys"]  # fmt: skip


def load(dirs):
    rows, threads = [], []
    for d in dirs:
        with (d / "results.csv").open(newline="") as f:
            for row in csv.DictReader(f):
                row["dir"] = d.name
                rows.append(row)
        if (d / "threads.csv").exists():
            with (d / "threads.csv").open(newline="") as f:
                for row in csv.DictReader(f):
                    row["dir"] = d.name
                    threads.append(row)
    for row in rows:
        for field in NUMERIC:
            row[field] = float(row[field]) if row.get(field) else None
    return rows, threads


def is_load(test):
    return test == "load" or test.startswith("load-")


def keys_per_op(test):
    m = re.fullmatch(r"(mget|exists|del|mset)(\d+)(?:-tag)?", test)
    return int(m.group(2)) if m else 1


def stats(values):
    values = [v for v in values if v is not None]
    if not values:
        return None
    return median(values), min(values), max(values)


def fmt_range(s, digits=0):
    if s is None:
        return ""
    m, lo, hi = s
    return f"{m:,.{digits}f} [{lo:,.{digits}f}..{hi:,.{digits}f}]"


def fmt(v, digits=3):
    return "" if v is None else f"{v:,.{digits}f}"


def group_key(r):
    return (int(r["server_ncpu"]), int(r["conns"]), int(r["pipeline"]), r["value_bytes"], r["test"],
            r.get("rate_pct") or "")  # fmt: skip


def order_targets(targets):
    return sorted(targets, key=lambda t: (t != SERVER, t))


def throughput(groups):
    out = [
        "| cores | conns | pipeline | value B | test | rate | `shardcoredb` ops/s | other | other ops/s"
        " | `shardcoredb` / other | ranked | keys/s `shardcoredb` | keys/s other |",
        "|---:|---:|---:|---:|---|---:|---:|---|---:|---:|---|---:|---:|",
    ]
    for key in sorted(groups, key=lambda k: (k[0], k[1], k[2], k[3], k[5], k[4])):
        by_target = groups[key]
        targets = order_targets(by_target)
        if SERVER not in by_target or len(targets) < 2:
            continue
        other = targets[1]
        a, b = by_target[SERVER], by_target[other]
        sa, sb = stats([r["ops_sec"] for r in a]), stats([r["ops_sec"] for r in b])
        bound_a = max(r["client_cpu_pct"] for r in a) >= CLIENT_BOUND_PCT
        bound_b = max(r["client_cpu_pct"] for r in b) >= CLIENT_BOUND_PCT
        if sa[1] > sb[2]:
            ranked = f"`{SERVER}`"
        elif sb[1] > sa[2]:
            ranked = f"`{other}`"
        else:
            ranked = "no (runs overlap)"
        if ranked != "no (runs overlap)" and (bound_a or bound_b):
            ranked += " (both †)" if bound_a and bound_b else " (one †)"
        n = keys_per_op(key[4])
        cores, conns, pipeline, value, test, rate = key
        out.append(
            f"| {cores} | {conns:,} | {pipeline} | {value} | {test} | {rate + '%' if rate else ''} "
            f"| {fmt_range(sa)}{' †' if bound_a else ''} | `{other}` | {fmt_range(sb)}{' †' if bound_b else ''} "
            f"| {sa[0] / sb[0]:.2f} | {ranked} "
            f"| {f'{sa[0] * n:,.0f}' if n > 1 else ''} | {f'{sb[0] * n:,.0f}' if n > 1 else ''} |"
        )
    return "\n".join(out)


def latency(groups):
    out = [
        "| cores | conns | pipeline | value B | test | rate | server | runs | ops/s | p50 ms | p99 ms | p99.9 ms"
        " | RSS MB | server CPU (cores) | client CPU, median (max) |",
        "|---:|---:|---:|---:|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for key in sorted(groups, key=lambda k: (k[0], k[1], k[2], k[3], k[5], k[4])):
        for target in order_targets(groups[key]):
            g = groups[key][target]
            client = [r["client_cpu_pct"] for r in g]
            bound = max(client) >= CLIENT_BOUND_PCT
            cores, conns, pipeline, value, test, rate = key
            out.append(
                f"| {cores} | {conns:,} | {pipeline} | {value} | {test} | {rate + '%' if rate else ''} | `{target}` "
                f"| {len(g)} | {median(r['ops_sec'] for r in g):,.0f} "
                f"| {fmt_range(stats([r['p50_ms'] for r in g]), 3)} | {fmt_range(stats([r['p99_ms'] for r in g]), 3)} "
                f"| {fmt_range(stats([r['p999_ms'] for r in g]), 3)} | {median(r['rss_mb'] for r in g):,.0f} "
                f"| {median(r['server_cpu_cores'] for r in g):.2f} "
                f"| {median(client):.0f}% ({max(client):.0f}%){' †' if bound else ''} |"
            )
    return "\n".join(out)


def thread_table(threads, rows):
    """Per-thread CPU, median over the runs, for every closed-loop test."""
    ncpu = {(r["dir"], r["run"], r["target"], r["test"]): (int(r["server_ncpu"]), int(r["conns"]), int(r["pipeline"]),
                                                          r["value_bytes"]) for r in rows}  # fmt: skip
    # Threads of one name in one run are added up (Valkey names more than one
    # thread `valkey-server`), then the median is taken over the runs.
    runs = defaultdict(float)
    for t in threads:
        if is_load(t["test"]) or t.get("rate_pct"):
            continue
        runs[(t["dir"], t["run"], t["target"], t["test"], t["comm"])] += float(t["cpu_pct"])
    per = defaultdict(lambda: defaultdict(list))
    for (d, run, target, test, comm), cpu in runs.items():
        per[(ncpu.get((d, run, target, test)), target, test)][comm].append(cpu)
    out = ["| cores | conns | pipeline | value B | server | test | CPU per thread, % of one core (median over runs) |",
           "|---:|---:|---:|---:|---|---|---|"]  # fmt: skip
    for key in sorted(per, key=lambda k: (k[0] or (0,), k[1] != SERVER, k[1], k[2])):
        cells = [f"{name} {median(v):.0f}" for name, v in sorted(per[key].items()) if median(v) >= 1]
        cores, conns, pipeline, value = key[0]
        out.append(f"| {cores} | {conns:,} | {pipeline} | {value} | `{key[1]}` | {key[2]} | {', '.join(cells)} |")
    return "\n".join(out)


def memory_table(rows):
    per = defaultdict(list)
    for r in rows:
        if r["test"] == "load":
            per[(int(r["server_ncpu"]), r["value_bytes"], int(r["keys"]), r["target"])].append(r)
    out = [
        "| cores | value B | keys | server | runs | RSS after load, MB | RSS empty, MB | bytes per key (RSS) |",
        "|---:|---:|---:|---|---:|---:|---:|---:|",
    ]
    for key in sorted(per, key=lambda k: (k[0], int(k[1]) if k[1].isdigit() else 0, k[2], k[3] != SERVER)):
        g = per[key]
        bpk = stats([(r["rss_mb"] - r["rss_empty_mb"]) * 2**20 / r["keys"] for r in g])
        out.append(
            f"| {key[0]} | {key[1]} | {key[2]:,} | `{key[3]}` | {len(g)} | {fmt_range(stats([r['rss_mb'] for r in g]))} "
            f"| {median(r['rss_empty_mb'] for r in g):,.1f} | {fmt_range(bpk, 1)} |"
        )
    return "\n".join(out)


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("dirs", nargs="+", type=Path)
    ap.add_argument("--threads", action="store_true", help="also the CPU of every server thread")
    ap.add_argument("--memory", action="store_true", help="also memory after the load")
    ap.add_argument("--skip", action="append", default=[],
                    help="<dir name>/<run>/<target>: leave out that run of that target")  # fmt: skip
    args = ap.parse_args()
    rows, threads = load(args.dirs)
    skip = set(args.skip)
    rows = [r for r in rows if f"{r['dir']}/{r['run']}/{r['target']}" not in skip]
    threads = [t for t in threads if f"{t['dir']}/{t['run']}/{t['target']}" not in skip]
    groups = defaultdict(lambda: defaultdict(list))
    for r in rows:
        if not is_load(r["test"]):
            groups[group_key(r)][r["target"]].append(r)
    print("Throughput, ops/s (commands per second), median [min..max] over the runs:\n")
    print(throughput(groups))
    print("\nLatency, memory and CPU, median [min..max] over the runs:\n")
    print(latency(groups))
    if args.threads:
        print("\nCPU per server thread:\n")
        print(thread_table(threads, rows))
    if args.memory:
        print("\nMemory after the load of the main key set:\n")
        print(memory_table(rows))


if __name__ == "__main__":
    main()
