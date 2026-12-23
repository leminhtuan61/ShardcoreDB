#!/usr/bin/env python3
"""Print every table published from the baselines of 2026-12-23, computed from their files.

Usage: python3 bench/baselines/2026-12-23-docker-desktop-2c/tables.py

Reads the three directories 2026-12-23-docker-desktop-{1,2,4}c next to this one. Every
figure is the median over the runs of a row, with the lowest and the highest run in
brackets. Two rows "overlap" when the ranges [min, max] of their runs have a value in
common; only rows that do not overlap are ranked. A row is client-bound when memtier used
70% or more of its vCPUs in at least one run. Standard library only.
"""

import csv
from collections import defaultdict
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
CORES = [1, 2, 4]
TESTS = ["get", "set", "mixed", "overwrite-random"]
CLIENT_BOUND_PCT = 70.0
SERVER = "shardcoredb"
NUMERIC = ["ops_sec", "p50_ms", "p99_ms", "p999_ms", "rss_mb", "server_cpu_cores",
           "client_cpu_pct", "rate_target_ops_sec"]  # fmt: skip


def directory(cores):
    return HERE.parent / f"2026-12-23-docker-desktop-{cores}c"


def current_name(target):
    """The runs predate the project's current name: the target that is not Valkey is this
    server, under the name it had then."""
    return target if target.startswith("valkey") else SERVER


def load(cores, kind, pipeline=None):
    """Rows of one core count: kind is `throughput` (closed loop of the main round),
    `latency` (fixed-rate steps) or `screening` (the io-threads runs)."""
    rows = []
    for path in sorted(directory(cores).glob("*/results.csv")):
        with path.open(newline="") as f:
            rows += list(csv.DictReader(f))
    for row in rows:
        row["target"] = current_name(row["target"])
        for field in NUMERIC:
            row[field] = float(row[field]) if row.get(field) else None
    screening = [r for r in rows if r["run_id"].startswith("screen-")]
    main = [r for r in rows if not r["run_id"].startswith("screen-")]
    if kind == "screening":
        out = screening
    elif kind == "latency":
        out = [r for r in main if r.get("rate_pct")]
    else:
        out = [r for r in main if not r.get("rate_pct")]
    return [r for r in out if pipeline is None or r["pipeline"] == pipeline]


def order(target):
    """ShardcoreDB first, then Valkey."""
    return (target != SERVER, target)


def family(target):
    return "valkey" if target.startswith("valkey-io") else target


def label(target):
    return f"valkey, io-threads {target[len('valkey-io'):]}" if target.startswith("valkey-io") else target


def rng(vals, digits=0):
    fmt = f"{{:,.{digits}f}}"
    return f"{fmt.format(median(vals))} [{fmt.format(min(vals))}..{fmt.format(max(vals))}]"


def overlap(a, b):
    return min(a) <= max(b) and min(b) <= max(a)


def table(headers, body):
    print("| " + " | ".join(headers) + " |")
    print("|" + "|".join("---" if i == 0 else "---:" for i in range(len(headers))) + "|")
    for line in body:
        print("| " + " | ".join(str(c) for c in line) + " |")
    print()


def group(rows):
    """{(test, target): [rows]} of the closed-loop rows."""
    out = defaultdict(list)
    for r in rows:
        if r["test"] not in ("load", "load-zipf") and not r.get("rate_pct"):
            out[(r["test"], r["target"])].append(r)
    return out


def ops(g):
    return [r["ops_sec"] for r in g]


def bound(g):
    return max(r["client_cpu_pct"] for r in g) >= CLIENT_BOUND_PCT


def mark(g):
    return " (client-bound)" if bound(g) else ""


def verdict(a, b):
    if overlap(ops(a), ops(b)):
        return "overlap"
    return "ShardcoreDB" if min(ops(a)) > max(ops(b)) else "Valkey"


def throughput():
    print("# Throughput, closed loop\n")
    for pipeline in ("1", "16"):
        for cores in CORES:
            g = group(load(cores, "throughput", pipeline))
            if not g:
                continue
            runs = max(len(v) for v in g.values())
            print(f"## {cores} core(s), pipeline {pipeline}: median [min..max] of {runs} runs\n")
            body = []
            for test in TESTS:
                for target in sorted({t for (x, t) in g if x == test}, key=order):
                    rows = g[(test, target)]
                    body.append([
                        test, label(target), rng(ops(rows)),
                        f"{median(r['p50_ms'] for r in rows):.3f}",
                        f"{median(r['p99_ms'] for r in rows):.3f}",
                        f"{median(r['p999_ms'] for r in rows):.3f}",
                        f"{median(r['rss_mb'] for r in rows):.0f}",
                        f"{median(r['server_cpu_cores'] for r in rows):.2f}",
                        f"{median(r['client_cpu_pct'] for r in rows):.0f}% (max {max(r['client_cpu_pct'] for r in rows):.0f}%)",
                        "**client-bound**" if bound(rows) else "",
                    ])  # fmt: skip
            table(["test", "target", "ops/s", "p50 ms", "p99 ms", "p99.9 ms", "RSS MB",
                   "server CPU (cores)", "client CPU", ""], body)  # fmt: skip


def comparison():
    print("# ShardcoreDB against Valkey\n")
    print("Ratios of medians. \"ranked\" names the faster server where the runs do not overlap.\n")
    body = []
    for pipeline in ("1", "16"):
        for cores in CORES:
            g = group(load(cores, "throughput", pipeline))
            for test in TESTS:
                scdb = g.get((test, SERVER))
                if not scdb:
                    continue
                single = [t for (x, t) in g if x == test and family(t) == "valkey"]
                if not single:
                    continue
                vk = g[(test, single[0])]
                body.append([pipeline, cores, test, rng(ops(scdb)) + mark(scdb),
                             rng(ops(vk)) + mark(vk), single[0][len("valkey-io"):],
                             f"{median(ops(scdb)) / median(ops(vk)):.2f}", verdict(scdb, vk)])  # fmt: skip
    table(["pipeline", "cores", "test", SERVER, "valkey", "io-threads", "ratio", "ranked"], body)


def latency():
    print("# Latency at a fixed rate, pipeline 1, test get\n")
    print("Rates are 50 and 80% of the median peak of the slowest target at that core count, "
          "the same for every target. Median [min..max] of the runs.\n")  # fmt: skip
    body = []
    for cores in CORES:
        rows = load(cores, "latency", "1")
        g = defaultdict(list)
        for r in rows:
            g[(r["rate_pct"], r["target"])].append(r)
        for (pct, target) in sorted(g, key=lambda k: (float(k[0]), order(k[1]))):
            rs = g[(pct, target)]
            goal = median(r["rate_target_ops_sec"] for r in rs)
            body.append([
                cores, f"{pct}%", label(target), f"{goal:,.0f}", rng(ops(rs)),
                rng([r["p50_ms"] for r in rs], 3), rng([r["p99_ms"] for r in rs], 3),
                rng([r["p999_ms"] for r in rs], 3),
                f"{median(r['server_cpu_cores'] for r in rs):.2f}",
                f"{max(r['client_cpu_pct'] for r in rs):.0f}%",
            ])  # fmt: skip
    table(["cores", "rate", "target", "target ops/s", "ops/s reached", "p50 ms", "p99 ms",
           "p99.9 ms", "server CPU (cores)", "client CPU max"], body)  # fmt: skip


def info_memory(cores, pipeline):
    """{(target, step, when): [MiB per run]}: used_memory from the info-memory.txt files of
    the main round at one pipeline depth."""
    per_run = defaultdict(float)
    for path in sorted(directory(cores).glob(f"main-*-p{pipeline}*/info-memory.txt")):
        for line in path.read_text().splitlines():
            run, target, step, when, _node, *fields = line.split()
            target = current_name(target)
            values = dict(f.split(":", 1) for f in fields)
            per_run[(target, step, when, path.parent.name, run)] += int(values["used_memory"]) / 2**20
    out = defaultdict(list)
    for (target, step, when, _inv, _run), mib in per_run.items():
        out[(target, step, when)].append(mib)
    return out


def memory():
    print("# Memory at pipeline 1\n")
    print("RSS in MB after the load of 1,000,000 keys and after each test, and `used_memory` "
          "from INFO after the step, in MB; medians of the runs. A server runs the tests of one "
          "invocation in order: at 1 core all four, at 2 and 4 cores `get` and `set` in one "
          "invocation and `mixed` and `overwrite-random` in another, each run on a fresh server "
          "with its own load.\n")  # fmt: skip
    body = []
    for cores in CORES:
        rows = load(cores, "throughput", "1")
        info = info_memory(cores, "1")
        for target in sorted({r["target"] for r in rows}, key=order):
            line = [cores, label(target)]
            for step in ["load"] + TESTS:
                rss = [r["rss_mb"] for r in rows if r["target"] == target and r["test"] == step
                       and not r.get("rate_pct")]  # fmt: skip
                used = info.get((target, step, "after"))
                line.append(f"{median(rss):.0f}" if rss else "-")
                line.append(f"{median(used):.0f}" if used else "-")
            body.append(line)
    headers = ["cores", "target"]
    for step in ["load"] + TESTS:
        headers += [f"RSS {step}", f"used {step}"]
    table(headers, body)


def screening():
    print("# Valkey io-threads, screening runs (2 runs of 20 s)\n")
    body = []
    for cores in CORES:
        for pipeline in ("1", "16"):
            g = group(load(cores, "screening", pipeline))
            for (test, target) in sorted(g, key=lambda k: (TESTS.index(k[0]), k[1])):
                rows = g[(test, target)]
                body.append([cores, pipeline, test, label(target), rng(ops(rows)),
                             f"{median(r['server_cpu_cores'] for r in rows):.2f}",
                             f"{max(r['client_cpu_pct'] for r in rows):.0f}%"])  # fmt: skip
    table(["cores", "pipeline", "test", "target", "ops/s", "server CPU (cores)", "client CPU max"], body)


def main():
    throughput()
    comparison()
    latency()
    memory()
    screening()


if __name__ == "__main__":
    main()
