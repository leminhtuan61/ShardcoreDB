#!/usr/bin/env python3
"""Tables of the three-node measurement from the harness's result directories.

    tables.py <bench/results> [--collect <this directory>]

Reads every invocation `c-<threads>t-p<pipeline>-<config>-r<run>` under the
results directory. With --collect it first copies what the tables are made of
into this directory: results.csv (the rows of every invocation, with its
configuration), conditions.csv (machine load and other containers at the
start and end of every invocation) and nodes.csv (CPU of the three nodes and
snapshots per step of the cluster runs). Without it the tables are made from
those three files. Prints markdown.
"""
import csv
import glob
import os
import re
import sys
from statistics import median

CONFIGS = ["A", "B0a", "B0n", "Ca", "Cn", "Cs"]
NAMES = {
    "A": "A: replication off",
    "B0a": "B0: one node, `always`",
    "B0n": "B0: one node, `never`",
    "Ca": "C: three nodes, `always`",
    "Cn": "C: three nodes, `never`",
    "Cs": "C: three nodes, `always`, snapshots",
}
TESTS = ["get", "set", "mixed"]
# A percentile at memtier's histogram ceiling is longer than the test itself:
# an artifact of memtier (see report.py), left out of the medians.
CEILING_MS = 603979.775
HERE = os.path.dirname(os.path.abspath(__file__))


def collect(results):
    rows, conditions, nodes = [], [], []
    for d in sorted(glob.glob(os.path.join(results, "c-*t-p*-*-r*"))):
        m = re.fullmatch(r"c-(\d+)t-p(\d+)-(\w+)-r(\d+)", os.path.basename(d))
        if not m or not os.path.exists(os.path.join(d, "results.csv")):
            continue
        threads, pipeline, config, run = m.groups()
        key = {"config": config, "server_threads": threads, "pipeline": pipeline, "repeat": run}
        for r in csv.DictReader(open(os.path.join(d, "results.csv"))):
            if r["test"] in TESTS:
                rows.append({**key, **{k: r[k] for k in (
                    "test", "ops_sec", "p50_ms", "p99_ms", "p999_ms", "max_ms", "rss_mb",
                    "server_cpu_cores", "client_cpu_pct", "duration_s", "total_ops")}})
        env = open(os.path.join(d, "env.txt")).read()
        cond = {**key, "date_utc": re.search(r"date_utc=(\S+)", env).group(1)}
        for when in ("start", "end"):
            part = env.split(f"machine state at {when}:")[1].split("machine state at")[0].split("preflight:")[0]
            cond[f"load_{when}"] = re.search(r"load_average=(.*)", part).group(1).strip()
            cond[f"other_containers_{when}"] = "; ".join(
                f"{name} {cpu}" for name, cpu in re.findall(r"container (\S+) cpu=(\S+)", part)
                if not name.startswith("scbench-"))
        conditions.append(cond)
        for test in TESTS:
            step = os.path.join(d, "run1", "shardcoredb", test)
            if not os.path.exists(os.path.join(step, "nodes_cpu.before")):
                continue
            leader = open(os.path.join(d, "run1", "shardcoredb", "leader.txt")).read().strip()
            cpu = {}
            for when in ("before", "after"):
                for line in open(os.path.join(step, f"nodes_cpu.{when}")):
                    _, node, usec, ts = line.split()
                    cpu.setdefault(node, {})[when] = (int(usec), float(ts))
            cores = {n: (v["after"][0] - v["before"][0]) / 1e6 / (v["after"][1] - v["before"][1])
                     for n, v in cpu.items()}
            def counter(when, name):
                text = open(os.path.join(step, f"info_replication.{when}")).read()
                return int(re.search(rf"{name}:(\d+)", text).group(1))
            persistence = open(os.path.join(step, "info_persistence.after")).read()
            nodes.append({
                **key, "test": test, "leader": leader,
                "leader_cores": round(cores[leader], 2),
                "follower_cores": " ".join(f"{c:.2f}" for n, c in sorted(cores.items()) if n != leader),
                "snapshots": counter("after", "raft_compactions") - counter("before", "raft_compactions"),
                "writes_shed": counter("after", "raft_writes_shed") - counter("before", "raft_writes_shed"),
                "apply_holds": re.search(r"snapshot_apply_holds:(\d+)", persistence).group(1),
            })
    for name, data in (("results.csv", rows), ("conditions.csv", conditions), ("nodes.csv", nodes)):
        with open(os.path.join(HERE, name), "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(data[0]))
            w.writeheader()
            w.writerows(data)


def load(name):
    return list(csv.DictReader(open(os.path.join(HERE, name))))


def k(n):
    return f"{n / 1000:.0f}k" if n >= 10000 else f"{n / 1000:.1f}k"


def ms(values):
    values = [v for v in values if v < CEILING_MS]
    if not values:
        return "n/a"
    m = median(values)
    return f"{m:.2f}" if m < 10 else f"{m:.0f}"


def main():
    args = sys.argv[1:]
    if "--collect" in args:
        collect(args[0])
    rows, nodes = load("results.csv"), load("nodes.csv")
    cell = {}
    for r in rows:
        cell.setdefault((r["server_threads"], r["pipeline"], r["test"], r["config"]), []).append(r)
    node = {}
    for r in nodes:
        node.setdefault((r["server_threads"], r["pipeline"], r["test"], r["config"]), []).append(r)

    def ops(key):
        return median(float(r["ops_sec"]) for r in cell[key])

    for threads in ("1", "4"):
        for pipeline in ("1", "16"):
            print(f"\n**{threads} server thread{'s' if threads != '1' else ''}, pipeline {pipeline}**\n")
            print("| test | configuration | ops/s, median (min–max) | p50 ms | p99 ms | p99.9 ms (min–max) | "
                  "against A | against B0 | leader CPU (cores) | followers CPU (cores) | runs |")
            print("|---|---|---|---|---|---|---|---|---|---|---|")
            for test in TESTS:
                for config in CONFIGS:
                    key = (threads, pipeline, test, config)
                    g = cell.get(key)
                    if not g:
                        continue
                    o = [float(r["ops_sec"]) for r in g]
                    p999 = [float(r["p999_ms"]) for r in g if float(r["p999_ms"]) < CEILING_MS]
                    vs_a = "" if config == "A" else f"{ops(key) / ops((threads, pipeline, test, 'A')):.2f}"
                    b0 = {"Ca": "B0a", "Cn": "B0n", "Cs": "B0a"}.get(config)
                    vs_b0 = f"{ops(key) / ops((threads, pipeline, test, b0)):.2f}" if b0 else ""
                    followers = ""
                    if key in node:
                        f = [float(x) for r in node[key] for x in r["follower_cores"].split()]
                        followers = f"{median(f):.2f}"
                    print(f"| {test} | {NAMES[config]} | {k(median(o))} ({k(min(o))}–{k(max(o))}) | "
                          f"{ms([float(r['p50_ms']) for r in g])} | {ms([float(r['p99_ms']) for r in g])} | "
                          f"{ms(p999)} ({ms([min(p999)]) if p999 else 'n/a'}–{ms([max(p999)]) if p999 else 'n/a'}) | "
                          f"{vs_a} | {vs_b0} | {median(float(r['server_cpu_cores']) for r in g):.2f} | "
                          f"{followers} | {len(g)} |")

    print("\n**Ratios of the median throughput**\n")
    print("| threads | pipeline | test | C/A `always` | C/A `never` | C/B0 `always` | C/B0 `never` | B0/A `always` | "
          "C with snapshots / C | snapshots per run (all shards) |")
    print("|---|---|---|---|---|---|---|---|---|---|")
    for threads in ("1", "4"):
        for pipeline in ("1", "16"):
            for test in TESTS:
                def ratio(a, b):
                    ka, kb = (threads, pipeline, test, a), (threads, pipeline, test, b)
                    return f"{ops(ka) / ops(kb):.2f}" if ka in cell and kb in cell else ""
                snaps = [int(r["snapshots"]) for r in node.get((threads, pipeline, test, "Cs"), [])]
                print(f"| {threads} | {pipeline} | {test} | {ratio('Ca', 'A')} | {ratio('Cn', 'A')} | "
                      f"{ratio('Ca', 'B0a')} | {ratio('Cn', 'B0n')} | {ratio('B0a', 'A')} | {ratio('Cs', 'Ca')} | "
                      f"{' '.join(map(str, snaps))} |")


if __name__ == "__main__":
    main()
