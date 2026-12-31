#!/usr/bin/env python3
"""Tables of what bench/verify.sh has measured, as markdown.

    verify_tables.py <bench/results/RUN_ID>      # everything that is there
    verify_tables.py --start <directory>         # the table of node-start.sh only

Reads <dir>/throughput/<medium>-<threads>t-p<pipeline>-<config>-r<repeat>/
(results.csv of run.sh and, for the cluster, the CPU of the nodes per test),
<dir>/failover-<how>/failover.csv and <dir>/start/start.csv.

Every figure is the median of the repeats and is given with the least and
the greatest of them. A ratio of two configurations is the ratio of the
medians; it is called `ahead` or `behind` only if every repeat of the one is
on that side of every repeat of the other, and `overlap` otherwise. A cell in
which the load generator used CLIENT_BOUND_PCT percent of its cores or more
in a repeat is marked **client-bound**: its throughput is that of the load
generator, not of the server.
"""
import csv
import glob
import os
import re
import sys
from statistics import median

CONFIGS = ["A", "B0", "C"]
NAMES = {"A": "A: plain server", "B0": "B0: one replicated node", "C": "C: three nodes"}
MEDIA = {
    "tmpfs": "data directories on tmpfs",
    "disk": "data directories in the writable layer of the containers, on the file system of the docker host",
}
TESTS = ["get", "set", "mixed"]
# The share of its cores from which the load generator counts as the limit;
# the figure of compare.py.
CLIENT_BOUND_PCT = 70.0
# A percentile at memtier's histogram ceiling is longer than the test itself:
# an artifact of memtier (see report.py), left out.
CEILING_MS = 603979.775
NAME = re.compile(r"(tmpfs|disk)-(\d+)t-p(\d+)-(A|B0|C)-r(\d+)")


def text(path):
    with open(path) as f:
        return f.read()


def table(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def k(n):
    return f"{n / 1000:.0f}k" if n >= 10000 else f"{n / 1000:.1f}k"


def ms(v):
    return f"{v:.2f}" if v < 10 else f"{v:.0f}"


def spread(values, fmt):
    """`median (min–max)`; `n/a` when there is no value."""
    if not values:
        return "n/a"
    return f"{fmt(median(values))} ({fmt(min(values))}–{fmt(max(values))})"


def ratio(a, b):
    """Ratio of the medians of a over b, and whether the repeats overlap."""
    if not a or not b:
        return ""
    r = median(a) / median(b)
    if len(a) < 2 or len(b) < 2:
        return f"{r:.2f}, one run"
    if min(a) > max(b):
        side = "ahead"
    elif max(a) < min(b):
        side = "behind"
    else:
        side = "overlap"
    return f"{r:.2f} ({min(a) / max(b):.2f}–{max(a) / min(b):.2f}), {side}"


def node_cores(step, leader):
    """CPU in cores of the leader and of each follower during one test."""
    cpu = {}
    for when in ("before", "after"):
        path = os.path.join(step, f"nodes_cpu.{when}")
        if not os.path.exists(path):
            return None
        for line in text(path).splitlines():
            _, node, usec, ts = line.split()
            cpu.setdefault(node, {})[when] = (int(usec), float(ts))
    cores = {n: (v["after"][0] - v["before"][0]) / 1e6 / (v["after"][1] - v["before"][1])
             for n, v in cpu.items() if len(v) == 2}
    if leader not in cores:
        return None
    return cores[leader], [c for n, c in sorted(cores.items()) if n != leader]


def read_throughput(root):
    """{(medium, threads, pipeline, test, config): [row per repeat]}"""
    cells = {}
    for d in sorted(glob.glob(os.path.join(root, "throughput", "*"))):
        m = NAME.fullmatch(os.path.basename(d))
        if not m or not os.path.exists(os.path.join(d, "done")):
            continue
        medium, threads, pipeline, config, _ = m.groups()
        target = os.path.join(d, "run1", "shardcoredb")
        leader = None
        if os.path.exists(os.path.join(target, "leader.txt")):
            leader = text(os.path.join(target, "leader.txt")).strip()
        for r in table(os.path.join(d, "results.csv")):
            if r["test"] not in TESTS:
                continue
            row = {name: float(r[name]) for name in (
                "ops_sec", "p50_ms", "p99_ms", "p999_ms", "server_cpu_cores", "client_cpu_pct")}
            row["client_cpus"] = r["client_cpus"]
            row["server_cpus"] = r["server_cpus"]
            if leader:
                cores = node_cores(os.path.join(target, r["test"]), leader)
                if cores:
                    row["server_cpu_cores"], row["follower_cores"] = cores
            cells.setdefault((medium, int(threads), int(pipeline), r["test"], config), []).append(row)
    return cells


def throughput_tables(cells, out):
    groups = sorted({key[:3] for key in cells}, key=lambda g: (g[0] != "tmpfs", g[1], g[2]))
    for medium, threads, pipeline in groups:
        some = next(v for key, v in cells.items() if key[:3] == (medium, threads, pipeline))[0]
        out(f"\n**{MEDIA[medium]}; {threads} thread{'s' if threads != 1 else ''} per node; pipeline {pipeline}; "
            f"load generator on cores {some['client_cpus']}**\n")
        out("| test | configuration | ops/s, median (min–max) | p50 ms | p99 ms | p99.9 ms | against A | "
            "against B0 | leader CPU (cores) | followers CPU (cores) | load generator CPU | runs |")
        out("|---|---|---|---|---|---|---|---|---|---|---|---|")
        for test in TESTS:
            def ops(config):
                return [r["ops_sec"] for r in cells.get((medium, threads, pipeline, test, config), [])]
            for config in CONFIGS:
                g = cells.get((medium, threads, pipeline, test, config))
                if not g:
                    continue
                def lat(name):
                    return spread([r[name] for r in g if r[name] < CEILING_MS], ms)
                client = [r["client_cpu_pct"] for r in g]
                bound = " **client-bound**" if max(client) >= CLIENT_BOUND_PCT else ""
                followers = [c for r in g for c in r.get("follower_cores", [])]
                out(f"| {test} | {NAMES[config]} | {spread(ops(config), k)}{bound} | {lat('p50_ms')} | "
                    f"{lat('p99_ms')} | {lat('p999_ms')} | "
                    f"{'' if config == 'A' else ratio(ops(config), ops('A'))} | "
                    f"{ratio(ops(config), ops('B0')) if config == 'C' else ''} | "
                    f"{spread([r['server_cpu_cores'] for r in g], lambda v: f'{v:.2f}')} | "
                    f"{spread(followers, lambda v: f'{v:.2f}') if followers else ''} | "
                    f"{median(client):.0f}% ({min(client):.0f}–{max(client):.0f}) | {len(g)} |")


def failover_table(root, out):
    dirs = sorted(glob.glob(os.path.join(root, "failover-*", "failover.csv")))
    if not dirs:
        return
    out("\n**Failover: the leader taken away under single writes**\n")
    out("| the leader is | runs | found a new leader | from the command to the first answered write ms, "
        "median (min–max) | worst | gap between the last answered write before and that one ms, median (min–max) | worst |")
    out("|---|---|---|---|---|---|---|")
    words = {"kill": "killed (`docker kill`, SIGKILL)", "stop": "stopped (`docker stop`, SIGTERM)",
             "pause": "frozen (`docker pause`)", "remove": "removed (`MEMBER REMOVE`)"}
    for path in dirs:
        rows = table(path)
        if not rows:
            continue
        how = rows[0]["how"]
        first = [float(r["stop_to_first_write_ms"]) for r in rows if r["stop_to_first_write_ms"]]
        gap = [float(r["failover_ms"]) for r in rows if r["failover_ms"]]
        whole = lambda v: f"{v:.0f}"
        out(f"| {words.get(how, how)} | {len(rows)} | {len(gap)} | {spread(first, whole)} | "
            f"{whole(max(first)) if first else 'n/a'} | {spread(gap, whole)} | {whole(max(gap)) if gap else 'n/a'} |")


def start_table(directory, out):
    path = os.path.join(directory, "start.csv")
    if not os.path.exists(path):
        return
    rows = table(path)
    env = {}
    if os.path.exists(os.path.join(directory, "env.txt")):
        for word in text(os.path.join(directory, "env.txt")).split():
            if "=" in word:
                name, value = word.split("=", 1)
                env.setdefault(name, value)
    out("\n**Start of a node of three until `ready:1`**\n")
    if env:
        out(f"{env.get('threads', '?')} threads per node, `--wal-sync always`, data in docker volumes; a full log "
            f"takes {env.get('writes_that_fill_a_log', '?')} writes of {env.get('value_bytes', '?')} bytes, the "
            f"node was stopped with {env.get('full_log_writes', '?')}; {env.get('writes_while_down', '?')} writes "
            f"while the node was down.\n")
    out("| case | page cache | starts | to `ready:1` s, median (min–max) | "
        "until a snapshot per shard is loaded s, median (min–max) | snapshots loaded |")
    out("|---|---|---|---|---|---|")
    words = {"full-log": "full log, no snapshot", "snapshot": "behind by a snapshot"}
    seen = []
    for r in rows:
        if (r["what"], r["cache"]) not in seen:
            seen.append((r["what"], r["cache"]))
    sec = lambda v: f"{v:.2f}"
    for what, cache in seen:
        g = [r for r in rows if (r["what"], r["cache"]) == (what, cache)]
        loaded = [float(r["snapshots_loaded_s"]) for r in g if r["snapshots_loaded_s"]]
        loads = sorted({r["loads_done"] for r in g})
        out(f"| {words.get(what, what)} | {cache} | {len(g)} | {spread([float(r['ready_s']) for r in g], sec)} | "
            f"{spread(loaded, sec) if loaded else ''} | {' '.join(loads)} |")


def main(args):
    lines = []
    out = lines.append
    if args and args[0] == "--start":
        start_table(args[1], out)
    elif len(args) == 1:
        cells = read_throughput(args[0])
        if cells:
            throughput_tables(cells, out)
        failover_table(args[0], out)
        start_table(os.path.join(args[0], "start"), out)
    else:
        sys.exit(__doc__)
    if not lines:
        sys.exit(f"nothing measured in {args[-1]}")
    print("\n".join(lines).lstrip("\n"))


if __name__ == "__main__":
    main(sys.argv[1:])
