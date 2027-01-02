#!/usr/bin/env python3
"""Tables of the verification of release 0.1.0 from what bench/verify.sh wrote.

    tables.py [--collect <bench/results/verify-558477c>]

With --collect it first copies what the tables are made of into this
directory: results.csv (a row per invocation and test), reference.csv (the
fixed load on a plain server before every trio of invocations and at the
end), conditions.csv (date, load average and other containers of every
invocation), sync.csv and reference-sync.csv (the plain server against one replicated
node with and without a sync), soak/ and campaign-partition/ (the files of the
hour under faults and of the partition campaign), failover.csv and start/ (start.csv and the env.txt of node-start.sh). Without it the tables are made from
those files. Prints markdown.

A trio is the three invocations A, B0, C of one cell and repeat, run one
after the other. A trio is marked when the reference before it or after it
was more than 10 percent below the median of all references: its figures are
listed but not used. A ratio is taken inside a trio, between invocations a
minute or two apart, and given as the median of the trios with the least and
the greatest; none is given where the load generator limited one of the two
sides (70% or more of its cores in a repeat).
"""
import csv
import glob
import os
import re
import shutil
import sys
from statistics import median

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", ".."))

import verify_tables as vt  # noqa: E402

CONFIGS = ["A", "B0", "C"]
TESTS = ["get", "set", "mixed"]
NAME = re.compile(r"disk-(\d+)t-p(\d+)-(A|B0|C)-r(\d+)")
SLOW = 0.9


def write(name, rows):
    with open(os.path.join(HERE, name), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def collect(root):
    rows, conditions = [], []
    for d in sorted(glob.glob(os.path.join(root, "throughput", "disk-*"))):
        m = NAME.fullmatch(os.path.basename(d))
        if not m or not os.path.exists(os.path.join(d, "done")):
            continue
        threads, pipeline, config, repeat = m.groups()
        key = {"threads": threads, "pipeline": pipeline, "config": config, "repeat": repeat}
        target = os.path.join(d, "run1", "shardcoredb")
        leader = None
        if os.path.exists(os.path.join(target, "leader.txt")):
            leader = vt.text(os.path.join(target, "leader.txt")).strip()
        for r in vt.table(os.path.join(d, "results.csv")):
            if r["test"] not in TESTS:
                continue
            row = {**key, **{n: r[n] for n in (
                "test", "ops_sec", "p50_ms", "p99_ms", "p999_ms", "max_ms", "server_cpu_cores",
                "client_cpu_pct", "server_cpus", "client_cpus", "duration_s", "total_ops")}}
            row["leader_cores"] = row["follower_cores"] = ""
            if leader:
                cores = vt.node_cores(os.path.join(target, r["test"]), leader)
                if cores:
                    row["leader_cores"] = f"{cores[0]:.2f}"
                    row["follower_cores"] = " ".join(f"{c:.2f}" for c in cores[1])
            rows.append(row)
        env = vt.text(os.path.join(d, "env.txt"))
        cond = {**key, "date_utc": re.search(r"date_utc=(\S+)", env).group(1),
                "attempt": re.search(r"attempt=(\d+)", vt.text(os.path.join(d, "done"))).group(1)}
        for when in ("start", "end"):
            part = env.split(f"machine state at {when}:")[1].split("machine state at")[0].split("preflight:")[0]
            cond[f"load_{when}"] = re.search(r"load_average=(.*)", part).group(1).strip()
            cond[f"other_containers_{when}"] = "; ".join(
                f"{name} {cpu}" for name, cpu in re.findall(r"container (\S+) cpu=(\S+)", part)
                if not name.startswith("scbench-"))
        conditions.append(cond)
    write("results.csv", rows)
    write("conditions.csv", conditions)
    write("reference.csv", vt.table(os.path.join(root, "reference.csv")))
    sync = []
    for d in sorted(glob.glob(os.path.join(root, "sync", "disk-*"))):
        m = re.fullmatch(r"disk-1t-p(\d+)-(A|B0n|B0a)-r(\d+)", os.path.basename(d))
        if not m or not os.path.exists(os.path.join(d, "done")):
            continue
        pipeline, config, repeat = m.groups()
        for r in vt.table(os.path.join(d, "results.csv")):
            if r["test"] in TESTS:
                sync.append({"pipeline": pipeline, "config": config, "repeat": repeat, **{n: r[n] for n in (
                    "test", "ops_sec", "p50_ms", "p99_ms", "p999_ms", "server_cpu_cores", "client_cpu_pct")}})
    if sync:
        write("sync.csv", sync)
        write("reference-sync.csv", vt.table(os.path.join(root, "reference-sync.csv")))
    for part, names in (("soak", ("summary.txt", "events.log", "faults.tsv", "samples.tsv", "load.tsv")),
                        ("campaign-partition", ("runs.tsv",))):
        if os.path.isdir(os.path.join(root, part)):
            os.makedirs(os.path.join(HERE, part), exist_ok=True)
            for name in names:
                shutil.copy(os.path.join(root, part, name), os.path.join(HERE, part, name))
    failover = os.path.join(root, "failover-kill", "failover.csv")
    if os.path.exists(failover):
        write("failover.csv", vt.table(failover))
    start = os.path.join(root, "start", "start.csv")
    if os.path.exists(start):
        os.makedirs(os.path.join(HERE, "start"), exist_ok=True)
        write(os.path.join("start", "start.csv"), vt.table(start))
        with open(os.path.join(HERE, "start", "env.txt"), "w") as f:
            f.write(vt.text(os.path.join(root, "start", "env.txt")))


def load(name):
    path = os.path.join(HERE, name)
    return vt.table(path) if os.path.exists(path) else []


def references():
    """({trio: (before, after)}, median of all, rows)"""
    rows = [r for r in load("reference.csv") if r["ops_sec"] != "failed"]
    rates = [float(r["ops_sec"]) for r in rows]
    mid = median(rates)
    trios = {}
    for i, r in enumerate(rows):
        m = re.fullmatch(r"before-(\d+)t-p(\d+)-r(\d+)", r["name"])
        if m and i + 1 < len(rows):
            trios[m.groups()] = (rates[i], rates[i + 1])
    return trios, mid, rows


def ratios(a, b):
    """Median (min–max) of the ratios a/b of the same trios."""
    both = sorted(set(a) & set(b))
    if not both:
        return ""
    r = [a[t] / b[t] for t in both]
    return f"{median(r):.2f} ({min(r):.2f}–{max(r):.2f})"


def main():
    args = sys.argv[1:]
    if args[:1] == ["--collect"]:
        collect(args[1])
    rows = load("results.csv")
    trios, mid, refs = references()
    slow = {t for t, (before, after) in trios.items() if min(before, after) < SLOW * mid}

    rates = [float(r["ops_sec"]) for r in refs]
    print("**The reference**: `get` at pipeline 16 against a plain server on one core, 100,000 keys, 5 s, before "
          "every trio and at the end.\n")
    print(f"{len(rates)} references: median {vt.k(mid)} ops/s, least {vt.k(min(rates))}, greatest "
          f"{vt.k(max(rates))}; {sum(1 for x in rates if x < SLOW * mid)} more than 10% below the median. "
          f"Marked trios: {', '.join(f'{t}t p{p} r{r}' for t, p, r in sorted(slow)) or 'none'}.\n")
    print("| time | before the trio | ops/s | against the median | 1-minute load of the host |")
    print("|---|---|---:|---:|---:|")
    for r in refs:
        x = float(r["ops_sec"])
        print(f"| {r['time'][11:]} | {r['name'].replace('before-', '').replace('-', ' ')} | {vt.k(x)} | "
              f"{x / mid:.2f}{' **slow**' if x < SLOW * mid else ''} | {r['load_1m']} |")

    cell = {}
    for r in rows:
        trio = (r["threads"], r["pipeline"], r["repeat"])
        cell.setdefault((r["threads"], r["pipeline"], r["test"], r["config"]), {})[trio] = r
    for threads in ("1", "2"):
        for pipeline in ("1", "16"):
            some = [g for key, g in cell.items() if key[:2] == (threads, pipeline)]
            if not some:
                continue
            first = next(iter(some[0].values()))
            print(f"\n**{threads} thread{'s' if threads != '1' else ''} per node, pipeline {pipeline}; nodes on "
                  f"cores of their own, load generator on cores {first['client_cpus']}**\n")
            print("| test | configuration | ops/s, median (min–max) | p50 ms | p99 ms | p99.9 ms | against A, "
                  "per trio | against B0, per trio | leader CPU (cores) | followers CPU (cores) | "
                  "load generator CPU | trios used | marked |")
            print("|---|---|---|---|---|---|---|---|---|---|---|---:|---:|")
            for test in TESTS:
                def ops(config):
                    g = cell.get((threads, pipeline, test, config), {})
                    return {t: float(r["ops_sec"]) for t, r in g.items() if t not in slow}
                def limited(config):
                    g = cell.get((threads, pipeline, test, config), {})
                    return any(float(r["client_cpu_pct"]) >= vt.CLIENT_BOUND_PCT
                               for t, r in g.items() if t not in slow)

                def against(config, base):
                    # No ratio with a side that the load generator limited.
                    if limited(config) or limited(base):
                        return "client-bound"
                    return ratios(ops(config), ops(base))
                for config in CONFIGS:
                    g = cell.get((threads, pipeline, test, config), {})
                    used = [r for t, r in sorted(g.items()) if t not in slow]
                    if not used:
                        continue

                    def spread(name, fmt):
                        values = [float(r[name]) for r in used]
                        if name.endswith("_ms"):
                            values = [v for v in values if v < vt.CEILING_MS]
                        return vt.spread(values, fmt)
                    client = [float(r["client_cpu_pct"]) for r in used]
                    bound = " **client-bound**" if max(client) >= vt.CLIENT_BOUND_PCT else ""
                    cores = lambda v: f"{v:.2f}"
                    if config == "C":
                        leader = vt.spread([float(r["leader_cores"]) for r in used if r["leader_cores"]], cores)
                        followers = vt.spread(
                            [float(x) for r in used for x in r["follower_cores"].split()], cores)
                    else:
                        leader, followers = spread("server_cpu_cores", cores), ""
                    print(f"| {test} | {vt.NAMES[config]} | {spread('ops_sec', vt.k)}{bound} | "
                          f"{spread('p50_ms', vt.ms)} | {spread('p99_ms', vt.ms)} | {spread('p999_ms', vt.ms)} | "
                          f"{'' if config == 'A' else against(config, 'A')} | "
                          f"{against(config, 'B0') if config == 'C' else ''} | {leader} | {followers} | "
                          f"{median(client):.0f}% ({min(client):.0f}–{max(client):.0f}) | {len(used)} | "
                          f"{len(g) - len(used)} |")

    sync = load("sync.csv")
    if sync:
        refs2 = [float(r["ops_sec"]) for r in load("reference-sync.csv") if r["ops_sec"] != "failed"]
        print("\n**The log and the sync: a plain server (A, no log, answers from memory), one replicated node with "
              "`--wal-sync never` (the log is written, no write waits for a sync) and with `always`; 1 thread, "
              "load generator on cores 4-7**\n")
        print(f"{len(refs2)} references around these trios: median {vt.k(median(refs2))} ops/s, least "
              f"{vt.k(min(refs2))}, greatest {vt.k(max(refs2))}; against the median of the references above: "
              f"{min(refs2) / mid:.2f} to {max(refs2) / mid:.2f}.\n")
        print("| pipeline | test | configuration | ops/s, median (min–max) | p50 ms | p99 ms | p99.9 ms | against A, "
              "per trio | `always` against `never`, per trio | server CPU (cores) | load generator CPU | trios |")
        print("|---:|---|---|---|---|---|---|---|---|---|---|---:|")
        names = {"A": "A: plain server", "B0n": "B0: one replicated node, `never`",
                 "B0a": "B0: one replicated node, `always`"}
        for pipeline in ("1", "16"):
            for test in ("set", "mixed"):
                def ops(config):
                    return {r["repeat"]: float(r["ops_sec"]) for r in sync
                            if (r["pipeline"], r["test"], r["config"]) == (pipeline, test, config)}
                for config in ("A", "B0n", "B0a"):
                    g = [r for r in sync if (r["pipeline"], r["test"], r["config"]) == (pipeline, test, config)]
                    if not g:
                        continue
                    col = lambda name, fmt: vt.spread([float(r[name]) for r in g], fmt)
                    client = [float(r["client_cpu_pct"]) for r in g]
                    bound = " **client-bound**" if max(client) >= vt.CLIENT_BOUND_PCT else ""
                    print(f"| {pipeline} | {test} | {names[config]} | {col('ops_sec', vt.k)}{bound} | "
                          f"{col('p50_ms', vt.ms)} | {col('p99_ms', vt.ms)} | {col('p999_ms', vt.ms)} | "
                          f"{'' if config == 'A' else ratios(ops(config), ops('A'))} | "
                          f"{ratios(ops('B0a'), ops('B0n')) if config == 'B0a' else ''} | "
                          f"{col('server_cpu_cores', lambda v: f'{v:.2f}')} | "
                          f"{median(client):.0f}% ({min(client):.0f}–{max(client):.0f}) | {len(g)} |")

    failover = load("failover.csv")
    if failover:
        first = [float(r["stop_to_first_write_ms"]) for r in failover if r["stop_to_first_write_ms"]]
        gap = [float(r["failover_ms"]) for r in failover if r["failover_ms"]]
        whole = lambda v: f"{v:.0f}"
        print("\n**Failover: the leader killed (`docker kill`, SIGKILL) under a `set` load**\n")
        print("| runs | found a new leader | from the kill to the first write another node answers ms, "
              "median (min–max) | worst | between the last answered write before and that one ms, "
              "median (min–max) | worst |")
        print("|---:|---:|---|---:|---|---:|")
        print(f"| {len(failover)} | {len(gap)} | {vt.spread(first, whole)} | {whole(max(first))} | "
              f"{vt.spread(gap, whole)} | {whole(max(gap))} |")
        print("\nEvery run, ms from the kill to the first answered write: "
              + " ".join(whole(x) for x in sorted(first)))

    out = []
    vt.start_table(os.path.join(HERE, "start"), out.append)
    print("\n".join(out))


if __name__ == "__main__":
    main()
