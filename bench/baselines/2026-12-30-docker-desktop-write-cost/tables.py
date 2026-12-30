#!/usr/bin/env python3
"""Tables of the replicated write path before and after, from the harness's results.

    tables.py [--collect <results before> <results after> <conditions.csv>]

With --collect it first copies what the tables are made of into this
directory, from the invocations `wcost-<before|after>-<config>-p<pipeline>-r<run>`
of the two result directories: results.csv (the rows of every invocation and
the sha256 of the server binary it ran) and conditions.csv (machine load and
other containers at the start and end of every invocation). Without it the
tables are made from results.csv. Prints markdown.
"""
import csv
import glob
import os
import re
import sys
from statistics import median

HERE = os.path.dirname(os.path.abspath(__file__))
SIDES = ["before", "after"]
CONFIGS = ["A", "B0", "C"]
NAMES = {"A": "A: replication off", "B0": "B0: one node", "C": "C: three nodes"}
FIELDS = ["test", "ops_sec", "p50_ms", "p99_ms", "p999_ms", "max_ms", "rss_mb",
          "server_cpu_cores", "client_cpu_pct", "duration_s", "total_ops"]


def collect(before, after, conditions):
    rows = []
    for side, results in zip(SIDES, (before, after)):
        for d in sorted(glob.glob(os.path.join(results, f"wcost-{side}-*-p*-r*"))):
            m = re.fullmatch(rf"wcost-{side}-(\w+)-p(\d+)-r(\d+)", os.path.basename(d))
            if not m or not os.path.exists(os.path.join(d, "results.csv")):
                continue
            config, pipeline, run = m.groups()
            env = open(os.path.join(d, "env.txt")).read()
            binary = re.search(r"shardcoredb binaries \(sha256\): shardcoredb=(\w+)", env).group(1)
            for r in csv.DictReader(open(os.path.join(d, "results.csv"))):
                if r["test"] in ("get", "set"):
                    rows.append({"side": side, "config": config, "pipeline": pipeline,
                                 "repeat": run, **{k: r[k] for k in FIELDS}, "binary_sha256": binary})
    with open(os.path.join(HERE, "results.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    with open(os.path.join(HERE, "conditions.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["side", "config", "pipeline", "repeat", "date_utc", "load_start",
                    "other_containers_start", "load_end", "other_containers_end"])
        for r in csv.reader(open(conditions)):
            m = re.fullmatch(r"wcost-(\w+)-(\w+)-p(\d+)-r(\d+)", r[0])
            if r[1] == "ok":  # an invocation that ended without results is not a measurement
                w.writerow([*m.groups(), *[c.strip().rstrip(";") for c in r[2:]]])


def cell(values, fmt):
    return f"{fmt(median(values))} [{fmt(min(values))}–{fmt(max(values))}]"


def tables():
    rows = list(csv.DictReader(open(os.path.join(HERE, "results.csv"))))
    k = lambda v: f"{v / 1000:,.0f}k"
    for pipeline in ("1", "16"):
        for test in ("get", "set"):
            print(f"\n**`{test}`, pipeline {pipeline}**\n")
            print("| | Runs | Before, ops/s | After, ops/s | After / before | "
                  "Before, CPU µs per op | After, CPU µs per op |")
            print("|---|---:|---:|---:|---:|---:|---:|")
            for config in CONFIGS:
                ops, cpu = {}, {}
                for side in SIDES:
                    sel = [r for r in rows if (r["side"], r["config"], r["pipeline"], r["test"])
                           == (side, config, pipeline, test)]
                    ops[side] = [float(r["ops_sec"]) for r in sel]
                    cpu[side] = [float(r["server_cpu_cores"]) * 1e6 / float(r["ops_sec"]) for r in sel]
                print(f"| {NAMES[config]} | {len(ops['before'])} + {len(ops['after'])} | "
                      f"{cell(ops['before'], k)} | {cell(ops['after'], k)} | "
                      f"{median(ops['after']) / median(ops['before']):.2f} | "
                      f"{cell(cpu['before'], lambda v: f'{v:.2f}')} | "
                      f"{cell(cpu['after'], lambda v: f'{v:.2f}')} |")


if __name__ == "__main__":
    if len(sys.argv) == 5 and sys.argv[1] == "--collect":
        collect(*sys.argv[2:])
    tables()
