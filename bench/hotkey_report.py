#!/usr/bin/env python3
"""Tables of the `hotkey` test of run.sh.

    python3 bench/hotkey_report.py [--csv FILE] <results dir> [<results dir> ...]

Every step is one `hotkey.json` of the client in crates/loadgen: a fixed total
rate, of which a share goes to one key. The percentiles are those of all
requests that were due in the measured time, from the moment each was due; a
figure here is the median over the runs, with the lowest and the highest run in
brackets. Standard library only.
"""

import argparse
import csv
import json
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median

from report import read_meta

# In the order of the tables. `other` holds every key but the hot one: the
# only figure there is for a server that does not say where its keys are.
GROUPS = {
    "hot": "the hot key",
    "same_shard": "other keys of its shard",
    "other_thread": "other shards, connections of other threads",
    "hot_thread": "other shards, connections of the hot key's thread",
    "other": "all other keys",
}
FIELDS = [
    "run_id", "run", "target", "cores", "rate_target", "share_pct", "mode", "group", "connections", "requests",
    "p50_ms", "p99_ms", "p999_ms", "max_ms", "rate_reached", "errors", "missing", "unanswered",
    "sent_late_p50_ms", "sent_late_p99_ms", "sent_late_p999_ms", "client_cores", "server_cores",
    "busiest_server_thread", "connections_opened", "hot_shard", "seconds",
]  # fmt: skip


def collect(dirs):
    """One row per step and group."""
    rows = []
    for d in dirs:
        for path in sorted(Path(d).glob("run*/*/hotkey-*@*/hotkey.json")):
            step = json.loads(path.read_text())
            meta = read_meta(path.parent.parent / "load" / "meta")
            common = {
                "run_id": meta["run_id"], "run": meta["run"], "target": meta["target"],
                "cores": int(meta["server_ncpu"]), "mode": path.parent.name.split("-")[1],
                **{k: step.get(k) for k in FIELDS if k in step},
                **{f"sent_late_{k}": step["sent_late"][k] for k in ("p50_ms", "p99_ms", "p999_ms")},
            }  # fmt: skip
            for group in GROUPS:
                if group in step["groups"]:
                    rows.append({**common, **step["groups"][group], "group": group})
    return rows


def spread(values, digits=2):
    values = [v for v in values if v is not None]
    if not values:
        return "–"
    text = f"{median(values):,.{digits}f}"
    return text if len(values) == 1 else f"{text} [{min(values):,.{digits}f}..{max(values):,.{digits}f}]"


def tables(rows):
    out = []
    steps = defaultdict(list)
    for row in rows:
        steps[row["cores"], row["rate_target"]].append(row)
    for (cores, rate), here in sorted(steps.items()):
        for mode, what in (("read", "only read"), ("write", "only written")):
            chosen = [r for r in here if r["mode"] in (mode, "none")]
            if not any(r["mode"] == mode for r in chosen):
                continue
            out.append(f"**{cores} server cores, {rate:,.0f} requests/s in all, hot key {what}**, latency in ms:\n")
            out.append("| to the hot key | server | requests for | p50 | p99 | p99.9 |")
            out.append("|---:|---|---|---:|---:|---:|")
            for share in sorted({r["share_pct"] for r in chosen}):
                for target in sorted({r["target"] for r in chosen}):
                    for group, name in GROUPS.items():
                        rs = [r for r in chosen if (r["share_pct"], r["target"], r["group"]) == (share, target, group)]
                        if rs:
                            out.append(f"| {share:g}% | `{target}` | {name} | " + " | ".join(
                                spread([r[k] for r in rs]) for k in ("p50_ms", "p99_ms", "p999_ms")) + " |")  # fmt: skip
            out.append("")
        out.append("Conditions of these steps. \"Sent late\" is the part of the latency that is the client's own: "
                   "from the moment a request was due to the moment it was sent, over all requests.\n")  # fmt: skip
        out.append("| hot key | share | server | rate reached | sent late p50 / p99 / p99.9, ms | client CPU, cores | "
                   "server CPU, cores | busiest server thread | errors | no reply |")  # fmt: skip
        out.append("|---|---:|---|---:|---:|---:|---:|---:|---:|---:|")
        one = {(r["run_id"], r["run"], r["target"], r["mode"], r["share_pct"]): r for r in here}
        groups = defaultdict(list)
        for r in one.values():
            groups[r["mode"], r["share_pct"], r["target"]].append(r)
        for (mode, share, target), rs in sorted(groups.items()):
            late = " / ".join(f"{median(r[f'sent_late_{k}'] for r in rs):.2f}" for k in ("p50_ms", "p99_ms", "p999_ms"))
            reached = median(r["rate_reached"] for r in rs)
            short = " **not held**" if reached < 0.98 * rate else ""
            out.append(f"| {mode} | {share:g}% | `{target}` | {reached:,.0f}{short} | {late} | "
                       f"{spread([r['client_cores'] for r in rs])} | {spread([r['server_cores'] for r in rs])} | "
                       f"{spread([r['busiest_server_thread'] for r in rs])} | {sum(r['errors'] for r in rs)} | "
                       f"{sum(r['unanswered'] for r in rs)} |")  # fmt: skip
        out.append("")
    return "\n".join(out)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("dirs", nargs="+", type=Path)
    ap.add_argument("--csv", type=Path, help="also write one row per step and group to this file")
    args = ap.parse_args()
    rows = collect(args.dirs)
    if not rows:
        sys.exit("no steps of the test hotkey found")
    if args.csv:
        with args.csv.open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerows(rows)
    print(tables(rows))


if __name__ == "__main__":
    main()
