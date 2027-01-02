"""The tables of bench/release.py, and the copy of its results that can be committed.

Used by release.py; it has no command line of its own. Standard library only.
"""

import csv
import json
import re
import shutil
import subprocess
import sys
import time
from collections import defaultdict
from pathlib import Path
from statistics import median

BENCH = Path(__file__).resolve().parent
CLIENT_BOUND_PCT = 70.0
PUBLISHED = ("results.csv", "summary.md", "env.txt", "preflight.txt", "snapshot.csv", "snapshot-summary.csv")


def read_rows(dirs):
    """The rows of results.csv of every directory, without the loads."""
    rows = []
    for d in dirs:
        if (d / "results.csv").exists():
            with (d / "results.csv").open(newline="") as f:
                rows += [r for r in csv.DictReader(f) if r.get("test") and not r["test"].startswith("load")]
    return rows


def lowest_peak(dirs):
    """The lowest median of `get` and `set` among the servers, in ops/s."""
    groups = defaultdict(list)
    for row in read_rows(dirs):
        if row["test"] in ("get", "set"):
            groups[row["target"], row["test"]].append(float(row["ops_sec"]))
    return min((median(v) for v in groups.values()), default=None)


def compare(before, after):
    """(ratio of the medians, word). A difference counts only if every run of
    one side is above every run of the other and the ratio differs from 1 by
    more than the larger spread, (highest - lowest) / median, of the two. One
    run has no spread, so nothing is said about it."""
    ratio = median(after) / median(before)
    if min(len(before), len(after)) < 2:
        return ratio, "one run"
    spread = max((max(v) - min(v)) / median(v) for v in (before, after))
    apart = max(after) < min(before) or min(after) > max(before)
    if not apart or abs(ratio - 1) <= spread:
        return ratio, "overlap"
    return ratio, "slower" if ratio < 1 else "faster"


def before_after(dirs, base):
    """The throughput of three builds side by side, and what became slower."""
    groups = defaultdict(lambda: defaultdict(list))
    for r in read_rows(dirs):
        groups[int(r["server_ncpu"]), int(r["pipeline"]), r["test"]][r["target"]].append(r)
    order = ["get", "set", "mixed", "mget16", "mset16"]
    out = [f"ops/s, median over the runs [lowest..highest]. \"Before\" is `{base}`. † marks a side with a run in which "
           "memtier used 70% or more of its CPUs: a lower bound. A cell is called slower or faster only if the runs do "
           "not overlap and the ratio differs from 1 by more than the spread of the runs.\n",
           "| cores | pipeline | test | runs | before | `atomic` | `split` | `atomic` / before | `split` / before | `atomic` / `split` |",
           "|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|"]  # fmt: skip
    slower = defaultdict(list)
    columns = ("shardcoredb-base", "shardcoredb", "shardcoredb-split")
    for (cores, pipeline, test), targets in sorted(groups.items(), key=lambda g: (g[0][1], g[0][0], order.index(g[0][2]))):
        values = {t: [float(r["ops_sec"]) for r in rows] for t, rows in targets.items()}
        cells = [str(cores), str(pipeline), test, str(min(len(v) for v in values.values()))]
        for t in columns:
            v = values.get(t)
            bound = any(float(r["client_cpu_pct"]) >= CLIENT_BOUND_PCT for r in targets.get(t, []))
            cells.append(f"{median(v):,.0f} [{min(v):,.0f}..{max(v):,.0f}]{' †' if bound else ''}" if v else "–")
        for old, new, name in (("shardcoredb-base", "shardcoredb", "`atomic` against before"),
                               ("shardcoredb-base", "shardcoredb-split", "`split` against before"),
                               ("shardcoredb-split", "shardcoredb", "`atomic` against `split`")):  # fmt: skip
            if old not in values or new not in values:
                cells.append("–")
                continue
            ratio, word = compare(values[old], values[new])
            cells.append(f"**{ratio:.2f} slower**" if word == "slower" else f"{ratio:.2f} {word}")
            if word == "slower":
                slower[name].append(f"`{test}` at {cores} cores, pipeline {pipeline} ({ratio:.2f})")
        out.append("| " + " | ".join(cells) + " |")
    out.append("")
    for name in ("`atomic` against before", "`split` against before", "`atomic` against `split`"):
        out.append(f"- Slower, {name}: {', '.join(slower[name]) or 'no cell'}.")
    return "\n".join(out) + "\n"


def headline(dirs):
    """The table of README.md: ShardcoreDB and Valkey, and their ratio."""
    groups = defaultdict(lambda: defaultdict(list))
    for r in read_rows(dirs):
        groups[int(r["server_ncpu"]), r["test"]]["valkey" if r["target"].startswith("valkey") else r["target"]].append(r)
    out = ["| cores | test | `shardcoredb` | `valkey` | `shardcoredb` / `valkey` | |", "|---:|---|---:|---:|---:|---|"]
    for (cores, test), targets in sorted(groups.items(), key=lambda g: (g[0][0], ["get", "set", "mixed"].index(g[0][1]))):
        values, cells = {}, []
        for t in ("shardcoredb", "valkey"):
            values[t] = [float(r["ops_sec"]) for r in targets.get(t, [])]
            bound = any(float(r["client_cpu_pct"]) >= CLIENT_BOUND_PCT for r in targets.get(t, []))
            cells.append(f"{median(values[t]):,.0f}{' †' if bound else ''}" if values[t] else "–")
        if all(values.values()):
            ratio, word = compare(values["valkey"], values["shardcoredb"])
            cells += [f"{ratio:.2f}", {"faster": "ahead", "slower": "**behind**"}.get(word, word)]
        else:
            cells += ["–", ""]
        out.append(f"| {cores} | {test} | " + " | ".join(cells) + " |")
    return "\n".join(out) + "\n"


def tool(script, *args):
    """What another report of the harness prints."""
    done = subprocess.run([sys.executable, str(BENCH / script), *map(str, args)], text=True,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE)  # fmt: skip
    return done.stdout if done.returncode == 0 else f"`{script}` failed:\n\n```\n{done.stderr.strip()[-2000:]}\n```\n"


def summary(commit, base, dry, status, missing, groups, binaries, notes):
    """summary.md, from the cells that are done (`groups`: part -> directories)."""
    out = ["# Measurement of a release\n"]
    if dry:
        out.append("**A dry run: a few seconds per cell on a machine in any state. Its figures mean nothing.**\n")
    out.append(f"ShardcoreDB at `{commit}`, \"before\" is `{base}`.\n")
    out.append("| part | what | cells done | when | minutes | load average of the host: lowest / mean / highest |")
    out.append("|---|---|---|---|---:|---|")
    out += status
    out.append("\n**Missing:** " + (", ".join(missing) if missing else "nothing") + ".\n")
    out.append("Binaries (sha256):\n")
    out += [f"- `{image}`: `{sha}`" for image, sha in sorted(binaries.items())]
    if notes:
        out.append("\nNotes of the run:\n")
        out += [f"- {n}" for n in notes]
    out.append("")
    if groups.get("before-after"):
        out += ["## Before and after, atomic and split\n", before_after(groups["before-after"], base)]
    runs = [d for d in groups.get("headline", []) if not d.name.startswith("memory")]
    memory = [d for d in groups.get("headline", []) if d.name.startswith("memory")]
    if runs:
        out += ["## Against Valkey, pipeline 1\n", headline(runs), "### In full\n", tool("compare.py", "--memory", *runs)]
    if memory:
        out += ["## Memory per key\n", tool("report.py", *memory)]
    for part in ("hotkey-50", "hotkey-80"):
        if groups.get(part):
            out += [f"## Latency with a hot key, {part[-2:]}% of the peak of the slower server\n",
                    tool("hotkey_report.py", "--csv", groups[part][0].parent / "hotkey.csv", *groups[part])]  # fmt: skip
    for load in ("mixed", "set"):
        dirs = [d for d in groups.get("snapshot", []) if d.name.startswith(load)]
        if dirs:
            for d in dirs:  # each its own files, for publish()
                tool("snapshot_report.py", d)
            out += [f"## A snapshot under load: `{load}`\n", tool("snapshot_report.py", "--no-write", *dirs)]
    return "\n".join(out)


# ---- what can be committed ------------------------------------------------------


def conditions(record):
    """conditions.txt of a cell, without the names of containers of others."""
    states = record["states"]
    loads = [s["load"] for s in states]

    def clock(t):
        return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(t))

    lines = [
        f"commit: {record['commit']}",
        f"start: {clock(record['start'])}",
        f"end: {clock(record['end'])}",
        f"load average of the host (1 min): at the start {loads[0]}, lowest {min(loads)}, highest {max(loads)}, {len(loads)} samples",
        f"power: {', '.join(sorted({s.get('power', 'unknown') for s in states}))}",
        f"lid: {', '.join(sorted({s.get('lid', 'unknown') for s in states}))}",
        f"sleep or wake during the cell: {', '.join(record.get('sleep', ['not looked at'])) or 'none'}",
        f"free on the disk of the docker host at the start: {states[0].get('disk_free_gb', 'unknown')} GB",
        f"most servers of the harness at one time: {max(len(s['servers']) for s in states)}",
        f"database servers on the host itself: {', '.join(sorted({n for s in states for n in s['host_servers']})) or 'none'}",
    ]
    for target, rates in record.get("warmup", {}).items():
        lines.append(f"warm-up of {target}: {', '.join(f'{r:,}' for r in rates)} requests/s")
    for kind in ("running", "paused"):
        most = max((s[kind] for s in states), key=len)
        lines.append(f"containers of other work, {kind}: {len(most)} at most")
    lines += [f"binary of {image} (sha256): {sha}" for image, sha in sorted(record["binaries"].items())]
    lines += [f"problem: {p}" for p in record["problems"] + record["disturbances"]]
    return "\n".join(lines) + "\n"


def anonymous(text, personal):
    """Without the names of other people's containers, and without `personal`
    (text -> what to put in its place)."""
    own = r"(?!scbench-)"
    text = re.sub(rf"(\bcontainer )(?:{own}\S+)( cpu=)", r"\1(other work)\2", text)
    text = re.sub(rf"(\bcontainer ){own}\S+ \([^,)]*, (\w+)\)", r"\1(other work, \2)", text)
    text = re.sub(r"(another container is running: ).*", r"\1(other work)", text)
    text = re.sub(r"(a container of something else runs: )[^;\s]+", r"\1(other work)", text)
    text = re.sub(r"(other containers: )(\S.*)", lambda m: m[1] + f"{len(m[2].split())}", text)
    for what, instead in sorted(personal.items(), key=lambda p: -len(p[0])):
        if len(what) > 2:
            text = re.sub(rf"(?<![A-Za-z0-9]){re.escape(what)}(?![A-Za-z0-9])", instead, text)
    return text


def unfit(text):
    """What must not be in a committed file and still is."""
    found = re.findall(r"[\w.+-]+@[\w-]+\.[\w.]+", text) + re.findall(r"/(?:Users|home)/\S+", text)
    return sorted(set(found))


def publish(root, groups, text, personal):
    """Writes summary.md, and publish/ with the files of every cell that is
    done. Returns what is wrong with them."""
    (root / "summary.md").write_text(text)
    out = root / "publish"
    shutil.rmtree(out, ignore_errors=True)
    files = {"summary.md": text}
    for part, dirs in groups.items():
        for d in dirs:
            for name in PUBLISHED:
                if (d / name).exists():
                    files[f"{part}/{d.name}/{name}"] = (d / name).read_text()
            files[f"{part}/{d.name}/conditions.txt"] = conditions(json.loads((d / "cell.json").read_text()))
        for path in sorted((root / part).glob("*.csv")):
            files[f"{part}/{path.name}"] = path.read_text()
    left = []
    for name, content in files.items():
        content = anonymous(content, personal)
        left += [f"{name}: {what}" for what in unfit(content)]
        (out / name).parent.mkdir(parents=True, exist_ok=True)
        (out / name).write_text(content)
    return left
