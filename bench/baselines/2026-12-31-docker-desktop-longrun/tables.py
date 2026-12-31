#!/usr/bin/env python3
"""Tables of the two-hour runs in this directory.

    python3 bench/baselines/2026-12-31-docker-desktop-longrun/tables.py [<invocation dir> ...]

For every invocation directory (default: every directory next to this file
that has `raw/`), from memtier's per-second figures and the once-a-second
sampler of the `longrun` step:

* one row per 5 minutes: the median of the per-second throughput and of the
  per-second p50, p99 and p99.9, the highest per-second p99, and the median
  RSS, `used_memory`, key count and (ShardcoreDB) dead log bytes;
* the first 30 minutes against the last 30 minutes;
* every dip: a second with less than DIP of the median throughput of its own
  5 minutes, seconds at most GAP_S apart taken as one dip, with the nearest
  once-a-minute sample of the host and the VM (`host-samples.tsv`).

Prints Markdown; `tables.md` is this output. Standard library only.
"""

import statistics
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent))
from timeline_report import read_meta, read_samples, read_seconds  # noqa: E402

BUCKET_S = 300
EDGE_S = 1800
DIP = 0.9
GAP_S = 10


def med(values):
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


def clock(ts):
    return time.strftime("%H:%M:%S", time.localtime(ts))


def num(v, digits=0):
    if v is None:
        return "-"
    return f"{v:,.{digits}f}"


def table(headers, rows):
    out = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    out += ["| " + " | ".join(r) + " |" for r in rows]
    return "\n".join(out) + "\n"


def read_host(path):
    rows = []
    if not path.exists():
        return rows
    for line in path.read_text().splitlines():
        f = line.split("\t")
        if len(f) < 6:
            continue
        vm = f[5].replace("vm:", "").split()
        rows.append({
            "ts": time.mktime(time.strptime(f[0], "%Y-%m-%d %H:%M:%S")),
            "mac_load": float(f[1].split("=")[1]),
            "running": f[2].split("=", 1)[1],
            "paused": f[3].split("=", 1)[1],
            "top": f[4].split("=", 1)[1],
            "vm_load": float(vm[0]) if vm else None,
            "vm_avail_mb": float(vm[3]) if len(vm) > 3 else None,
            "vm_swapfree_mb": float(vm[4]) if len(vm) > 4 else None,
            "pswpin": int(vm[5]) if len(vm) > 5 else None,
            "pswpout": int(vm[6]) if len(vm) > 6 else None,
        })  # fmt: skip
    return rows


def window(seconds, samples, lo, hi):
    secs = [s for s in seconds if lo <= s["sec"] < hi]
    t0 = seconds[0]["t0"]
    smp = [x for x in samples if t0 + lo <= x["ts"] < t0 + hi]
    return {
        "ops": med(s["ops"] for s in secs),
        "p50": med(s["p50_ms"] for s in secs),
        "p99": med(s["p99_ms"] for s in secs),
        "p999": med(s["p999_ms"] for s in secs),
        "p99_max": max((s["p99_ms"] for s in secs if s["p99_ms"] is not None), default=None),
        "rss": med(x.get("rss_kb") for x in smp),
        "used": med(x.get("used") for x in smp),
        "keys": med(x.get("keys") for x in smp),
        "dead": med(x.get("dead") for x in smp),
        "n": len(secs),
    }


def mbytes(v, kb=False):
    if v is None:
        return None
    return v / 1024 if kb else v / 2**20


def dips(seconds):
    """Seconds below DIP of the median of their own bucket, grouped."""
    ref = {}
    for s in seconds:
        ref.setdefault(s["sec"] // BUCKET_S, []).append(s["ops"])
    ref = {b: statistics.median(v) for b, v in ref.items()}
    for s in seconds:
        s["ref"] = ref[s["sec"] // BUCKET_S]
    low = [s for s in seconds if s["ops"] < DIP * s["ref"]]
    groups = []
    for s in low:
        if groups and s["sec"] - groups[-1][-1]["sec"] <= GAP_S:
            groups[-1].append(s)
        else:
            groups.append([s])
    return groups


def report(d):
    step = next(iter(sorted((d / "raw").glob("run*/*/longrun"))))
    meta = read_meta(step / "meta")
    _, seconds = read_seconds(step)
    # memtier's last second is partial.
    if len(seconds) > 1 and seconds[-1]["ops"] < 0.5 * seconds[-2]["ops"]:
        seconds = seconds[:-1]
    samples = read_samples(step / "samples.txt")
    host = read_host(d / "host-samples.tsv")
    t0, end = seconds[0]["t0"], seconds[-1]["sec"] + 1
    target = meta["target"]
    print(f"## {target} (`{d.name}/`)\n")
    print(f"Load from {clock(t0)} to {clock(t0 + end)} local time, {end:,} seconds, "
          f"{sum(s['ops'] for s in seconds):,} requests.\n")  # fmt: skip

    print("### 5-minute medians\n")
    rows = []
    for lo in range(0, end, BUCKET_S):
        w = window(seconds, samples, lo, lo + BUCKET_S)
        if w["n"] < BUCKET_S // 2:
            continue
        rows.append([
            f"{lo // 60}-{(lo + BUCKET_S) // 60}", clock(t0 + lo), num(w["ops"]), num(w["p50"], 3), num(w["p99"], 3),
            num(w["p999"], 3), num(w["p99_max"], 2), num(mbytes(w["rss"], kb=True), 1), num(mbytes(w["used"]), 1),
            num(w["keys"]), num(mbytes(w["dead"]), 1),
        ])  # fmt: skip
    print(table(["minutes", "from", "ops/s", "p50 ms", "p99 ms", "p99.9 ms", "highest p99 ms", "RSS MiB",
                 "used_memory MiB", "keys", "dead log MiB"], rows))  # fmt: skip

    print("### First 30 minutes against the last 30 minutes\n")
    a, b = window(seconds, samples, 0, EDGE_S), window(seconds, samples, end - EDGE_S, end)
    rows = []
    for name, key, digits, conv in (
        ("ops/s", "ops", 0, None), ("p50 ms", "p50", 3, None), ("p99 ms", "p99", 3, None),
        ("p99.9 ms", "p999", 3, None), ("RSS MiB", "rss", 1, "kb"), ("used_memory MiB", "used", 1, "b"),
        ("keys", "keys", 0, None), ("dead log MiB", "dead", 1, "b"),
    ):  # fmt: skip
        x, y = a[key], b[key]
        if conv:
            x, y = mbytes(x, kb=conv == "kb"), mbytes(y, kb=conv == "kb")
        change = f"{(y / x - 1) * 100:+.1f}%" if x and y is not None else "-"
        rows.append([name, num(x, digits), num(y, digits), change])
    print(table(["median of", "first 30 min", "last 30 min", "change"], rows))
    whole = window(seconds, samples, 0, end)
    ops = sorted(s["ops"] for s in seconds)
    print(f"Whole run: median {num(whole['ops'])} ops/s, lowest second {num(ops[0])}, "
          f"1st percentile {num(ops[len(ops) // 100])}, highest {num(ops[-1])}; median p50 {num(whole['p50'], 3)} ms, "
          f"p99 {num(whole['p99'], 3)} ms, p99.9 {num(whole['p999'], 3)} ms.\n")  # fmt: skip

    groups = dips(seconds)
    print(f"### Dips: seconds below {DIP:.0%} of the median of their 5 minutes\n")
    low = sum(len(g) for g in groups)
    depth = [min(s["ops"] / s["ref"] for s in g) for g in groups]
    print(f"{low} of {len(seconds):,} seconds, in {len(groups)} dips: {sum(d >= 0.75 for d in depth)} with the "
          f"lowest second at 75% to 90% of the median, {sum(0.5 <= d < 0.75 for d in depth)} at 50% to 75%, "
          f"{sum(d < 0.5 for d in depth)} below 50%. {sum(len(g) == 1 for g in groups)} dips are one second long.\n")  # fmt: skip
    rows = []
    for lo in range(0, end, EDGE_S):
        part = [s for s in seconds if lo <= s["sec"] < lo + EDGE_S]
        low_part = [s for s in part if s["ops"] < DIP * s["ref"]]
        hs = [x for x in host if t0 + lo <= x["ts"] < t0 + lo + EDGE_S]
        rows.append([
            f"{lo // 60}-{(lo + EDGE_S) // 60}", str(len(low_part)),
            str(sum(s["ops"] < 0.75 * s["ref"] for s in part)),
            num(min(s["ops"] for s in part)), num(max(s["p99_ms"] or 0 for s in part), 2),
            num(statistics.median(x["mac_load"] for x in hs), 2) if hs else "-",
            num(max(x["mac_load"] for x in hs), 2) if hs else "-",
        ])  # fmt: skip
    print(table(["minutes", "seconds below 90%", "seconds below 75%", "lowest second, ops/s", "highest p99 ms",
                 "macOS load, median", "macOS load, highest"], rows))  # fmt: skip
    rows = []
    for g in groups:
        ts = g[0]["t0"]
        h = min(host, key=lambda x: abs(x["ts"] - ts)) if host else None
        prev = None
        if h:
            before = [x for x in host if x["ts"] < h["ts"]]
            prev = before[-1] if before else None
        swap = "-"
        if h and prev and h["pswpin"] is not None and prev["pswpin"] is not None:
            swap = f"{h['pswpin'] - prev['pswpin']:,} / {h['pswpout'] - prev['pswpout']:,}"
        rows.append([
            clock(ts), str(g[-1]["sec"] - g[0]["sec"] + 1), str(len(g)), num(min(s["ops"] for s in g)),
            f"{min(s['ops'] / s['ref'] for s in g):.0%}",
            num(max(s["p99_ms"] or 0 for s in g), 2), num(max(s["p999_ms"] or 0 for s in g), 2),
            clock(h["ts"]) if h else "-", num(h["mac_load"], 2) if h else "-",
            num(h["vm_load"], 2) if h else "-", swap, (h["running"] or "none") if h else "-", h["top"] if h else "-",
        ])  # fmt: skip
    if rows:
        print(table(["at", "span s", "low seconds", "lowest ops/s", "of the median", "highest p99 ms", "highest p99.9 ms",
                     "host sample at", "macOS load", "VM load", "VM pages swapped in / out since the sample before",
                     "other containers running", "busiest host processes (% of a core)"], rows))  # fmt: skip
    if host:
        loads = [x["mac_load"] for x in host]
        vm = [x["vm_load"] for x in host if x["vm_load"] is not None]
        print(f"Host samples: {len(host)}; macOS load lowest {min(loads):.2f}, median {statistics.median(loads):.2f}, "
              f"highest {max(loads):.2f}" + (f"; VM load lowest {min(vm):.2f}, median {statistics.median(vm):.2f}, "
              f"highest {max(vm):.2f}" if vm else "") + ".\n")  # fmt: skip


def main():
    dirs = [Path(a) for a in sys.argv[1:]] or sorted(p.parent for p in HERE.glob("*/raw"))
    print("# Two-hour runs: tables\n")
    print(f"Output of `tables.py`. Buckets of {BUCKET_S} s; every figure of a bucket is the median of its "
          "per-second values.\n")  # fmt: skip
    for d in dirs:
        report(d)


if __name__ == "__main__":
    main()
