#!/usr/bin/env python3
"""Print the storage microbenchmarks of criterion as a Markdown table.

    python3 bench/criterion_table.py <criterion dir> [<criterion dir> ...]

A criterion dir is `target/criterion` of a `cargo bench -p shardcoredb-storage
--features bench` run, or a copy of it. For every benchmark of the group
`store` the table gives the median time of one iteration with criterion's 95%
confidence interval of the median, the median absolute deviation (MAD) of the
samples and the mean, all in nanoseconds, from `new/estimates.json`.

A second table groups the dirs by name without a trailing `-<number>` (so
`linux-1`, `linux-2`, `linux-3` are one group) and gives the median of the
per-run medians with the lowest and the highest in brackets.
"""

import json
import re
import statistics
import sys
from pathlib import Path

ORDER = ["get_hit", "get_miss", "set_same_size", "insert"]


def rows(root):
    group = Path(root) / "store"
    for name in sorted(group.iterdir(), key=lambda p: (ORDER.index(p.name) if p.name in ORDER else 99, p.name)):
        if not name.is_dir() or name.name == "report":
            continue
        for keys in sorted(p for p in name.iterdir() if p.is_dir() and p.name != "report"):
            est = keys / "new" / "estimates.json"
            if not est.exists():
                continue
            e = json.loads(est.read_text())
            med = e["median"]
            yield (
                name.name,
                int(keys.name),
                med["point_estimate"],
                med["confidence_interval"]["lower_bound"],
                med["confidence_interval"]["upper_bound"],
                e["median_abs_dev"]["point_estimate"],
                e["mean"]["point_estimate"],
            )


def main(argv):
    if len(argv) < 2:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    print("| run | benchmark | keys | median ns [95% CI] | MAD ns | mean ns |")
    print("|---|---|---:|---:|---:|---:|")
    groups = {}
    for root in argv[1:]:
        label = Path(root).parent.name if Path(root).name == "criterion" else Path(root).name
        group = re.sub(r"-[0-9]+$", "", label)
        for bench, keys, med, lo, hi, mad, mean in rows(root):
            print(f"| {label} | {bench} | {keys:,} | {med:.1f} [{lo:.1f}..{hi:.1f}] | {mad:.1f} | {mean:.1f} |")
            groups.setdefault((group, bench, keys), []).append(med)
    print()
    print("| group | benchmark | keys | runs | median of the medians, ns [lowest..highest] |")
    print("|---|---|---:|---:|---:|")
    for (group, bench, keys), meds in groups.items():
        print(f"| {group} | {bench} | {keys:,} | {len(meds)} | {statistics.median(meds):.1f} [{min(meds):.1f}..{max(meds):.1f}] |")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
