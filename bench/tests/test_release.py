"""Tests for bench/release.py and its tables. Nothing here needs docker.

Run with: python3 -m unittest discover -s bench/tests
"""

import argparse
import contextlib
import csv
import io
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import hotkey_report  # noqa: E402
import release  # noqa: E402
import release_report  # noqa: E402


def write_results(directory, rows):
    """results.csv with (target, test, cores, pipeline, ops/s, client CPU %)."""
    directory.mkdir(parents=True)
    names = ["target", "test", "server_ncpu", "pipeline", "ops_sec", "client_cpu_pct"]
    with (directory / "results.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(names)
        writer.writerows(rows)
    return directory


class Tables(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)

    def test_a_difference_needs_runs_apart_and_more_than_the_spread(self):
        self.assertEqual(release_report.compare([100, 101, 102], [90, 91, 92])[1], "slower")
        self.assertEqual(release_report.compare([100, 101, 102], [110, 111, 112])[1], "faster")
        self.assertEqual(release_report.compare([100, 101, 110], [99, 105, 111])[1], "overlap")
        # Apart, but by less than the runs of one side differ.
        self.assertEqual(release_report.compare([100, 110, 120], [95, 96, 97])[1], "overlap")
        self.assertEqual(release_report.compare([100], [50])[1], "one run")

    def test_before_after_names_what_became_slower(self):
        dirs = [
            write_results(self.tmp / f"run{i}", [
                ("shardcoredb-base", "load", 2, 1, 1, 10),
                ("shardcoredb-base", "mset16", 2, 1, 1000 + i, 20),
                ("shardcoredb", "mset16", 2, 1, 700 + i, 20),
                ("shardcoredb-split", "mset16", 2, 1, 1000 + i, 75),
            ])
            for i in range(3)
        ]  # fmt: skip
        text = release_report.before_after(dirs, "abc")
        self.assertIn("| 2 | 1 | mset16 | 3 | 1,001 [1,000..1,002] | 701 [700..702] | 1,001 [1,000..1,002] † | "
                      "**0.70 slower** | 1.00 overlap | **0.70 slower** |", text)  # fmt: skip
        self.assertIn("Slower, `atomic` against before: `mset16` at 2 cores, pipeline 1 (0.70).", text)
        self.assertIn("Slower, `split` against before: no cell.", text)

    def test_the_peak_is_that_of_the_slower_server(self):
        dirs = [write_results(self.tmp / f"run{i}", [
            ("shardcoredb", "get", 2, 1, 300 + i, 20), ("shardcoredb", "set", 2, 1, 290, 20),
            ("valkey-io2", "get", 2, 1, 150 + i, 20), ("valkey-io2", "set", 2, 1, 140 + i, 20),
            ("valkey-io2", "mixed", 2, 1, 1, 20),
        ]) for i in range(3)]  # fmt: skip
        self.assertEqual(release_report.lowest_peak(dirs), 141)
        self.assertIsNone(release_report.lowest_peak([]))
        self.assertIn("| 2 | get | 301 | 151 | 1.99 | ahead |", release_report.headline(dirs))

    def test_hotkey_tables(self):
        percentiles = {"p50_ms": 0.2, "p99_ms": 1.0, "p999_ms": 2.0, "max_ms": 3.0}
        group = {"connections": 75, "requests": 1000, **percentiles}
        for run, target in ((1, "shardcoredb"), (1, "valkey-io2")):
            base = self.tmp / f"run{run}" / target
            (base / "load").mkdir(parents=True)
            (base / "load" / "meta").write_text(f"run_id=x\nrun={run}\ntarget={target}\nserver_ncpu=2\n")
            step = base / "hotkey-read-50@1000"
            step.mkdir()
            groups = {"hot": group, "other": group}
            if target == "shardcoredb":
                groups["hot_thread"] = group
            (step / "hotkey.json").write_text(json.dumps({
                "rate_target": 1000, "share_pct": 50, "rate_reached": 900, "errors": 0, "missing": 0, "unanswered": 0,
                "client_cores": 1.0, "server_cores": 1.5, "busiest_server_thread": 0.9, "sent_late": percentiles,
                "groups": groups,
            }))  # fmt: skip
        rows = hotkey_report.collect([self.tmp])
        self.assertEqual(len(rows), 5)
        text = hotkey_report.tables(rows)
        self.assertIn("| 50% | `shardcoredb` | other shards, connections of the hot key's thread | 0.20 | 1.00 | 2.00 |", text)
        self.assertIn("| read | 50% | `valkey-io2` | 900 **not held** |", text)


class Publishing(unittest.TestCase):
    def test_names_of_others_and_of_the_user_are_removed(self):
        text = (
            "  container scbench-client cpu=0.00% mem=1\n"
            "  container secret-db cpu=3.00% mem=1\n"
            "    container secret-db (acme/db:1, running): not part of this harness, not touched\n"
            "  WARNING host: another container is running: secret-db (acme/db:1)\n"
            "cell; other containers: secret-db other-db\n"
            "home /Users/somebody/x of somebody on box.local\n"
        )
        clean = release_report.anonymous(text, {"/Users/somebody": "~", "somebody": "user", "box.local": "host", "": "x"})
        for word in ("secret-db", "acme", "somebody", "box"):
            self.assertNotIn(word, clean)
        self.assertIn("container scbench-client cpu=0.00%", clean)
        self.assertIn("container (other work, running): not part", clean)
        self.assertIn("other containers: 2\n", clean)
        self.assertEqual(release_report.unfit(clean), [])

    def test_what_is_left_is_found(self):
        self.assertEqual(release_report.unfit("a@b.org and /home/x/y"), ["/home/x/y", "a@b.org"])
        self.assertEqual(release_report.unfit("redis@sha256:f0f3"), [])


class Plan(unittest.TestCase):
    def test_times_and_names(self):
        whole = release.parts(False)
        for name, _, cells in whole:
            self.assertEqual(len({c.name for c in cells}), len(cells), name)
            self.assertLess(sum(c.seconds for c in cells), 75 * 60, name)
        self.assertLess(sum(c.seconds for _, _, cells in whole for c in cells), 4.5 * 3600)
        self.assertEqual([p[0] for p in whole], [p[0] for p in release.parts(True)])

    def test_every_build_is_measured_in_every_place_of_the_order(self):
        cells = dict((name, cells) for name, _, cells in release.parts(False))["before-after"]
        first = [c.env["TARGETS"].split()[0] for c in cells if c.name.startswith("2c-p1-")]
        self.assertEqual(set(first), {"shardcoredb-base", "shardcoredb", "shardcoredb-split"})


class Machine(unittest.TestCase):
    def test_other_containers_forbid_measuring_unless_they_are_paused(self):
        def output(*cmd, **_):
            return "scbench-valkey\tv\trunning\nmine\ti\tpaused\ntheirs\ti\trunning\n" if cmd[:2] == ("docker", "ps") else ""

        with mock.patch.object(release, "output", output), mock.patch.object(release.platform, "system", lambda: "Linux"):
            state, problems = release.machine()
        self.assertEqual(problems, ["a container of something else runs: theirs"])
        self.assertEqual((state["servers"], state["paused"]), (["scbench-valkey"], [("mine", "i")]))

    def test_sleep_is_read_from_the_log_of_the_mac(self):
        text = (
            "2027-01-01 10:00:00 +0700 Sleep               \tEntering Sleep state due to 'Clamshell Sleep'\n"
            "2027-01-01 10:05:00 +0700 Assertions          \tPID 1(x) Created \"Video Wake Lock\"\n"
            "2027-01-01 10:09:00 +0700 DarkWake            \tDarkWake from Deep Idle\n"
        )
        since = time.mktime(time.strptime("2027-01-01 10:01:00", "%Y-%m-%d %H:%M:%S"))
        with mock.patch.object(release, "output", lambda *_, **__: text), \
                mock.patch.object(release.platform, "system", lambda: "Darwin"):  # fmt: skip
            self.assertEqual([what for _, what in release.sleeps(since)], ["DarkWake"])
            self.assertEqual(len(release.sleeps(since - 3600)), 2)


class Run(unittest.TestCase):
    """The whole course of a run, with scripts that only write a file."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        for name, body in (("good.sh", 'echo x >> "$COUNT"'), ("bad.sh", 'echo x >> "$COUNT"; echo "error: no"; exit 1')):
            (self.tmp / name).write_text(f"#!/bin/sh\n{body}\n")
            (self.tmp / name).chmod(0o755)
        (self.tmp / "docker-compose.yml").write_text("    container_name: scbench-client\n")
        state = {"time": 0, "load": 1.0, "running": [], "paused": [], "servers": [], "host_servers": []}
        self.problems = []
        cells = [release.Cell(n, {"TARGETS": "valkey", "COUNT": str(self.tmp / n)}, 1, script=f"{n}.sh")
                 for n in ("bad", "good")]  # fmt: skip
        for what, instead in (
            ("BENCH", self.tmp), ("LOCK", self.tmp / "lock"), ("parts", lambda dry: [("one", "One", cells)]),
            ("machine", lambda disk=False: (dict(state), list(self.problems))), ("output", lambda *_, **__: ""),
            ("sleeps", lambda since: []), ("shutil.which", lambda _: None),
        ):  # fmt: skip
            patch = mock.patch(f"release.{what}", instead)
            patch.start()
            self.addCleanup(patch.stop)

    def run_it(self, **changed):
        args = {"dry_run": False, "id": "x", "parts": None, "max_hours": 1, "lock_wait": 0, "wait": 0, **changed}
        with contextlib.redirect_stdout(io.StringIO()) as out, mock.patch.object(release.time, "sleep"):
            missing = release.Release(argparse.Namespace(**args)).run()
        return missing, out.getvalue()

    def count(self, name):
        path = self.tmp / name
        return len(path.read_text().split()) if path.exists() else 0

    def test_a_failed_cell_is_tried_twice_named_and_run_again_later(self):
        missing, out = self.run_it()
        self.assertEqual((missing, self.count("bad"), self.count("good")), (1, 2, 1))
        self.assertIn("MISSING: one/bad", out)
        self.assertIn("error: no", (self.tmp / "results/x/summary.md").read_text())
        self.assertFalse((self.tmp / "lock").exists())
        # Once more: only the cell that is missing.
        (self.tmp / "bad.sh").write_text((self.tmp / "good.sh").read_text())
        missing, _ = self.run_it()
        self.assertEqual((missing, self.count("bad"), self.count("good")), (0, 3, 1))
        self.assertTrue((self.tmp / "results/x/publish/one/good/conditions.txt").exists())

    def test_a_failed_attempt_leaves_no_binary_to_compare_with(self):
        run = release.Release(argparse.Namespace(dry_run=False, id="x", parts=None, max_hours=1, lock_wait=0, wait=0))
        run.root.mkdir(parents=True)
        self.assertEqual(run.check_binaries({"image": "old"}, record=False), [])
        self.assertEqual(run.check_binaries({"image": "new"}), [])
        self.assertEqual(run.check_binaries({"image": "other"}), ["image has another binary than before"])

    def test_a_slow_warm_up_is_named_and_the_cell_counts(self):
        line = "Totals     224311.00    203907.58         0.00"
        (self.tmp / "good.sh").write_text(
            f'#!/bin/sh\nd="{self.tmp}/results/$RUN_ID/run1/shardcoredb/warmup"\nmkdir -p "$d"\necho "{line}" > "$d/memtier.log"\n'
        )
        cell = release.Cell("good", {"TARGETS": "shardcoredb", "SERVER_CPUS": "0-1"}, 1, script="good.sh")
        with mock.patch.object(release, "parts", lambda dry: [("one", "One", [cell])]):
            missing, out = self.run_it()
        self.assertEqual(missing, 0)
        self.assertIn("one/good: WARNING: the warm-up of ShardcoreDB reached 224,311/s", out)
        conditions = (self.tmp / "results/x/publish/one/good/conditions.txt").read_text()
        self.assertIn("warm-up of shardcoredb: 224,311 requests/s", conditions)

    def test_nothing_runs_while_something_else_does(self):
        self.problems = ["a container of something else runs: theirs"]
        missing, _ = self.run_it()
        self.assertEqual((missing, self.count("good")), (2, 0))
        self.assertNotIn("theirs", (self.tmp / "results/x/publish/summary.md").read_text())
        missing, _ = self.run_it(dry_run=True)
        self.assertEqual((missing, self.count("good")), (1, 1))

    def test_the_lock_of_another_is_respected_and_our_own_old_one_taken_over(self):
        lock = self.tmp / "lock"
        lock.mkdir()
        (lock / "owner").write_text("somebody else\n")
        self.assertEqual(self.run_it()[0], 2)
        self.assertEqual((lock / "owner").read_text(), "somebody else\n")
        pid = os.fork()
        if pid == 0:
            os._exit(0)
        os.waitpid(pid, 0)
        (lock / "owner").write_text(f"{release.LOCK_TAG} pid {pid}: part one, since then\n")
        self.assertEqual(self.run_it()[0], 1)
        self.assertFalse(lock.exists())

    def test_a_dry_run_leaves_the_lock_alone_and_gives_way_to_it(self):
        lock = self.tmp / "lock"
        seen = f'[ ! -e {lock} ] && echo run >> "$COUNT"'
        (self.tmp / "good.sh").write_text(f"#!/bin/sh\n{seen}\n")
        self.assertEqual((self.run_it(dry_run=True)[0], self.count("good")), (1, 1))
        # Somebody takes it while a cell runs: that one is ended, and no other begins.
        (self.tmp / "bad.sh").write_text(f"#!/bin/sh\nmkdir {lock}\necho theirs > {lock}/owner\nexec sleep 60\n")
        start = time.monotonic()
        missing, _ = self.run_it(dry_run=True, id="y")
        self.assertLess(time.monotonic() - start, 30)
        self.assertEqual((missing, self.count("good")), (2, 1))
        self.assertEqual((lock / "owner").read_text(), "theirs\n")
        # And none starts while it is there.
        with mock.patch.object(sys, "argv", ["release.py", "--dry-run"]), self.assertRaises(SystemExit) as end:
            release.main()
        self.assertIn("theirs", str(end.exception))


if __name__ == "__main__":
    unittest.main()
