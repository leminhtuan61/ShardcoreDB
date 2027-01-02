#!/usr/bin/env python3
"""The measurement of a release: one command, unattended, about four hours.

    python3 bench/release.py --dry-run     every part once, a few seconds per cell
    python3 bench/release.py --plan        the cells and the estimated time of each part
    python3 bench/release.py               the measurement
    python3 bench/release.py --report      only the tables again, from what is there

It measures the commit that is checked out, with run.sh and memory.sh, in parts
of about an hour. Results go to bench/results/release-<commit>/: one directory
per cell, `summary.md` with every table, and `publish/`, the files that can be
committed. The same command again resumes: cells that are done stay, the others
run. A cell that fails is tried a second time, then the next one runs, and the
summary and the exit status say what is missing. See "The measurement of a
release" in bench/README.md.

Each part takes the lock of the machine (a directory with a file `owner`) and
gives it back. A part starts, and every cell of it, only under the conditions
below; what was found is in `conditions.txt` of every cell:

* no container runs but those of this harness; the others are listed, never
  stopped (a paused one is allowed, and listed);
* one database server at a time;
* AC power, the lid open, no sleep during the cell; caffeinate runs;
* a 1-minute load average of the host below MAX_LOAD before each part;
* MIN_DISK_GB free on the disk of the docker host;
* the commit, and the binary of every server (sha256), are the same throughout.

With --dry-run nothing is refused for its conditions: they are only recorded.
A dry run does not take the lock either, as its figures mean nothing and others
can work beside it. While somebody else has the lock it does not run.
Standard library only; Python 3.9 or later.
"""

import argparse
import getpass
import json
import os
import platform
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path
from statistics import mean

sys.path.insert(0, str(Path(__file__).resolve().parent))

import preflight  # noqa: E402
import release_report  # noqa: E402

BENCH = Path(__file__).resolve().parent
REPO = BENCH.parent
LOCK = Path("/tmp/scdb-bench.lock")
LOCK_TAG = "bench/release.py"
BASE_COMMIT = "e782384"
MAX_LOAD = 8.0
MIN_DISK_GB = 5.0
# Server cores -> cpus of the server, cpus of the client, and Valkey with the
# io-threads that were fastest at that core count (docs/benchmarks.md).
CORES = {1: ("0", "1-7", "valkey-io1"), 2: ("0-1", "2-7", "valkey-io2"), 4: ("0-3", "4-7", "valkey-io3")}
# The images whose binaries are recorded: compose service -> program in it.
PROGRAMS = {
    "scbench-shardcoredb:local": "shardcoredb",
    "scbench-shardcoredb-base:local": "shardcoredb",
    "scbench-shardcoredb-split:local": "shardcoredb",
    "valkey/valkey:9.2.2": "valkey-server",
    "docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1": "dragonfly",
}
# run.sh warms every server up before its tests. Below this rate of ShardcoreDB, in
# requests/s on 2 cores, the machine is slower than it was for the published figures
# (345,000 to 370,000/s on the M1 Pro laptop, and 205,000 to 230,000/s in the cells of
# 2027-01-02 that were slow without any other sign of it).
WARMUP_CPUS, WARMUP_MIN = "0-1", 300_000
NOT_SERVERS = {"scbench-client", "scbench-tools", "scbench-hotkey", "scbench-perf", "scbench-sampler"}
COMPARED_SERVERS = {"shardcoredb", "valkey-server", "redis-server", "dragonfly"}
OTHER_SERVERS = {"mongod", "postgres", "mysqld", "memcached"}


class Stop(Exception):
    """The measurement was told to end (a signal)."""


class Taken(Exception):
    """Somebody took the lock during a dry run."""


def log(text):
    print(f"[{time.strftime('%H:%M:%S')}] {text}", flush=True)


def output(*cmd, timeout=120):
    """Standard output of a command, or an empty string if it fails."""
    try:
        done = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=timeout, text=True)
        return done.stdout if done.returncode == 0 else ""
    except (OSError, subprocess.TimeoutExpired):
        return ""


def warmups(directory):
    """Requests/s of the warm-up of every server in the directory of a cell."""
    rates = {}
    for path in sorted(directory.glob("run*/*/warmup/memtier.log")):
        totals = re.search(r"^Totals\s+([\d.]+)", path.read_text(errors="replace"), re.M)
        if totals:
            rates.setdefault(path.parent.parent.name, []).append(round(float(totals[1])))
    return rates


# ---- what is measured ---------------------------------------------------------


class Cell:
    """One invocation of run.sh or memory.sh: what fails or is resumed as a whole."""

    def __init__(self, name, env, seconds, script="run.sh", peaks=None):
        self.name, self.env, self.seconds, self.script = name, env, seconds, script
        # (server cores, percent): the rate is that share of a measured peak.
        self.peaks = peaks


def rotated(items, n):
    n %= len(items)
    return items[n:] + items[:n]


def parts(dry):
    """(name, title, cells) of every part. The times are estimates: what the
    steps of a cell take, and about 12 s per server and 15 s per invocation
    around them."""
    keys = 100_000 if dry else 1_000_000
    passes = 1 if dry else None
    hw = {"PROFILE": "hw", "RUNS": "1", "THREADS": "6", "CLIENTS": "25", "FIXED_RATE": "0", "KEYS": str(keys),
          "WARMUP": "1" if dry else "5", "VALUE_BYTES": "32", "SHARDCOREDB_BASE_REF": BASE_COMMIT}  # fmt: skip

    def throughput(name, cores, pipeline, tests, targets, duration, warmup=None):
        server, client, _ = CORES[cores]
        duration = 3 if dry else duration
        env = {**hw, "SERVER_CPUS": server, "CLIENT_CPUS": client, "PIPELINE": str(pipeline),
               "TESTS": " ".join(tests), "TARGETS": " ".join(targets), "DURATION": str(duration)}  # fmt: skip
        if warmup and not dry:
            env["WARMUP"] = str(warmup)
        per_target = 12 + keys / 150_000 + int(env["WARMUP"]) + len(tests) * (duration + 2)
        return Cell(name, env, 15 + len(targets) * per_target)

    builds = ["shardcoredb-base", "shardcoredb", "shardcoredb-split"]
    five = ["get", "set", "mixed", "mget16", "mset16"]
    before_after = [
        throughput(f"{cores}c-p{pipeline}-run{i}", cores, pipeline, tests, rotated(builds, i - 1), 20)
        for i in range(1, (passes or 4) + 1)
        for cores, pipeline, tests in ((2, 1, five), (4, 1, five), (2, 16, ["get", "set"]))
    ]

    headline = [
        throughput(f"{cores}c-p1-run{i}", cores, 1, ["get", "set", "mixed"],
                   rotated(["shardcoredb", CORES[cores][2]], i - 1), 30, warmup=10)  # fmt: skip
        for i in range(1, (passes or 3) + 1)
        for cores in (1, 2, 4)
    ]
    memory = {"PARTS": "static", "KEY_COUNTS": str(keys), "REPS": "1", "VALUE_CONTENT": "random",
              "CELLS": "8:ttl 32:ttl 128:ttl 1024:ttl mixed:ttl", "TARGETS": "shardcoredb valkey dragonfly",
              "HEADROOM_MB": "2048", "SERVER_CPUS": "0-1", "CLIENT_CPUS": "2-7"}  # fmt: skip
    headline += [
        Cell(f"memory-run{i}", memory, 15 + 15 * (7 + keys / 150_000), script="memory.sh")
        for i in range(1, (passes or 3) + 1)
    ]

    def hotkey(percent):
        seconds, warmup = (3, 1) if dry else (15, 2)
        out = []
        for i in range(1, (passes or 3) + 1):
            for cores in (2, 4):
                server, client, valkey = CORES[cores]
                env = {**hw, "SERVER_CPUS": server, "CLIENT_CPUS": client, "PIPELINE": "1", "TESTS": "hotkey",
                       "TARGETS": " ".join(rotated(["shardcoredb", valkey], i - 1)),
                       "HOTKEY_SECONDS": str(seconds), "HOTKEY_WARMUP": str(warmup)}  # fmt: skip
                steps = 1 + 2 * 4
                per_target = 12 + keys / 150_000 + int(env["WARMUP"]) + steps * (seconds + warmup + 2)
                out.append(Cell(f"{cores}c-run{i}", env, 15 + 2 * per_target, peaks=(cores, percent)))
        return out

    snapshot = []
    for i in range(1, (passes or 3) + 1):
        for load in ("mixed", "set"):
            size = 200_000 if dry else 10_000_000
            before, window, after = (4, 15, 4) if dry else (35, 90 if load == "mixed" else 120, 35)
            env = {**hw, "SERVER_CPUS": "0-1", "CLIENT_CPUS": "2-7", "PIPELINE": "1", "TESTS": "snapshot",
                   "TARGETS": "shardcoredb", "KEYS": str(size), "SNAPSHOT_LOAD": load,
                   "SNAPSHOT_BEFORE": str(before), "SNAPSHOT_WINDOW": str(window),
                   "SNAPSHOT_AFTER": str(after)}  # fmt: skip
            snapshot.append(Cell(f"{load}-run{i}", env, 15 + 12 + size / 250_000 + 5 + before + window + after + 10))

    # Every image is built and every server started once, so that a build that
    # fails is known in the first minutes and no later cell waits for one.
    build = [
        Cell("images", {**hw, "TESTS": "hotkey", "KEYS": "10000", "HOTKEY_RATES": "1000", "HOTKEY_SHARES": "0",
                        "HOTKEY_SECONDS": "1", "HOTKEY_WARMUP": "0", "SERVER_CPUS": "0-1", "CLIENT_CPUS": "2-7",
                        "TARGETS": "shardcoredb shardcoredb-base shardcoredb-split valkey-io2"}, 600),
        Cell("dragonfly", {**memory, "KEY_COUNTS": "10000", "CELLS": "32:ttl", "TARGETS": "dragonfly"}, 60,
             script="memory.sh"),
    ]  # fmt: skip
    return [
        ("build", "Builds", build),
        ("before-after", f"{BASE_COMMIT} against this commit, atomic and split", before_after),
        ("headline", "Against Valkey, and memory per key", headline),
        ("hotkey-50", "Latency with a hot key at 50% of the peak", hotkey(50)),
        ("snapshot", "A snapshot under load", snapshot),
        ("hotkey-80", "Latency with a hot key at 80% of the peak", hotkey(80)),
    ]


# ---- the state of the machine -------------------------------------------------


def containers():
    """(name, image, state) of every container that is not this harness's, and
    the names of the harness's servers that run."""
    own = set(preflight.harness_container_names((BENCH / "docker-compose.yml").read_text()))
    foreign, servers = [], []
    for line in output("docker", "ps", "--format", "{{.Names}}\t{{.Image}}\t{{.State}}").splitlines():
        name, image, state = line.split("\t")
        if name not in own:
            foreign.append((name, image, state))
        elif name not in NOT_SERVERS:
            servers.append(name)
    return foreign, servers


def machine(disk=False):
    """What is recorded, and the list of what forbids measuring."""
    foreign, servers = containers()
    state = {
        "time": time.time(),
        "load": round(os.getloadavg()[0], 2),
        "running": [(n, i) for n, i, s in foreign if s != "paused"],
        "paused": [(n, i) for n, i, s in foreign if s == "paused"],
        "servers": servers,
    }
    processes = {Path(line.strip()).name for line in output("ps", "-axo", "comm").splitlines()}
    state["host_servers"] = sorted(processes & (COMPARED_SERVERS | OTHER_SERVERS))
    problems = [f"a container of something else runs: {n}" for n, _ in state["running"]]
    if len(servers) > 1:
        problems.append(f"more than one server runs: {' '.join(servers)}")
    for name in sorted(processes & COMPARED_SERVERS) if platform.system() == "Darwin" else ():
        problems.append(f"{name} runs on the host")
    if platform.system() == "Darwin":
        power = output("pmset", "-g", "batt")
        state["power"] = "AC" if "AC Power" in power else "battery"
        if state["power"] != "AC":
            problems.append("no AC power")
        lid = output("ioreg", "-r", "-k", "AppleClamshellState", "-d", "4")
        state["lid"] = "closed" if re.search(r'"AppleClamshellState" = Yes', lid) else "open"
        if state["lid"] != "open":
            problems.append("the lid is closed")
    if disk:
        line = output("docker", "run", "--rm", "--entrypoint", "df", "debian:bookworm-slim", "-Pk", "/").splitlines()[-1:]
        free = int(line[0].split()[3]) / 2**20 if line else 0.0
        state["disk_free_gb"] = round(free, 1)
        if free < MIN_DISK_GB:
            problems.append(f"{free:.1f} GB free on the disk of the docker host, {MIN_DISK_GB:g} are needed")
    return state, problems


class Watch:
    """Looks at the machine all through a cell, from a thread of its own."""

    def __init__(self, every):
        self.every, self.states, self.problems = every, [], []
        self.end = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)

    def run(self):
        while not self.end.wait(self.every):
            state, problems = machine()
            self.states.append(state)
            self.problems += [p for p in problems if p not in self.problems]

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.end.set()
        self.thread.join()


def sleeps(since):
    """Times at which this Mac slept or woke since then, from `pmset -g log`."""
    if platform.system() != "Darwin":
        return []
    found = []
    for line in output("pmset", "-g", "log", timeout=300).splitlines():
        event = re.match(r"(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d [+-]\d{4}) (Sleep|Wake|DarkWake)\s", line)
        if event:
            at = time.mktime(time.strptime(event[1][:19], "%Y-%m-%d %H:%M:%S"))
            if at >= since:
                found.append((at, event[2]))
    return found


class Lock:
    """The lock of the machine: whoever makes the directory has it."""

    def __init__(self, text):
        self.text = f"{LOCK_TAG} pid {os.getpid()}: {text}, since {time.strftime('%Y-%m-%d %H:%M:%S')}\n"

    def take(self):
        try:
            LOCK.mkdir()
        except FileExistsError:
            return False
        (LOCK / "owner").write_text(self.text)
        return True

    @staticmethod
    def owner():
        try:
            return (LOCK / "owner").read_text().strip()
        except OSError:
            return "unknown"

    def left_behind(self):
        """Is it from an earlier start of this script that is gone?"""
        pid = re.match(re.escape(LOCK_TAG) + r" pid (\d+):", self.owner())
        if not pid:
            return False
        try:
            os.kill(int(pid[1]), 0)
            return False
        except ProcessLookupError:
            return True
        except PermissionError:
            return False

    def free(self):
        """Has nobody the lock? One that was left behind does not count."""
        return not LOCK.exists() or self.left_behind()

    def give_back(self):
        if self.owner() == self.text.strip():
            (LOCK / "owner").unlink()
            LOCK.rmdir()


# ---- the run ------------------------------------------------------------------


class Release:
    def __init__(self, args):
        self.dry = args.dry_run
        self.commit = output("git", "-C", str(REPO), "rev-parse", "HEAD").strip()
        name = args.id or f"release-{self.commit[:7]}{'-dry' if self.dry else ''}"
        self.root = BENCH / "results" / name
        self.name = name
        self.parts = parts(self.dry)
        self.chosen = args.parts or [name for name, _, _ in self.parts]
        self.deadline = time.time() + args.max_hours * 3600
        self.lock_wait, self.wait = args.lock_wait * 60, args.wait * 60
        self.notes = []  # what the summary has to say besides the cells
        self.child = None

    def dir(self, part, cell):
        return self.root / part / cell.name

    def done(self, part, cell):
        path = self.dir(part, cell) / "cell.json"
        return path.exists() and json.loads(path.read_text())["ok"]

    def note(self, text):
        log(text)
        self.notes.append(f"{time.strftime('%Y-%m-%d %H:%M')} {text}")

    def source_problems(self):
        """The checkout must stay the commit this measurement started with."""
        if output("git", "-C", str(REPO), "rev-parse", "HEAD").strip() != self.commit:
            return ["another commit is checked out now"]
        changed = output("git", "-C", str(REPO), "status", "--porcelain", "--", "crates", "Cargo.toml", "Cargo.lock", "bench")
        return [f"the checkout has local changes: {changed.split()[1]}"] if changed.strip() else []

    def wait_for(self, limit, what, problems):
        """Calls `problems` until it returns none. False after `limit` seconds."""
        start, said = time.time(), None
        while True:
            found = problems()
            if not found or self.dry:
                if found:
                    log(f"dry run, not refused: {'; '.join(found)}")
                return True
            if found != said:
                log(f"{what}: waiting, at most {limit / 60:.0f} minutes: {'; '.join(found)}")
                said = found
            if time.time() - start > limit or time.time() > self.deadline:
                self.note(f"{what}: NOT RUN after waiting {(time.time() - start) / 60:.0f} minutes: {'; '.join(found)}")
                return False
            time.sleep(20)

    def binaries(self, images):
        """sha256 of the server in each of the images that is there."""
        out = {}
        for image in images:
            program = PROGRAMS[image]
            found = output("docker", "run", "--rm", "--entrypoint", "sh", image, "-c",
                           f'sha256sum "$(command -v {program})"') if output("docker", "image", "inspect", image) else ""  # fmt: skip
            if found:
                out[image] = found.split()[0]
        return out

    def images_of(self, cell):
        services = {"valkey": "valkey/valkey", "dragonfly": "docker.dragonflydb.io"}
        names = [re.sub(r"-io\d+$", "", t) for t in cell.env["TARGETS"].split()]
        return [i for i in PROGRAMS for n in names if i.startswith(services.get(n, f"scbench-{n}:"))]

    def environment(self, part, cell):
        env = {k: v for k, v in os.environ.items()
               if k in ("PATH", "HOME", "USER", "LOGNAME", "LANG", "TMPDIR", "SHELL") or k.startswith("DOCKER_")}  # fmt: skip
        # The load of the docker host before a cell is that of the cell before
        # it; the host's own is looked at before the part.
        env.update(STRICT="0" if self.dry else "1", PREFLIGHT_MAX_LOAD=str(MAX_LOAD),
                   PREFLIGHT_WAIT="0" if self.dry else "300", PERF="0", RUN_ID=f"{self.name}/{part}/{cell.name}")  # fmt: skip
        env.update(cell.env)
        if cell.peaks:
            cores, percent = cell.peaks
            rate = self.rate(cores, percent)
            if not rate:
                return None
            env["HOTKEY_RATES"] = str(rate)
        return env

    def rate(self, cores, percent):
        """Total rate of the hot-key parts: a share of the lowest median among
        `get` and `set` of both servers in the part `headline`."""
        cells = [c for name, _, cells in self.parts if name == "headline" for c in cells]
        dirs = [self.dir("headline", c) for c in cells if c.name.startswith(f"{cores}c-") and self.done("headline", c)]
        peak = release_report.lowest_peak(dirs)
        return int(peak * percent / 100 / 500) * 500 if peak else None

    def run_cell(self, part, cell):
        """True if the cell is done."""
        target = self.dir(part, cell)
        env = self.environment(part, cell)
        if env is None:
            self.note(f"{part}/{cell.name}: NOT RUN, the part headline has no peak for {cell.peaks[0]} cores")
            return False
        if target.exists():  # an attempt that failed or was cut off
            n = 1
            while (target.parent / f"{cell.name}.failed{n}").exists():
                n += 1
            target.rename(target.parent / f"{cell.name}.failed{n}")
        target.mkdir(parents=True)
        before, _ = machine(disk=True)
        start = time.time()
        with (target / "log.txt").open("w") as out, Watch(5 if self.dry else 60) as watch:
            # A process group of its own, so that it can be ended as a whole.
            self.child = subprocess.Popen([str(BENCH / cell.script)], env=env, stdout=out, stderr=out,
                                          stdin=subprocess.DEVNULL, start_new_session=True)  # fmt: skip
            try:
                status = self.wait_for_child(2 * cell.seconds + 1800)
                problems = [] if status == 0 else [f"{cell.script} ended with status {status}"]
            except Taken as taken:
                problems = [f"ended, as the lock was taken: {taken}"]
            except subprocess.TimeoutExpired:
                problems = ["it took more than twice its time, and was ended"]
            finally:
                self.end_child()
        end = time.time()
        if problems:
            last = [l for l in (target / "log.txt").read_text(errors="replace").splitlines() if l.startswith("error:")]
            problems += last[-1:]
        problems += [f"{p.relative_to(target)}: {p.read_text().strip()}"
                     for kind in ("failed", "skipped") for p in sorted((target / "mem").glob(f"**/{kind}"))]  # fmt: skip
        after, _ = machine()
        binaries = self.binaries(self.images_of(cell))
        # An attempt that failed can have ended before it built anything: what is
        # there then is the image of an earlier commit.
        problems += self.check_binaries(binaries, record=not problems)
        disturbed = watch.problems + [p for p in self.source_problems() if p]
        if not self.dry:
            problems += disturbed
        record = {
            "part": part, "cell": cell.name, "ok": not problems, "problems": problems, "start": start, "end": end,
            "commit": self.commit, "binaries": binaries, "disturbances": disturbed,
            "warmup": warmups(target), "states": [before, *watch.states, after],
        }  # fmt: skip
        (target / "cell.json").write_text(json.dumps(record, indent=1))
        if problems:
            self.note(f"{part}/{cell.name}: FAILED: {'; '.join(problems)}")
        elif record["warmup"]:
            log(f"{part}/{cell.name}: warm-up, requests/s: "
                + ", ".join(f"{t} {'/'.join(f'{r:,}' for r in rates)}" for t, rates in record["warmup"].items()))  # fmt: skip
        slow = [r for t, rates in record["warmup"].items() for r in rates if t.startswith("shardcoredb") and r < WARMUP_MIN]
        if slow and part != "build" and cell.env.get("SERVER_CPUS") == WARMUP_CPUS and not self.dry:
            self.note(f"{part}/{cell.name}: WARNING: the warm-up of ShardcoreDB reached {min(slow):,}/s, less than "
                      f"{WARMUP_MIN:,}/s: the machine was slow, and the cell counts all the same")  # fmt: skip
        return not problems

    def check_binaries(self, found, record=True):
        """What is another than before. `record`: the next cells are compared with it."""
        path = self.root / "binaries.json"
        known = json.loads(path.read_text()) if path.exists() else {}
        changed = [f"{image} has another binary than before" for image, sha in found.items() if known.get(image, sha) != sha]
        if record:
            path.write_text(json.dumps({**found, **known}, indent=1))
        return changed

    def wait_for_child(self, seconds):
        """Its exit status. A dry run has no lock, and its containers have the
        names of every other run of this harness: it ends as soon as somebody
        takes the lock."""
        if not self.dry:
            return self.child.wait(timeout=seconds)
        end = time.time() + seconds
        while True:
            try:
                return self.child.wait(timeout=1)
            except subprocess.TimeoutExpired:
                if not Lock("").free():
                    raise Taken(Lock.owner()) from None
                if time.time() > end:
                    raise

    def end_child(self):
        child, self.child = self.child, None
        if child and child.poll() is None:
            # run.sh removes its containers when it is told to end.
            for what, seconds in ((signal.SIGTERM, 60), (signal.SIGKILL, 10)):
                try:
                    os.killpg(child.pid, what)
                    child.wait(timeout=seconds)
                    break
                except (subprocess.TimeoutExpired, ProcessLookupError):
                    continue
        if self.dry and not Lock("").free():
            return  # the containers can be those of the one who has it
        # Whatever is left has an exact name of this harness.
        names = preflight.harness_container_names((BENCH / "docker-compose.yml").read_text())
        running = set(output("docker", "ps", "-a", "--format", "{{.Names}}").split())
        for name in running & set(names):
            output("docker", "rm", "-f", name)

    def run_part(self, part, title, cells):
        missing = [c for c in cells if not self.done(part, c)]
        if not missing:
            log(f"{part}: everything is done already")
            return
        estimate = sum(c.seconds for c in missing)
        if time.time() + estimate > self.deadline:
            log(f"{part}: may not be complete before the time is up")
        lock = Lock(f"part {part}, about {estimate / 60:.0f} minutes")
        start = time.time()
        # A dry run only waits until nobody has it.
        while not (lock.free() if self.dry else lock.take()):
            if lock.left_behind():
                log(f"the lock is from a start of this script that is gone ({lock.owner()}): taken over")
                shutil.rmtree(LOCK)
                continue
            if time.time() - start > self.lock_wait or time.time() > self.deadline:
                log(f"the lock belongs to: {lock.owner()}")
                self.note(f"{part}: NOT RUN, the lock was not free for {(time.time() - start) / 60:.0f} minutes")
                return
            time.sleep(15)
        try:
            log(f"{part}: {title}: {len(missing)} cells, about {estimate / 60:.0f} minutes")

            def part_problems():
                state, found = machine(disk=True)
                if state["load"] >= MAX_LOAD:
                    found.append(f"1-minute load average {state['load']}")
                return found + self.source_problems()

            if not self.wait_for(self.wait, part, part_problems):
                return
            started = time.time()
            for cell in missing:
                for attempt in (1, 2):
                    if self.dry and not lock.free():
                        self.note(f"{part}: ENDED, the lock was taken: {lock.owner()}")
                        return
                    if time.time() + cell.seconds > self.deadline:
                        self.note(f"{part}/{cell.name}: NOT RUN, the time is up")
                        break
                    if not self.wait_for(600, f"{part}/{cell.name}", lambda: machine(disk=True)[1] + self.source_problems()):
                        return
                    log(f"{part}/{cell.name}" + (" again" if attempt > 1 else "") + f", about {cell.seconds / 60:.0f} minutes")
                    if self.run_cell(part, cell):
                        break
            self.check_sleep(part, cells, started)
        finally:
            lock.give_back()

    def check_sleep(self, part, cells, since):
        """A cell during which the Mac slept is not a result."""
        events = sleeps(since)
        for cell in cells:
            path = self.dir(part, cell) / "cell.json"
            if not path.exists():
                continue
            record = json.loads(path.read_text())
            if record["start"] < since:
                continue
            inside = [f"{what} at {time.strftime('%H:%M:%S', time.localtime(at))}"
                      for at, what in events if record["start"] <= at <= record["end"]]  # fmt: skip
            record["sleep"] = inside
            if inside and not self.dry:
                record["ok"] = False
                record["problems"].append("the machine slept")
                self.note(f"{part}/{cell.name}: FAILED: {', '.join(inside)}")
            path.write_text(json.dumps(record, indent=1))

    def run(self):
        self.root.mkdir(parents=True, exist_ok=True)
        awake = None
        if shutil.which("caffeinate"):
            awake = subprocess.Popen(["caffeinate", "-dims", "-w", str(os.getpid())])
        try:
            for i, part in enumerate(p for p in self.parts if p[0] in self.chosen):
                if i:
                    time.sleep(0 if self.dry else 60)  # the lock is free in between
                self.run_part(*part)
        except (Stop, KeyboardInterrupt):
            self.note("ENDED by a signal")
        finally:
            self.end_child()
            if awake:
                awake.terminate()
                awake.wait()
        return self.report()

    # ---- the results ----------------------------------------------------------

    def report(self):
        """Writes summary.md and publish/, about every part. Returns how many
        cells of the chosen parts are missing, and files are not fit."""
        if self.notes:
            with (self.root / "notes.txt").open("a") as f:
                f.writelines(f"{n}\n" for n in self.notes)
        status, missing = [], []
        groups = {}
        for part, title, cells in self.parts:
            good = [c for c in cells if self.done(part, c)]
            groups[part] = [self.dir(part, c) for c in good]
            missing += [f"{part}/{c.name}" for c in cells if c not in good]
            records = [json.loads((self.dir(part, c) / "cell.json").read_text()) for c in good]
            loads = [s["load"] for r in records for s in r["states"]]
            clock = [time.strftime("%Y-%m-%d %H:%M", time.localtime(t)) for t in
                     (min((r["start"] for r in records), default=0), max((r["end"] for r in records), default=0))]  # fmt: skip
            status.append(f"| `{part}` | {title} | {len(good)} of {len(cells)} | "
                          + (f"{clock[0]} to {clock[1]} | {sum(r['end'] - r['start'] for r in records) / 60:.0f} | "
                             f"{min(loads):.1f} / {mean(loads):.1f} / {max(loads):.1f} |" if records else "– | – | – |"))  # fmt: skip
        binaries = self.root / "binaries.json"
        text = release_report.summary(
            commit=self.commit, base=BASE_COMMIT, dry=self.dry, status=status, missing=missing, groups=groups,
            binaries=json.loads(binaries.read_text()) if binaries.exists() else {},
            notes=(self.root / "notes.txt").read_text().splitlines() if (self.root / "notes.txt").exists() else [],
        )  # fmt: skip
        personal = {str(Path.home()): "~", getpass.getuser(): "user", socket.gethostname(): "host",
                    socket.gethostname().split(".")[0]: "host"}  # fmt: skip
        for key in ("LocalHostName", "ComputerName"):
            personal[output("scutil", "--get", key).strip()] = "host"
        left = release_report.publish(self.root, groups, text, personal)
        print("\n" + text)
        log(f"summary: {self.root / 'summary.md'}; files that can be committed: {self.root / 'publish'}")
        for problem in left:
            log(f"NOT FIT TO BE COMMITTED: {problem}")
        if missing:
            log(f"MISSING: {' '.join(missing)}. The same command again runs only these.")
        return sum(m.split("/")[0] in self.chosen for m in missing) + len(left)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--dry-run", action="store_true", help="a few seconds per cell, one pass, no condition is enforced")
    ap.add_argument("--plan", action="store_true", help="print the cells and their estimated times, run nothing")
    ap.add_argument("--report", action="store_true", help="only write the tables again")
    ap.add_argument("--parts", nargs="+", metavar="PART", help="only these parts")
    ap.add_argument("--id", help="name of the results directory (default: release-<commit>)")
    ap.add_argument("--max-hours", type=float, default=5, help="no cell starts that would end later than this (5)")
    ap.add_argument("--lock-wait", type=float, default=120, metavar="MINUTES", help="wait for the lock, per part (120)")
    ap.add_argument("--wait", type=float, default=45, metavar="MINUTES", help="wait for the conditions, per part (45)")
    args = ap.parse_args()
    known = [name for name, _, _ in parts(False)]
    for name in args.parts or []:
        if name not in known:
            ap.error(f"unknown part '{name}' (known: {' '.join(known)})")
    if args.plan:
        total = 0
        for name, title, cells in parts(args.dry_run):
            seconds = sum(c.seconds for c in cells)
            total += seconds
            print(f"{name:13} {len(cells):2} cells  {seconds / 60:5.0f} min  {title}")
            for cell in cells:
                print(f"    {cell.name:16} {cell.seconds / 60:5.1f} min  {cell.env['TARGETS']}: {cell.env.get('TESTS', 'memory')}")
        print(f"{'total':13}           {total / 60:5.0f} min, without waiting for the lock or for the machine")
        return 0

    def end(*_):
        raise Stop

    signal.signal(signal.SIGTERM, end)
    signal.signal(signal.SIGHUP, end)
    if args.dry_run and not args.report and not Lock("").free():
        sys.exit(f"somebody else has the lock {LOCK}: {Lock.owner()}")
    release = Release(args)
    return 1 if (release.report() if args.report else release.run()) else 0


if __name__ == "__main__":
    sys.exit(main())
