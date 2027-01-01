#!/usr/bin/env python3
"""Checks a server against the data directories of the version before it.

    upgrade-check.py OLD NEW [DIRECTORY]

OLD and NEW are two `shardcoredb` binaries built with the `replication`
feature: OLD from the version before a change of the formats on disk or of
the peer protocol, NEW with the change. Both must take the same options.
The check runs clusters of three nodes on this host, with the client and
peer ports the system gives out, in DIRECTORY (a new temporary directory if
none is given; it is left there when a step fails).

What is checked, each on directories of its own:

1. `stopped`: a cluster of OLD writes enough for every shard to snapshot
   and cut its log, and is stopped with SIGTERM. NEW is started on the
   directories: every write is there, every `node.meta` is of the version
   NEW writes, and the members change from there: a fourth node is added,
   sent a snapshot, promoted, and the first node is removed.
2. `killed`: the same, with the cluster of OLD ended by SIGKILL in the
   middle of writes.
3. `interrupted`: NEW is started on directories of OLD and ends itself at
   each of the places where it writes `node.meta` anew
   (`SHARDCOREDB_KILL_AT`); started again, it goes on.
4. `mixed`: on directories of OLD, two nodes run NEW and one runs OLD, and
   then the other way round with the roles of the binaries swapped on new
   directories. The nodes of the same version go on and take writes. If
   the two speak different versions of the peer protocol, the log of NEW
   names both; if they speak the same one, the third node takes the
   writes as well. NEW on all three directories afterwards has every
   write, also those taken meanwhile.
5. `back`: OLD is started on a directory that NEW has written. It refuses,
   and no file of the directory is changed but `LOCK`, in which every
   server that takes a directory writes its process id.

The exit status is 0 if every step holds. Steps 1 and 2 change the members
with the `MEMBER` commands of NEW.
"""

import hashlib
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time

THREADS = 2
SETTLE = 90.0
WRITES = 3000
KILL_PLACES = ["meta-write", "meta-rename"]


class Failed(Exception):
    pass


def free_port_range(count):
    """The first of `count` consecutive ports that are free now."""
    for _ in range(200):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            first = probe.getsockname()[1]
        if first + count > 65535:
            continue
        held = []
        try:
            for port in range(first, first + count):
                sock = socket.socket()
                sock.bind(("127.0.0.1", port))
                held.append(sock)
            return first
        except OSError:
            continue
        finally:
            for sock in held:
                sock.close()
    raise Failed("no free ports")


class Client:
    def __init__(self, addr):
        host, port = addr.rsplit(":", 1)
        self.sock = socket.create_connection((host, int(port)), timeout=10)
        self.file = self.sock.makefile("rb")

    def call(self, *args):
        out = b"*%d\r\n" % len(args)
        for arg in args:
            arg = arg.encode()
            out += b"$%d\r\n%s\r\n" % (len(arg), arg)
        self.sock.sendall(out)
        return self.reply()

    def reply(self):
        line = self.file.readline()
        if not line.endswith(b"\r\n"):
            raise OSError("the connection ended")
        kind, rest = line[:1], line[1:-2].decode()
        if kind == b"+":
            return rest
        if kind == b"-":
            return Exception(rest)
        if kind == b":":
            return int(rest)
        if kind == b"$":
            if rest == "-1":
                return None
            return self.file.read(int(rest) + 2)[:-2].decode()
        raise OSError("unexpected reply %r" % line)

    def close(self):
        self.sock.close()


class Node:
    def __init__(self, base, node):
        self.id = node
        self.base = os.path.join(base, "n%d" % node)
        self.data = os.path.join(self.base, "data")
        self.log = os.path.join(self.base, "server.log")
        os.makedirs(self.base)
        self.port = free_port_range(THREADS + 2)
        self.process = None
        self.addr = None
        self.runs = 0

    def logged(self):
        """What the node has written to its error output, every run."""
        try:
            with open(self.log, errors="replace") as log:
                return log.read()
        except OSError:
            return ""

    def meta_version(self):
        with open(os.path.join(self.data, "node.meta")) as meta:
            return meta.readline().split()[-1]


CLUSTERS = []


class Cluster:
    def __init__(self, base, name, nodes=4):
        self.base = os.path.join(base, name)
        os.makedirs(self.base)
        CLUSTERS.append(self)
        self.nodes = {node: Node(self.base, node) for node in range(1, nodes + 1)}

    def peers(self, nodes):
        return ",".join("%d=127.0.0.1:%d" % (n, self.nodes[n].port) for n in nodes)

    def start(self, binary, node, peers, state=None, env=None, may_end=False):
        """Starts `node`; False if it ended before it said where it listens."""
        this = self.nodes[node]
        args = [binary, "--port", "0", "--peers", self.peers(peers)]
        args += ["--node-id", str(node), "--data-dir", this.data]
        args += ["--cluster-id", "7", "--threads", str(THREADS)]
        args += ["--raft-tick-ms", "20", "--raft-election-ticks", "50"]
        args += ["--raft-snapshot-bytes", "16384"]
        if state:
            args += ["--cluster-state", state]
        environment = dict(os.environ)
        environment.update(env or {})
        this.runs += 1
        with open(this.log, "a") as log:
            log.write("--- run %d: %s\n" % (this.runs, os.path.basename(binary)))
            log.flush()
            process = subprocess.Popen(
                args, stdout=subprocess.PIPE, stderr=log, env=environment
            )
        line = process.stdout.readline().decode()
        if not line:
            status = process.wait()
            if not may_end:
                raise Failed(
                    "node %d ended with %s before it listened: %s"
                    % (node, status, this.logged()[-2000:])
                )
            this.status = status
            return False
        this.process, this.addr = process, line.split()[-1]
        return True

    def stop(self, node, how=signal.SIGTERM):
        this = self.nodes[node]
        if this.process is None:
            return None
        this.process.send_signal(how)
        try:
            status = this.process.wait(timeout=60)
        except subprocess.TimeoutExpired:
            this.process.kill()
            this.process.wait()
            raise Failed("node %d did not stop" % node)
        this.process = None
        return status

    def stop_all(self, how=signal.SIGTERM):
        for node in self.running():
            self.stop(node, how)

    def running(self):
        return [n for n, this in self.nodes.items() if this.process is not None]

    def info(self, node):
        """The lines of `INFO replication` on `node`; None if it is silent."""
        this = self.nodes[node]
        if this.process is None or this.process.poll() is not None:
            return None
        try:
            client = Client(this.addr)
            text = client.call("INFO", "replication")
            client.close()
        except OSError:
            return None
        if not isinstance(text, str):
            return None
        fields = {}
        for line in text.splitlines():
            name, colon, value = line.partition(":")
            if colon:
                fields[name] = value
        return fields

    def shard(self, node, shard, field):
        info = self.info(node)
        if info is None:
            return None
        for part in info.get("shard_%d" % shard, "").split(","):
            name, _, value = part.partition("=")
            if name == field:
                return int(value) if value.lstrip("-").isdigit() else value
        return None

    def leader(self, among=None):
        deadline = time.time() + SETTLE
        while time.time() < deadline:
            for node in among or self.running():
                info = self.info(node)
                if info and info.get("ready") == "1" and info.get("shards_served") == str(
                    THREADS
                ):
                    return node
            time.sleep(0.05)
        raise Failed("no node leads every shard")

    def eventually(self, what, done):
        deadline = time.time() + SETTLE
        while True:
            try:
                if done():
                    return
            except (OSError, TypeError):
                pass
            if time.time() > deadline:
                raise Failed(what)
            time.sleep(0.05)

    def write(self, name, count, among=None):
        deadline = time.time() + SETTLE
        at = 0
        while at < count:
            if time.time() > deadline:
                raise Failed("the writes are not taken")
            leader = self.leader(among)
            try:
                client = Client(self.nodes[leader].addr)
                while at < count:
                    reply = client.call("SET", "%s:%d" % (name, at), "value:%s:%d" % (name, at))
                    if reply != "OK":
                        break
                    at += 1
                client.close()
            except OSError:
                pass

    def check(self, name, count, among=None):
        """Every key `name:0..count` holds what was written, on the leader."""
        deadline = time.time() + SETTLE
        at = 0
        while at < count:
            leader = self.leader(among)
            try:
                client = Client(self.nodes[leader].addr)
                while at < count:
                    reply = client.call("GET", "%s:%d" % (name, at))
                    if isinstance(reply, Exception):
                        if time.time() > deadline:
                            raise Failed("GET %s:%d on node %d: %s" % (name, at, leader, reply))
                        break
                    if reply != "value:%s:%d" % (name, at):
                        raise Failed(
                            "%s:%d on node %d holds %r" % (name, at, leader, reply)
                        )
                    at += 1
                client.close()
            except OSError:
                pass

    def caught_up(self, node, among=None):
        leader = self.leader(among)
        for shard in range(THREADS):
            self.eventually(
                "node %d does not catch up in shard %d" % (node, shard),
                lambda: self.shard(leader, shard, "commit") > 0
                and self.shard(node, shard, "applied") >= self.shard(leader, shard, "commit"),
            )

    def change(self, change, epoch, nodes):
        """Sends `MEMBER` with the words of `change` to whoever leads, until
        it is answered `+OK`: a node that does not lead, or not every shard
        yet, a change that is under way, a learner that is not caught up and
        a leader that hands over first all say to try again, and a
        connection that is closed says that the outcome is to be asked for
        with the same command."""
        deadline = time.time() + SETTLE
        last = None
        while True:
            if time.time() > deadline:
                raise Failed("MEMBER %s is not taken: %s" % (change, last))
            leader = self.leader()
            try:
                client = Client(self.nodes[leader].addr)
                client.sock.settimeout(SETTLE)
                reply = client.call("MEMBER", *change.split())
                client.close()
            except OSError as error:
                last = error
                time.sleep(0.1)
                continue
            if reply == "OK":
                break
            last = reply
            again = ("TRYAGAIN", "READONLY")
            if isinstance(reply, Exception) and (
                str(reply).startswith(again) or "is not caught up" in str(reply)
            ):
                time.sleep(0.1)
                continue
            raise Failed("MEMBER %s is refused: %s" % (change, reply))
        for node in nodes:
            for shard in range(THREADS):
                self.eventually(
                    "shard %d of node %d does not get to epoch %d" % (shard, node, epoch),
                    lambda: self.shard(node, shard, "members_epoch") == epoch,
                )


def tree(directory):
    """Every file below `directory` with its size and the hash of its bytes."""
    found = {}
    for root, dirs, files in os.walk(directory):
        for name in dirs:
            found[os.path.relpath(os.path.join(root, name), directory) + "/"] = None
        for name in files:
            path = os.path.join(root, name)
            with open(path, "rb") as file:
                found[os.path.relpath(path, directory)] = hashlib.sha256(file.read()).hexdigest()
    return found


def say(text):
    print(text, flush=True)


def require(holds, what):
    if not holds:
        raise Failed(what)


def old_cluster(base, name, old, how):
    """A cluster of OLD that has snapshots and cut logs, ended as `how`."""
    cluster = Cluster(base, name)
    for node in (1, 2, 3):
        cluster.start(old, node, (1, 2, 3), "new")
    cluster.write("a", WRITES)
    for node in (1, 2, 3):
        cluster.caught_up(node)
        cluster.eventually(
            "node %d does not cut its logs" % node,
            lambda: int(cluster.info(node)["raft_compactions"]) >= THREADS,
        )
    snapshots = 0
    for node in (1, 2, 3):
        for root, _, files in os.walk(cluster.nodes[node].data):
            snapshots += sum(1 for file in files if file.startswith("snap-"))
    require(snapshots >= 3 * THREADS, "only %d snapshot files" % snapshots)
    if how == signal.SIGKILL:
        # Killed while it takes writes: the last ones are acknowledged or
        # not, and only those written before count.
        writer = threading.Thread(target=write_until_it_ends, args=(cluster,))
        writer.start()
        time.sleep(0.3)
        cluster.stop_all(signal.SIGKILL)
        writer.join()
    else:
        cluster.stop_all(signal.SIGTERM)
    versions = {cluster.nodes[node].meta_version() for node in (1, 2, 3)}
    say("  %s: OLD wrote %d keys, %d snapshot files, node.meta version %s, ended by %s"
        % (name, WRITES, snapshots, "/".join(sorted(versions)), signal.Signals(how).name))
    return cluster, versions.pop()


def write_until_it_ends(cluster):
    try:
        client = Client(cluster.nodes[cluster.leader()].addr)
        at = 0
        while client.call("SET", "late:%d" % at, "late") == "OK":
            at += 1
    except (OSError, Failed):
        pass


def upgraded(cluster, new, was):
    """Starts NEW on the directories of `cluster` and checks what it has."""
    for node in (1, 2, 3):
        cluster.start(new, node, (1, 2, 3))
    cluster.check("a", WRITES)
    for node in (1, 2, 3):
        cluster.caught_up(node)
        cluster.eventually(
            "the node.meta of node %d stays version %s" % (node, was),
            lambda: cluster.nodes[node].meta_version() != was,
        )
    now = {cluster.nodes[node].meta_version() for node in (1, 2, 3)}
    require(len(now) == 1, "node.meta versions %s" % now)
    say("  NEW has every write; node.meta is version %s on every node" % now.pop())


def members_change(cluster, new):
    cluster.start(new, 4, (1, 2, 3, 4), "join")
    cluster.change("ADD 4 127.0.0.1:%d" % cluster.nodes[4].port, 1, (1, 2, 3, 4))
    cluster.caught_up(4)
    sent = sum(int(cluster.info(node)["raft_snapshots_sent"]) for node in (1, 2, 3))
    require(sent >= 1, "node 4 was not sent a snapshot")
    cluster.change("PROMOTE 4", 2, (1, 2, 3, 4))
    cluster.write("b", 500)
    cluster.change("REMOVE 1", 3, (2, 3, 4))
    status = cluster.nodes[1].process.wait(timeout=SETTLE)
    cluster.nodes[1].process = None
    require(status != 0, "the removed node ended with 0")
    require("it was removed (members: 2, 3, 4)" in cluster.nodes[1].logged(),
            "the removed node does not say so")
    cluster.write("c", 500)
    # Node 4 alone has every write: the others are stopped and started.
    cluster.stop_all()
    for node in (4, 2, 3):
        cluster.start(new, node, (1, 2, 3, 4) if node == 4 else (1, 2, 3))
    cluster.check("a", WRITES)
    cluster.check("b", 500)
    cluster.check("c", 500)
    say("  node 4 added (%d snapshots sent), promoted, node 1 removed and stopped; "
        "every write is there after a restart of the three members" % sent)
    cluster.stop_all()


def step_upgrade(base, old, new, name, how):
    cluster, was = old_cluster(base, name, old, how)
    upgraded(cluster, new, was)
    members_change(cluster, new)
    return cluster


def step_interrupted(base, old, new):
    cluster, was = old_cluster(base, "interrupted", old, signal.SIGTERM)
    for node, place in zip((1, 2), KILL_PLACES):
        before = cluster.nodes[node].meta_version()
        started = cluster.start(new, node, (1, 2, 3), env={"SHARDCOREDB_KILL_AT": place},
                                may_end=True)
        if started:
            status = cluster.nodes[node].process.wait(timeout=SETTLE)
            cluster.nodes[node].process = None
        else:
            status = cluster.nodes[node].status
        require(status != 0, "node %d did not end at %s" % (node, place))
        say("  node %d ended at %s (status %s); node.meta was version %s, is version %s"
            % (node, place, status, before, cluster.nodes[node].meta_version()))
    upgraded(cluster, new, was)
    cluster.stop_all()


def versions_named(log):
    said = re.search(r"speaks protocol version (\d+), this server speaks version (\d+)", log)
    return said is not None and said[1] != said[2]


def step_mixed(base, old, new, name, most, one):
    """Nodes 1 and 2 run `most` and node 3 runs `one`, on directories of OLD."""
    cluster, was = old_cluster(base, name, old, signal.SIGTERM)
    names = {old: "OLD", new: "NEW"}
    cluster.start(most, 1, (1, 2, 3))
    cluster.start(most, 2, (1, 2, 3))
    started = cluster.start(one, 3, (1, 2, 3), may_end=True)
    cluster.check("a", WRITES)
    cluster.write("m", 300)
    # NEW names both versions, unless the two speak the same one and node 3
    # takes part. What OLD says of it is OLD's and is only shown.
    newer = 1 if most == new else 3

    def refused():
        return versions_named(cluster.nodes[newer].logged().split("--- run")[-1])

    cluster.eventually(
        "node 3 takes no part, and node %d (NEW) does not name both versions" % newer,
        lambda: refused() or (started and all_have_all(cluster)),
    )
    if not refused():
        say("  %s: %s on nodes 1 and 2 and %s on node 3 speak the same version of the peer "
            "protocol and go on together" % (name, names[most], names[one]))
        return mixed_ends(cluster, new)
    say("  %s: %s on nodes 1 and 2 goes on and takes writes; %s on node 3 %s"
        % (name, names[most], names[one], "runs" if started else "ended"))
    for node, binary in ((1, most), (3, one)):
        log = cluster.nodes[node].logged().split("--- run")[-1]
        lines = [line.strip() for line in log.splitlines() if "protocol version" in line]
        say("    %s on node %d says: %s"
            % (names[binary], node, lines[0] if lines else "nothing about the versions"))
    if started:
        require(cluster.nodes[3].process.poll() is None, "node 3 ended")
        info = cluster.info(3)
        require(info is not None and info.get("ready") == "0", "node 3 is ready: %s" % info)
        cluster.stop(3)
    return mixed_ends(cluster, new)


def all_have_all(cluster):
    """Whether each node has applied what the leader has committed."""
    leader = cluster.leader()
    return all(
        0 < cluster.shard(leader, shard, "commit") <= cluster.shard(node, shard, "applied")
        for shard in range(THREADS)
        for node in (1, 2, 3)
    )


def mixed_ends(cluster, new):
    """Neither is harmed: NEW on all three directories has every write, also
    those taken meanwhile."""
    cluster.stop_all()
    for node in (1, 2, 3):
        cluster.start(new, node, (1, 2, 3))
    for node in (1, 2, 3):
        cluster.caught_up(node)
    cluster.stop(cluster.leader())
    cluster.check("a", WRITES)
    cluster.check("m", 300)
    say("    NEW on all three directories afterwards has every write")
    cluster.stop_all()
    return cluster


def step_back(old, cluster, node, peers):
    """OLD on a directory NEW has written."""
    this = cluster.nodes[node]
    before = tree(this.data)
    started = cluster.start(old, node, peers, may_end=True)
    if started:
        time.sleep(3)
        still = this.process.poll() is None
        cluster.stop(node, signal.SIGKILL)
        raise Failed("OLD started on a directory of NEW%s" % (" and runs" if still else ""))
    after = tree(this.data)
    # The lock file holds the process that has the directory, and is
    # written by every server that takes it, before it reads anything.
    changed = sorted(
        path
        for path in set(before) | set(after)
        if before.get(path) != after.get(path) and path != "LOCK"
    )
    refusal = this.logged().split("--- run")[-1].strip().splitlines()[1:]
    say("  OLD on the directory of node %d written by NEW ended with %s and says:" % (node, this.status))
    for line in refusal[-1:]:
        say("    " + line)
    require(this.status != 0, "OLD ended with 0")
    require(not changed, "OLD changed %s" % changed)
    say("  none of the %d files and directories was changed but LOCK, which names the "
        "process that holds the directory" % len(before))


def main():
    if len(sys.argv) not in (3, 4):
        sys.exit(__doc__)
    old, new = (os.path.abspath(path) for path in sys.argv[1:3])
    base = sys.argv[3] if len(sys.argv) == 4 else tempfile.mkdtemp(prefix="upgrade-check-")
    os.makedirs(base, exist_ok=True)
    clusters = []
    try:
        say("1. stopped")
        clusters.append(step_upgrade(base, old, new, "stopped", signal.SIGTERM))
        say("2. killed")
        clusters.append(step_upgrade(base, old, new, "killed", signal.SIGKILL))
        say("3. interrupted")
        step_interrupted(base, old, new)
        say("4. mixed")
        mixed = step_mixed(base, old, new, "mixed-new", new, old)
        clusters.append(mixed)
        clusters.append(step_mixed(base, old, new, "mixed-old", old, new))
        say("5. back")
        step_back(old, mixed, 2, (1, 2, 3))
        step_back(old, clusters[0], 4, (1, 2, 3, 4))
    except Failed as failed:
        say("FAILED: %s" % failed)
        say("the directories and logs are in %s" % base)
        return 1
    finally:
        for cluster in CLUSTERS:
            for node in cluster.running():
                cluster.nodes[node].process.kill()
    shutil.rmtree(base, ignore_errors=True)
    say("every step holds")
    return 0


if __name__ == "__main__":
    sys.exit(main())
