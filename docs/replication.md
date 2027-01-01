# Replication

How to build, start and operate a cluster of three nodes, what a client has to do, and what
the cluster guarantees and does not. The options are listed in
[Server options](configuration.md#replication-options); this page is the guide.

**Early development — not ready for production.** Replication is there to be tested and
measured. Its nodes have only run together on one machine, as processes of the same host; see
[Limits and what has not been verified](#limits-and-what-has-not-been-verified).

- [What it is](#what-it-is)
- [Build](#build)
- [Starting three nodes](#starting-three-nodes)
- [A start that is refused](#a-start-that-is-refused)
- [How a client finds the leader](#how-a-client-finds-the-leader)
- [Guarantees](#guarantees)
- [When things fail](#when-things-fail)
- [Snapshots and catching up](#snapshots-and-catching-up)
- [Changing the members](#changing-the-members)
- [Upgrading](#upgrading)
- [Limits and what has not been verified](#limits-and-what-has-not-been-verified)

Every command and every reply on this page was run on a cluster of three nodes in the
[development container](../docker/dev/README.md) (Linux 6.4, aarch64, release build), all
three on `127.0.0.1`. Which node leads differs from run to run; in most examples here it
is node 2, with client port 6382.

## What it is

A server started with `--peers` is one node of a cluster. Every shard (one per thread) is
kept in a write-ahead log of its own, and thread `i` of a node replicates shard `i` with
thread `i` of every other node, by Raft. A write is answered once a majority of the nodes
has it in its log and the node has executed it. One node serves clients at a time, the
*leader node*; the others refuse every command on a key and say who leads. Each shard
snapshots on its own to cut its log short, and a node that was down catches up from the
logs of the others, or from a snapshot when the logs no longer reach back far enough.

A cluster of three goes on through the loss of one node. Its nodes are those it is first
started with, until they are changed: a node is added, given its vote or removed with
the `MEMBER` commands, one node at a time ([Changing the members](#changing-the-members)).

## Build

The default build has no replication; the cargo feature `replication` adds it:

```sh
cargo build --release -p shardcoredb --features replication
```

The feature brings in the replication crate, whose build needs a C++ compiler and `make`
([Building and testing](testing.md)). Replication needs the Linux build, like the server.
A server built with the feature and started without `--peers` is the server of the
default build: no cost was seen against it, within about 3% with pipelining and about
8% without, at 1 and 2 cores on one laptop
([Benchmarks](benchmarks.md#the-output-buffer-check-and-replication-compiled-in)).
A binary built without the feature reads the options and refuses `--peers`:

```text
shardcoredb: invalid configuration: this build of the server has no replication and cannot be started with --peers: build it with the feature 'replication' (cargo build -p shardcoredb --features replication)
```

## Starting three nodes

Three nodes on one machine, each with a client port, a data directory and a peer port
range of its own:

```sh
PEERS=1=127.0.0.1:7000,2=127.0.0.1:7010,3=127.0.0.1:7020
shardcoredb --port 6381 --threads 2 --node-id 1 --cluster-id 7 --data-dir /data/n1 --peers $PEERS --cluster-state new &
shardcoredb --port 6382 --threads 2 --node-id 2 --cluster-id 7 --data-dir /data/n2 --peers $PEERS --cluster-state new &
shardcoredb --port 6383 --threads 2 --node-id 3 --cluster-id 7 --data-dir /data/n3 --peers $PEERS --cluster-state new &
```

`--cluster-state new` is for **the first start of a new cluster only**, on every node. It
is what allows a node to take an empty data directory. Every later start is the same
command without it: a node then starts only on the data directory it had. **Never put the
option into a start script**: a node that has lost its disk would then be started as one
of a new cluster ([what that can do](#a-node-that-starts-on-an-empty-directory)). On the
directory of a node whose cluster is founded the option is refused.

### Founding a cluster

**The first start needs every node of `--peers` up at the same time, once.** The nodes
exchange a random number each, write all of them down, and only then is the cluster
*founded* and its first leader elected. From then on a majority is enough, as it always
is, and the order in which nodes are started and stopped does not matter.

Until then no node serves a key (`-TRYAGAIN`), `INFO replication` has `founded:0`, and
`founding_waits_for` names the nodes that this node has no connection to. So does
standard error, when the node starts and every 100 ticks (10 seconds):

```text
shardcoredb: cluster 7 is not founded yet. That needs all of its first nodes (1, 2, 3) up at the same time, once; this node waits for 3. No shard has a leader before that. If one of them never comes, stop every node, empty the data directory of each and start them with another --peers
```

and when it is done:

```text
shardcoredb: cluster 7 is founded, with the mark 4410d9c1e07f2b68
```

- **If one of the nodes never comes**, its machine being broken for instance: stop every
  node, empty the data directory of each, and start all of them with a `--peers` that
  names the nodes there are, and `--cluster-state new`. Nothing is lost by that, since no
  write was taken. To change `--peers` of a node alone is refused while the cluster is not
  founded.
- **A node that goes down before the cluster is founded** is started again on its directory,
  with or without `--cluster-state new`, or on an empty one with it. The others wait for it.
- **Nodes that were started with other ids in `--peers`** say so and found nothing. Only the
  ids are compared. If the same node has another address in the list of another one, the
  cluster is founded, and the nodes warn about the difference afterwards.
- The mark follows from the numbers of the nodes and is in the `node.meta` of each. It
  tells the nodes of this cluster from those of any other that was given the same id.

Each node prints its client address on standard output and the rest on standard error:

```text
shardcoredb 0.1.0 with 2 threads listening on 127.0.0.1:6381
shardcoredb: node 1 of cluster 7, one of 3 nodes, with its snapshots and logs in /data/n1: it serves clients once it leads, and answers -READONLY or -TRYAGAIN until then
shardcoredb: shard 0: connected to node 2
shardcoredb: shard 1: connected to node 2
shardcoredb: shard 0: connected to node 3
shardcoredb: shard 1: connected to node 3
```

The nodes can be started in any order. At the first start nothing is served until all three
are up; at every later one, until two of the three are. Then they elect a leader, which takes one to two seconds with the default timing (longer on a
busy machine: over three seconds was seen for a cluster of which every node had been
stopped).

What each option is for:

| Option | What to give it |
|---|---|
| `--peers ID=HOST:PORT,...` | Every node of the cluster, this one included; **the same list on every node**. `PORT` is the first port of a node's *peer port range*: thread `i` listens for the other nodes on `PORT + i`, so a node takes `--threads` ports from `PORT` on. The ranges of nodes on one host must not overlap, and must not contain the client port |
| `--node-id N` | Which of the entries of `--peers` this node is |
| `--cluster-id ID` | A number of your choice, the same on every node, **and another for every cluster**: see [below](#a-cluster-id-of-its-own-for-every-cluster). Nodes of different clusters refuse each other |
| `--threads N` | **The same on every node.** The number of threads is the number of shards, and thread `i` replicates with thread `i` of the others. Without `--threads` a node takes one thread per core, which differs between machines that differ: always give it |
| `--data-dir DIR` | Where the node keeps `node.meta` and, per shard, the log and the snapshot. A directory of its own for every node, used by one server at a time; created at the first start of a new cluster if it is missing |
| `--cluster-state new\|existing\|join` | `new` at the first start of a new cluster, on every node: the data directory is empty or missing and becomes this node's. `existing` (the default) at every other start: the directory must be the one the node had. `join` at the first start of a node that a running cluster is to add: see [Changing the members](#changing-the-members) |
| `--bind ADDR` | The peer ports listen on this address too. The default, `127.0.0.1`, only works for nodes on one machine; for nodes on several machines give each the address its entry in `--peers` names |
| `--peer-listen ADDR:PORT` | Where the node listens for the others, if not at its entry in `--peers`; see [below](#a-node-that-is-not-reached-where-it-listens) |
| `--wal-sync always\|never` | When the log reaches the disk; see below. `always` is the default. `interval:MS` is read and refused |
| `--raft-snapshot-bytes BYTES` | Bytes of log after which a shard writes a snapshot and cuts its log (default 67108864, 64 MiB). Also the size in which a shard's log file is reserved on the disk |
| `--max-memory BYTES` | The [memory limit](configuration.md#memory-limit). **The same on every node**; see [Memory](#memory) |
| `--raft-tick-ms`, `--raft-election-ticks`, `--raft-heartbeat-ticks` | Timing (defaults 100 ms, 10 and 1): a node that has not heard from the leader of shard 0 for 10 to 19 ticks asks to be elected. May differ between starts |

`--hot-keys` is off on a replicated node and `--hot-keys on` is refused: a thread would
answer a read from its copy of a key without asking the shard's group whether the copy is
current. `--snapshot-dir` is refused too; a replicated node keeps its snapshots in the
data directory. `--multi-key` is `split` on a replicated node and `--multi-key atomic` is
refused: every shard carries out its part of a command through its own log
([below](#commands-on-several-keys)).

### The election timeout and the disk

A node answers a vote only when it has synced it, so an election takes a few syncs of the
log. The election timeout (`--raft-tick-ms` times `--raft-election-ticks`, one second by
default) has to be much longer than one sync takes on the slowest disk. If it is not, the
nodes ask for the next vote before the last one is counted, and a cluster without a leader
stays without one until the disk is faster. `term` in the lines of the shards in
`INFO replication` then rises all the time.

Measured with three nodes of two threads in one container, a debug build and a timeout of
1 to 2 seconds, with all nodes on one disk that was held to a number of writes a second:

| Writes a second | A sync of 4 KiB took | Leaders |
|---|---|---|
| 20 | not measured | stable |
| 10 | 0.6 s, at most 1.5 s | come and go |
| 5 | 1.6 s, at most 2.9 s | none for two minutes and more |
| 5, with ten times the timeout | 1.9 s, at most 2.8 s | after 36 s, then stable |

With other writers on the disk, a sync took 2.3 s and the leaders were lost; five seconds
after the writers had stopped, every shard had a leader again. Too little processor time
did not have this effect: with a twentieth of a processor for the three nodes the leaders
stayed.

### A cluster id of its own for every cluster

Before a cluster is founded, its id is all that tells its nodes from those of another
cluster. The examples on this
page use 7; do not copy it for a second cluster. Any number that no other cluster of
yours has will do, for instance a random one, made once and given to every node:

```sh
CLUSTER_ID=$(od -An -N7 -tu8 /dev/urandom | tr -d ' ')
```

Once it is founded, a cluster has a mark as well, and nodes with different marks take nothing
from each other ([below](#a-node-that-starts-on-an-empty-directory)). That does not help a
node that is not founded yet, or that joins: it takes the mark of the first node that tells it
one. **A new cluster that is started with one wrong address in `--peers`, at which a node of
an older cluster with the same id answers, is absorbed by the older one.** Its nodes take the
mark of that cluster for good, say that their data directory was lost although they never
had one, and do not form the cluster that was meant; the older cluster goes on, and its node
at that address may be disturbed by their connections. The ids of the nodes are compared,
their addresses are not, and the ids of both clusters begin at 1. If that happened, stop the
new nodes, empty their data directories, and start them with the right addresses and another
cluster id.

Nodes of clusters without a mark, which were begun by an earlier version, take each other for
their own whenever one reaches the other. A node of a cluster that was given up once told the
leader of a new one with the same id that it had been removed, and the leader stopped. So
stop the nodes of a cluster that is given up before its ports are used again, and never use
its id again.

### A node that is not reached where it listens

`--peers` holds one address per node: the one at which the others reach it. It is the
same list on every node, and by default a node listens there itself, on the address of
`--bind` at the port of its own entry. That does not fit a node behind a proxy, in a
container that publishes its ports under other numbers, or on a machine whose address
the others see differently. Such a node says where it listens with `--peer-listen`:

```sh
# Reached at 10.0.0.1:7000 and 7001, where something passes the connections on
# to the ports 17000 and 17001 of the node, which listens on every address.
shardcoredb --threads 2 --node-id 1 --cluster-id 7 --data-dir /data/n1 --peers $PEERS \
    --peer-listen 0.0.0.0:17000
```

Thread `i` listens on that address at the port plus `i`, and nothing listens at the
node's entry in `--peers` unless something else does. The option is local to the node:
no other node is told the address, it is not in `node.meta`, and it may be another one
at the next start. The node says at its start where it listens and where it is reached.
`--peers` stays what the nodes agree on, and is still compared with `node.meta`.

### `--wal-sync`

- **`always`** (the default). A node counts a log entry as its own once the entry is
  written **and synced** (`fdatasync`). A write is answered when a majority of the nodes
  has done that.
- **`never`**. A node counts an entry once it is written to the file, and leaves it to the
  operating system when the file reaches the disk. The node says so when it starts:

  ```text
  shardcoredb: --wal-sync never: a write is answered when it is written to the log, not when it is synced. Writes that were answered can be lost if the machine loses power or crashes
  ```

  What `never` risks: an answered write survives the end of the server process (the kernel
  has the bytes), but a node whose machine crashes or loses power can come back without
  entries it had confirmed. If a majority of the machines goes down that way together,
  answered writes can be gone. If one does, the cluster no longer has what it counts on:
  one further failure before that node has caught up can leave a majority that does not
  hold an answered write. A log damaged on the disk is also noticed less often, since less
  of it is known to have been synced ([flipped bits](testing.md#flipped-bits-in-a-log-file)).

The setting is per node and is not recorded: it can differ between nodes and between
starts. Give every node the same, or the weakest setting is what the cluster has.

### The data directory and `node.meta`

```text
/data/n1/LOCK                                 the lock of the server that runs on the directory
/data/n1/node.meta
/data/n1/shard-0/wal-0000000000000001.log     the log of shard 0, named by its first entry
/data/n1/shard-0/snap-0000000000000004-1.scdb the snapshot of shard 0: log entry and term
/data/n1/shard-1/...
```

- **Disk space.** The log file of a shard is reserved in steps of `--raft-snapshot-bytes`
  (64 MiB at most, 1 MiB at least), so a node takes `--threads × 64 MiB` on its first start
  with the default: 129 MB for the two shards above, before any write. On top comes one
  snapshot per shard, about the size of what the shard holds, and for the time a new
  snapshot is written a second one, and a second log file while the log is cut.
- **`node.meta`** is written on the first start and says what the directory belongs to:

  ```text
  shardcoredb-node-meta 4
  cluster-id 7
  node-id 1
  threads 2
  shard-layout ef7665726b696c6c
  log-format 2
  entry-format 1
  snapshot-format 3
  peers 3
  peer 1 127.0.0.1:7000
  peer 2 127.0.0.1:7010
  peer 3 127.0.0.1:7020
  members-epoch 0
  highest-id 3
  members 3
  member 1 127.0.0.1:7000 voter
  member 2 127.0.0.1:7010 voter
  member 3 127.0.0.1:7020 voter
  checksum 3011c135e7971e07
  ```

  The `peer` lines are the members the node began with, and are never changed: a shard
  that has no snapshot yet executes its log from the first entry, and has to begin with
  them. The `member` lines are the members of the cluster as the node last knew them,
  with the number of changes they have been through (`members-epoch`) and the highest id
  a node of the cluster ever had (`highest-id`). The file is written again, under another
  name and renamed, when the members change; a server that dies in between keeps the
  file it had and brings it forward from its logs at the next start.

  Before the checksum the file says how far the founding of the cluster is, with the
  number of this node, the mark of the cluster, and the nodes that founded it
  ([above](#founding-a-cluster)):

  ```text
  founding founded 9a2b64f00c1d7e35 4410d9c1e07f2b68
  founders 3
  founder 1 9a2b64f00c1d7e35
  founder 2 07e6b1524cf8a390
  founder 3 c05d7719e28b346f
  ```

  The stages before `founded` are `alone`, `prepared`, and `joining` for a node that waits
  to be added. A node that joined, or came back to its cluster empty, has one more line
  until its shards have caught up
  ([below](#a-node-that-starts-on-an-empty-directory)), with how that came about (`join` or
  `back`) and the shards that have not:

  ```text
  catching-up join 0 1
  ```

  The last line before the checksum says how many files the log of each shard has been
  through, those that were removed behind a snapshot included:

  ```text
  logs 1 4
  ```

  The first start makes an empty log for every shard, syncs them and writes the line with
  zeros; no shard votes or answers anybody before. Later the line follows the logs, a moment
  behind them. A start that finds less than the line says is
  [refused](#a-data-directory-that-has-lost-a-part).

  Every later start compares the cluster id, the node id, the number of threads and the
  formats with the command line and the build, and refuses any difference. `--peers` is
  not compared: after the first start the members are those of the data directory, and
  where a member is reached is what the members say. A list that differs from them is
  said in a warning at the start. Its addresses are used for nodes the directory does
  not know, and for a member that has not been reached for 50 ticks at the address the
  members have for it, in turns with that address, until one answers. Where the node
  itself listens is never taken from the members: it is its own entry in `--peers`, or
  `--peer-listen`. The timing options, `--wal-sync`, `--raft-snapshot-bytes`,
  `--max-memory`, `--port`, `--bind` and `--peer-listen` are not in the file and can
  change between starts.

  A file of version 1, which a server before this one wrote, is read as that of a cluster
  whose members never changed. One of the versions 1 to 3 has no `logs` line, and does not say
  whether the shards were opened. The servers that wrote them began the log files right after
  it, so the first start with this server goes by the files: with a log in every shard it goes
  on, writes the file again as version 4 and has the `logs` line from then on. If a shard has
  run and another has no log, or if no shard has a log file, the start is refused. Only if
  none of the files has a record, as after a first start that ended early, are the missing
  ones made. An older file that is lost by then is found when the shard is opened; that the
  newest files are gone cannot be told at this one start. A node whose very first start was
  ended between `node.meta` and the last log file it began, some hundredths of a second, can be
  refused as well, and the message names that case: it has answered nothing, and is begun again
  on an empty directory with the command of its first start.

  **Give every node the same `--peers` at the first start of a cluster**, address for
  address: the members of the shards begin as that list, and are passed on whole from
  node to node, in snapshots and in changes. A node that is reached at one address and
  listens at another says so with `--peer-listen`, not with a list of its own. Nodes
  that began with different lists go on, each with the list it has; a node says so once
  per shard when it finds out, and counts it (`raft_members_differed`).
- **One server at a time.** A server takes an exclusive lock (`flock`) on the file `LOCK`
  in the directory before it reads or writes anything else there, and holds it until the
  process ends, however it ends. A second server on the same directory does not start
  (see [the table below](#a-start-that-is-refused)). The file holds the process id of the
  server that took the lock last; it stays when the server stops, and is not what locks:
  do not remove it while a server runs, and there is no need to remove it afterwards. The
  lock is as good as `flock` on the file system; on a network file system that may be
  not at all.
- **A directory belongs to the node that wrote it, as it is.** A node does not start on an
  emptied directory, and **a data directory must never be put back from a copy** (a
  backup, a file system snapshot, a copy made while the node was stopped); see
  [What does not change](#what-does-not-change).

## A start that is refused

A wrong option is reported with the usage text and exit status 2; everything else with one
line and exit status 1. Every option, the data directory and its `node.meta`, the
`io_uring` setup, the client port, the peer ports and the host names of `--peers` are
checked before the data directory is created or written, so **a start that is refused
leaves the data directory as it was**: a directory that does not exist is not created, and
in one that exists nothing changes but the `LOCK` file (created if missing, and the
process id in it).

| What was wrong | Message (exit status) |
|---|---|
| `--threads 4` on a directory written with 2 | `the data directory was written with other settings (/data/n3/node.meta): --threads is 4 for this start and 2 in the file` (1) |
| Another `--cluster-id` or `--node-id` | The same message, naming the option with both values (1) |
| `--cluster-state join` on a directory that holds anything | `--cluster-state join is for a node that a cluster is to add, and starts on an empty data directory: /data/n4 holds node.meta ...` (1) |
| A node that was removed from its cluster | `node 3 is no longer a member of cluster 7: it was removed (members: 1, 2, 4). The server stops; its data directory is of no further use` (1) |
| `node.meta` edited or damaged | `/data/n3/node.meta is damaged: its checksum is ..., its contents have ... (the server does not start on a data directory it cannot identify)` (1) |
| The directory or the log of a shard gone, or that of another shard in its place | `the data directory /data/n3 has lost what it held of its shards: the directory shard-1 is not there. No shard was opened. If the files were moved or mixed up, put them back as they were ...` (1), with every shard that is not as it was; see [A data directory that has lost a part](#a-data-directory-that-has-lost-a-part) |
| An empty or missing directory, without `--cluster-state new` | `the data directory /data/n3 is empty. A node of a cluster starts on such a directory only at the first start of a new cluster, which it has to be told: start every node of a new cluster with --cluster-state new. If this node was part of its cluster before and has lost its data, it cannot rejoin under its id, because the others count on what it had acknowledged and voted for. Do not start it with --cluster-state new: where no other node can tell it that the cluster exists, it begins another one, and the writes it then answers are lost. That goes for a node that is alone in --peers too, if nodes were added since. Replace it: start a new node under an id the cluster never had with --cluster-state join, add and promote it with MEMBER ADD and MEMBER PROMOTE on the node that leads, and take the lost one out with MEMBER REMOVE` (1); `does not exist` for a missing one. Such a node is replaced under a new id: see [Replacing a node](#replacing-a-node) |
| Files but no `node.meta`, with or without `--cluster-state new` | The same message with `has no node.meta: it is not the directory of a node`, or, for a directory with `shard-N` directories and `--cluster-state new`, the next one (1) |
| `--cluster-state new` on the directory of a node | `--cluster-state new is for the first start of a new cluster, and the data directory /data/n3 is a node's already: it holds node.meta. Start the node without --cluster-state new; to start a new cluster, give it a directory of its own` (1) |
| Another `--peers` while the cluster is not founded | `the cluster of this node is not founded yet: that needs every node that its first start named in --peers, and these were 1=127.0.0.1:7000,2=127.0.0.1:7010,3=127.0.0.1:7020 (/data/n3). This start names ... Start the node with the --peers it had; or, to found the cluster with other nodes, stop every node of it, empty the data directory of each, ...` (1) |
| `--cluster-state new` on an empty directory, with a `--peers` that is not the first nodes of the cluster that the others are of | `this node cannot be of cluster 7: node 2 is of a cluster that was founded by the nodes [1], and this node was started to found one with the nodes [5, 6]. ...` (1), once another node has said so; see [A node that starts on an empty directory](#a-node-that-starts-on-an-empty-directory) |
| A server already runs on the directory | `the data directory is in use by another server (process 4711): it holds the lock on /data/n3/LOCK. Two servers must never run on one data directory` (1) |
| No `--node-id` | `--peers needs --node-id` (2); the same for `--cluster-id` and `--data-dir` |
| `--node-id 4` with three nodes | `--node-id 4 is not one of the nodes of --peers (...)` (2) |
| `--hot-keys on` | `--hot-keys on cannot be used with --peers: hot keys are not available with replication: ...` (2) |
| `--snapshot-dir` | `--snapshot-dir cannot be used with --peers: a replicated server keeps its snapshots in --data-dir` (2) |
| `--multi-key atomic` | `--multi-key atomic cannot be used with --peers: commands on keys of several shards are not atomic with replication: ...` (2) |
| `--wal-sync never` without `--peers` | `--wal-sync is an option of a replicated server and needs --peers` (2) |
| `--wal-sync interval:100` | `invalid configuration: --wal-sync: 'interval' is not available yet. Use 'always' ... or 'never' ...` (1) |
| Peer port ranges that overlap | `--peers: '1=127.0.0.1:7000' and '2=127.0.0.1:7001' are on the same host and, with 2 threads, their port ranges 7000 to 7001 and 7001 to 7002 overlap` (1) |
| The client port inside a peer port range | `--port 7020 is one of the ports 7020 to 7021 that '3=127.0.0.1:7020' of --peers takes with 2 threads` (1) |
| A peer port that is taken | `thread 1 cannot listen for the other nodes on 127.0.0.1:7001: Address already in use (os error 98)` (1), after two seconds: see below |
| The client port is taken | `cannot listen: Address already in use (os error 98)` (1), after two seconds |
| A host name in `--peers` that does not resolve, at the first start (`new` or `join`) | `cannot find the other nodes of --peers: node 2 at db2.example:7000: ...` (1). A later start is not refused for a name: see [What carries a change](#what-carries-a-change) |
| A log damaged where it had been synced | `cannot open shard 0 from its log: /data/n3/shard-0/wal-....log at offset 200: the checksum of a record does not match. The server does not start with a shard it cannot restore completely, and it does not repair one: an operator has to look at the files of the shard before this node can start` (1) |

A node whose `--peers` names it alone needs `--cluster-state new` at its first start like
every other, and listens on its peer ports: other nodes may have been added to it since.

**A start waits up to two seconds for a port that is in use.** A node that is started
right after its process has ended, as a supervisor does after a kill, can find its ports
still in use for some milliseconds: the kernel lets go of the listening sockets of a
process a moment after the process is gone. So a start that finds the client port or a
peer port in use asks again every 50 ms, and says so when it had to:

```text
shardcoredb: the ports for the other nodes, from 127.0.0.1:7000 on, were still in use, as happens for a moment after a server that listened there has ended: the start waited 52 ms and listened at try 2
```

The line for the client port begins `the port for clients, 127.0.0.1:6381, was`. A port
that is still in use after two seconds is another process's, and the start ends with the
message of the table and status 1, having written nothing.

An even number of nodes is allowed, with a warning: a cluster of two stays available
through the loss of no node, no more than a cluster of one would.

**A node set up differently from the others starts, and then stops.** The nodes compare
their cluster id, their number of threads, the rule that assigns keys to shards and the
snapshot format when they connect. A node with a new data directory and `--threads 4`
among nodes with 2 gets as far as listening, and then:

```text
shardcoredb: shard 0: refused a connection with another node of --peers: the peer runs 2 threads, this server runs 4
shardcoredb: this start was the first on the data directory /data/n3 and the node has taken no part in its cluster: what the start wrote there is removed
shardcoredb: event loop failed: this node cannot join its cluster: the peer runs 2 threads, this server runs 4. No other node of --peers has accepted this one since it started, so the server stops; start it with the settings of the other nodes
```

It exits with status 1. The other nodes log the same refusal and go on. This is the one
refusal that comes after the data directory was written, because only another node can
tell. Only a node that holds nothing stops this way: no other node has accepted it since
it started, and no shard of it has committed an entry or been ready to serve. It has
taken nothing from another node, sent nothing to one and stored nothing of its own, so
when the directory was new at this start, the node removes what it wrote there
(`node.meta` and the directories of its shards) once its threads have ended, and leaves the
directory as it found it: missing if the start had made it, otherwise with nothing but the
`LOCK` file and whatever else was there before. The node can then be started with the right
settings and `--cluster-state new`, like a node that was never started. A directory that
was the node's before this start is not touched. A node that has been accepted by any other
node since it started, or one of whose shards has committed an entry or been ready, does
not stop for a mismatch: it refuses the other node, says so (`refused a connection with
another node of --peers: ... This node goes on without that node`) and goes on serving,
and nothing in its directory is removed. That is the node that was alone and is given a
second node, which then comes with another cluster id or number of threads: it holds
what its clients wrote, whether or not it has been started again since its first start.
Of two nodes that meet first, hold nothing and differ, both stop.

## How a client finds the leader

Every node accepts connections. Only the leader node executes commands on keys; the other
nodes answer them, reads as well as writes, with one of two errors:

```text
$ redis-cli -p 6381 get greeting
(error) READONLY Node 2 leads the shard of the key; nothing was done, send the request there
$ redis-cli -p 6382 get greeting
"hello"
```

- **`-READONLY Node N leads the shard of the key; ...`** Another node leads. The reply
  names it **by its node id**, not by an address: the server knows the peer ports of the
  other nodes, not their client ports. The client has to know which client address belongs
  to which id.
- **`-TRYAGAIN The shard of the key has no leader that serves it right now; ...`** The
  node knows no leader: during an election, on a node that has just started, on a node
  that is cut off from the majority. Ask again after a moment, and ask another node if it
  goes on.

For a command on one key both mean that nothing was done. The id in `-READONLY` is what
the node last knew: for a second or two after a leader has gone down, the other nodes
still name it.

`INFO replication` and `HELLO` say what a node is without a key, and are answered by every
node:

```text
$ redis-cli -p 6381 info replication
# Replication
role:slave
node_id:1
leader_node_id:2
cluster_nodes:3
cluster_voters:3
cluster_learners:0
members_epoch:0
members_diverged:0
shards_led:0
shards_served:0
shards_ready:2
ready:1
shards_catching_up:0
founded:1
founding_waits_for:
shard_0:role=follower,serving=0,leader=2,term=1,commit=6,applied=6,peers_connected=2,ready=1,sending=0,loading=0,catching_up=0,members_epoch=0
shard_1:role=follower,serving=0,leader=2,term=1,commit=3,applied=3,peers_connected=2,ready=1,sending=0,loading=0,catching_up=0,members_epoch=0
member_1:addr=127.0.0.1:7000,role=voter,shards=2/2,connected=1
member_2:addr=127.0.0.1:7010,role=voter,shards=2/2,connected=1
member_3:addr=127.0.0.1:7020,role=voter,shards=2/2,connected=1
peer_frames_dropped:0
raft_frames_refused:0
...
max_memory:0
node_2_max_memory:0
node_3_max_memory:0
max_memory_mismatches:0
```

| Field | Meaning |
|---|---|
| `role` | `master` on the node that leads shard 0, `slave` elsewhere (`HELLO` says `master` and `replica`) |
| `node_id`, `leader_node_id` | This node, and the node that leads shard 0; 0 while none is known |
| `cluster_nodes`, `cluster_voters`, `cluster_learners`, `members_epoch` | The nodes of the cluster that vote (under both names), those that are members and do not vote yet, and the number of changes the members have been through, as the first shard of this node has them. All 0 on a node that was started with `--cluster-state join` and has not been added |
| `members_diverged` | Shards of this node whose members are more than one change away from those of the first shard: 0 unless something is wrong |
| `member_N` | Per member: its address, `voter` or `learner`, in how many shards of this node it is that, whether every thread is connected to it and, on the node that leads every shard, how far it is behind; see [Watching a change](#watching-a-change) |
| `shards_led`, `shards_served` | Shards this node leads, and shards it answers commands for. The leader node serves clients fully when `shards_served` equals the number of shards: each shard elects on its own and the nodes then bring the leaders to the node that leads shard 0, so for a moment after an election a node can be `master` and still answer `-TRYAGAIN` or `-READONLY` for the keys of some shards |
| `shards_ready`, `ready` | Shards that are ready, and `1` when every shard is. A node answers `PING` as soon as it listens, before its shards know a leader. A shard is ready once it knows a leader, has executed its log up to what was committed when it first knew one after the start, and is not in the middle of being sent a snapshot; on the node that leads, once it also serves. A shard of a node that joined, or came back empty, is ready only when it has caught up and `node.meta` says so. Wait for `ready:1` after starting a node rather than sending a command until it is taken. It does not say that a follower has everything the leader has: compare `applied` with the leader's `commit` for that, to within a tick: a thread publishes both at the beginning of a turn of its loop, so a write that the leader has just acknowledged may not be counted in its `commit` until the next turn, a tick later at most |
| `shards_catching_up` | Shards of this node that have not caught up since the node joined its cluster or came back to it empty. Such a shard gives no vote and is not ready, so this is where a cluster that waits for a leader shows why it has none; see [A node that starts on an empty directory](#a-node-that-starts-on-an-empty-directory) |
| `founded`, `founding_waits_for` | `founded:0` until the cluster of this node is founded, and for a node that joins until a member has told it whose member it is; then the first nodes of the cluster that this node has no connection to, with commas between them; see [Founding a cluster](#founding-a-cluster) |
| `shard_N` | Per shard: its role here, whether it serves, its leader, the term, how far the log is committed and executed (`commit`, `applied`), to how many other nodes the thread is connected (2 when all three nodes are up), whether it is ready, to how many nodes it is sending a snapshot (`sending`), whether it is loading one (`loading`), whether it has not caught up since the node was empty (`catching_up`: `join`, or `back` for a node that had been a member before; `0` otherwise), and the number of changes of the members the shard has got to (`members_epoch`; the shards follow the first one). A thread publishes the figures of its shard at the beginning of every turn of its loop, which on a thread without work is once per tick |
| `peer_frames_dropped` | Messages for other nodes dropped because a connection's output was full; the protocol sends again what matters |
| `raft_*` | Counters of the shards' members, added up; among them `raft_compactions` (logs cut), `raft_snapshots_sent`, `raft_loads_done` (snapshots of another node loaded), `raft_time_entries` (see [Expiry](#expiry-and-time)), `raft_writes_shed` (writes answered `-TRYAGAIN` under backlog), `raft_short_answers` (answers a leader dropped because the member said that its log ends before entries it had acknowledged) and `raft_snapshots_held` (snapshots held back until the member answered a heartbeat) |

| `max_memory`, `node_N_max_memory`, `max_memory_mismatches` | The `--max-memory` of this node, that of each other node as it said when it last connected (the line is missing until it has), and how many of them differ from this node's; see [Memory](#memory) |

`HELLO` adds `role`, `node_id` and `leader_node_id` to its reply; `mode` stays
`standalone`.

### A client that follows the leader

Ordinary Redis clients treat `-READONLY` as an error and do not go to the node it names;
the cluster mode of client libraries does not apply either (there are no slots and no
`-MOVED`). A client has to follow the leader itself. A complete one, in Python without any
library:

```python
import socket, time

# The client ports of the nodes, by node id. The server does not know them:
# -READONLY names a node by its id only.
NODES = {1: ("127.0.0.1", 6381), 2: ("127.0.0.1", 6382), 3: ("127.0.0.1", 6383)}

class Refused(Exception):
    """An error reply of the server."""

def read_reply(conn):
    line = conn.readline()
    if not line.endswith(b"\r\n"):
        raise ConnectionError("the connection was closed")
    kind, rest = line[:1], line[1:-2]
    if kind == b"+":
        return rest.decode()
    if kind == b"-":
        raise Refused(rest.decode())
    if kind == b":":
        return int(rest)
    if kind == b"$":
        return None if rest == b"-1" else conn.read(int(rest) + 2)[:-2]
    return [read_reply(conn) for _ in range(int(rest))]

class Client:
    def __init__(self):
        self.at, self.conn = min(NODES), None

    def go_to(self, node):
        self.at, self.conn = node, None

    def next_node(self):
        ids = sorted(NODES)
        self.go_to(ids[(ids.index(self.at) + 1) % len(ids)])

    def once(self, *args):
        if self.conn is None:
            self.conn = socket.create_connection(NODES[self.at], timeout=2).makefile("rwb")
        parts = [str(a).encode() for a in args]
        self.conn.write(b"*%d\r\n" % len(parts) + b"".join(b"$%d\r\n%s\r\n" % (len(p), p) for p in parts))
        self.conn.flush()
        return read_reply(self.conn)

    def command(self, *args, resend=True):
        """Runs a command on the node that leads. `resend` says whether the
        command may be sent again when its outcome is unknown."""
        waited = 0
        while True:
            try:
                return self.once(*args)
            except Refused as error:
                text = str(error)
                if text.startswith("READONLY Node "):      # nothing was done: go to the node named
                    self.go_to(int(text.split()[2]))
                elif text.startswith("TRYAGAIN "):         # nothing was done: no leader known here
                    waited += 1
                    if waited % 20 == 0:                   # this node may be cut off: ask another
                        self.next_node()
                    time.sleep(0.05)
                else:
                    raise                                  # an answer, like -OOM or -ERR
            except OSError:
                # No reply: the node is gone, or a write could not be decided.
                # The command may or may not have been executed.
                self.next_node()
                if not resend:
                    raise
                time.sleep(0.05)

if __name__ == "__main__":
    client = Client()
    print(client.command("SET", "greeting", "hello"), "from node", client.at)
    print(client.command("GET", "greeting"), "from node", client.at)
```

```text
OK from node 2
b'hello' from node 2
```

The three rules it follows:

1. `-READONLY Node N`: go to node `N` and send the command again.
2. `-TRYAGAIN`: wait and send it again; after a while, to another node.
3. **No reply** (the connection closed, or the client's own timeout ran out): go to the
   next node. The command may or may not have been executed, and may still be executed
   later. Send it again only if doing it twice is harmless: `SET` of a fixed value, `DEL`
   and `MSET` are; `INCR` and `SET ... NX` used as a lock are not.

A client needs a timeout of its own: a leader that has lost the other nodes does not
answer a write it has taken until it knows what became of it ([below](#when-things-fail)).

With 4,000 `SET`s sent through this client, one every millisecond, and the leader node
killed (`SIGKILL`) in the middle, the client moved to the new leader once, the slowest
write took 1.28 s, and every write that was answered was read back from the new leader.
Of the client libraries, go-redis is run against three nodes this way
(`crates/shardcoredb/tests/clients/go-redis/cluster.go`, part of `make check-linux`).

## Guarantees

They hold with `--wal-sync always` on every node, as long as every node comes back with
the data directory it had and no disk loses what was synced to it. They do not depend on
how many nodes are up; whether the cluster answers does: it serves while two of the three
nodes run and reach each other. What has been tested is under
[Limits and what has not been verified](#limits-and-what-has-not-been-verified).

### Reads and writes of one key

- **Linearizable.** The commands on one key, from all clients and through all nodes, take
  effect in one order that agrees with real time: a command that was answered before
  another was sent comes before it. A read never returns a value older than the last
  answered write, also not from a node that was the leader a moment ago and does not know
  yet that it has been replaced. A write is executed once its log entry is committed by a
  majority; a read is not logged, but is answered only after the leader has confirmed with
  a majority that it still leads, and after the writes the shard took before it.
- **An answered write is not lost.** It is in the synced log of two of the three nodes
  before the client is answered.
- **`-READONLY`, `-TRYAGAIN` and `-OOM` mean that nothing was done**, also for a command
  whose keys are on several shards (see the next section).
- **A write without an answer is undecided, and its connection is closed.** When a leader
  is stopped, or loses the majority or its place, while a write waits in its log, the
  client gets no reply for it: the node closes the connection, within about two election
  timeouts of losing the majority (some two seconds with the default timing; see
  [When things fail](#when-things-fail)). The write may have been executed, may never be,
  or may be executed after the cluster is whole again. The server never answers such a
  write with an error that says "nothing was done"; a write that did not reach the log,
  and a read that waited for the leader to be confirmed, are answered `-TRYAGAIN` (or
  `-READONLY`) in the same time.
- **One connection.** Replies come back in request order, and the commands one connection
  sends take effect in the order it sent them, shard by shard.

### Commands on several keys

`MGET`, `MSET`, `DEL` and `EXISTS` with keys on several shards are split by shard, as on a
server without `--peers`, and each shard's part goes through that shard's log on its own.

- **Not atomic across shards, and not one instant.** Another client can see some keys of
  an `MSET` written and others not yet, and an `MGET` can return values from different
  moments. The part of one shard is one log entry: all of it happens, on every node, or
  none of it.
- **Refused as a whole when the node does not serve every shard involved.** The node
  looks at what its shards last said about themselves before it splits the command, and
  answers `-READONLY` or `-TRYAGAIN` without handing any shard its part:

  ```text
  $ redis-cli -p 6381 mget a b c d
  (error) READONLY Node 2 leads the shard of the key; nothing was done, send the request there
  ```

  So a refusal means that nothing was done, on any shard.
- **A write that is done in part has no reply.** A shard can stop leading between that
  look and its part, and then refuses its part after the other shards have taken theirs
  into their logs. Redis Cluster refuses a write on keys of several slots for this
  reason; here the write is split, and it is not atomic across shards under failures.
  What the client is told stays true: an `MSET` or `DEL` is answered with the error only
  if **every** shard refused its part. If one shard refused and another did its part, or
  the outcome of a part is unknown, the node sends no reply and **closes the connection**,
  as for any write whose outcome is unknown. Some keys of the command are then written
  (or deleted) and others are not; each key by itself stays linearizable. `DEL` and
  `MSET` are safe to send again. `MGET` and `EXISTS` change nothing and are answered with
  the error.
- **`MSET` at the memory limit** is the same case: the parts of shards with room are
  stored, the part of a full shard is refused, and the connection is closed without a
  reply. If every shard involved is full the reply is `-OOM`.
- **Keys with one [hash tag](commands.md#hash-tags) are on one shard**, and a command on
  them is one log entry: atomic, and linearizable like a command on one key.
- **`MSETNX` needs all its keys on one shard**, as without `--peers`:

  ```text
  $ redis-cli -p 6382 msetnx a 1 d 2
  (error) CROSSSLOT Keys in request don't hash to the same shard; give them the same hash tag, as in {user1}:a and {user1}:b
  ```

### Commands without a key

| Command | On the leader node | On the other nodes |
|---|---|---|
| `DBSIZE` | **Ordered.** A read of every shard: answered after the writes each shard took before it, those earlier on the same connection among them. The shards are not read at one instant | Refused with `-READONLY` or `-TRYAGAIN`, like `GET` |
| `INFO` sections `memory`, `persistence`, `stats`, `keyspace`, and `INFO` without arguments | Ordered like `DBSIZE` | **Diagnostics, from local data**: what this node holds, which can be behind the leader. Not a read of the cluster |
| `DEBUG KEYS` | Ordered, for the shard of the connection's thread | Diagnostics, from local data |
| `INFO` sections `server`, `clients`, `replication`; `HELLO`, `PING`, `LASTSAVE`, `DEBUG CORE`, `DEBUG SHARD`, `DEBUG CONNECTIONS`, `COMMAND`, `CLIENT` | Answered at once: they read no store | The same |
| `BGSAVE`, `SAVE` | Ask every shard **of that node** for a snapshot; they change no data | The same |

```text
$ printf 'SET pipelined 1\nDBSIZE\nDEL pipelined\nDBSIZE\n' | redis-cli -p 6382
OK
6
1
5
$ redis-cli -p 6381 dbsize
(error) READONLY Node 2 leads the shard of the key; nothing was done, send the request there
$ redis-cli -p 6381 info keyspace
# Keyspace
db0:keys=5,expires=0,avg_ttl=0
```

`INFO keyspace` and `DEBUG KEYS` are how a node that does not lead is looked at: three
nodes that have executed the same log report the same number of keys.

### Expiry and time

Whether a key with a time limit is there depends on the time, and the nodes' clocks
differ. So nothing that changes a store goes by a node's own clock:

- **A write is executed at the time its log entry carries**, the leader's clock when it
  took the write, on every node. `SET k v EX 10` ends at the same moment everywhere.
- **A read sees a key that has run out as missing, and removes nothing.** `GET`, `MGET`,
  `EXISTS`, `TTL` and `PTTL` go by the leader's clock, or by the time of the log if that
  is later.
- **Expired keys are removed by the time of the log**, by the next write to them, the
  expiry sweep and the log cleaner, all of which go by the time the log has been executed
  up to. On a shard that gets no writes the leader moves that time with a log entry of its
  own, about once a second, while the shard holds keys with a time limit
  (`raft_time_entries`).
- **What follows.** A key that has run out is gone for every read at once, but its memory
  comes back up to a second later than without `--peers`, and `DBSIZE` and `INFO keyspace`
  count it for that long. An idle shard with such keys writes a few bytes to its log every
  second. A node that takes over holds the keys and the deadlines the leader before it
  held.

```text
$ redis-cli -p 6382 set short x px 300
OK
$ redis-cli -p 6382 get short        (half a second later)
(nil)
$ redis-cli -p 6382 dbsize
(integer) 6
$ redis-cli -p 6382 dbsize           (two seconds later; INFO keyspace of every node says the same)
(integer) 5
```

Deadlines are times of the leader's clock. Keep the clocks of the nodes close: after a
change of leader, reads go by the new leader's clock.

### Memory

`--max-memory` works as [without `--peers`](configuration.md#memory-limit), with these
rules on top:

- **The leader decides, before the log.** A write is answered `-OOM the shard is out of
  memory`, and never reaches the log, unless the shard is sure to have room for it and
  for the writes it has taken and not executed yet.
- **The estimate errs on the side of refusing.** Three megabytes of every shard's share
  are set aside instead of one, every write counts as a new item (an overwrite of the same
  size is refused on a full shard, too), and keys that have run out count until they are
  removed. `DEL` is always taken and makes room at once.
- **What is in the log is always stored**, by every node, also beyond its limit, and so is
  a snapshot. A node never refuses what the others have. A node started with a smaller
  limit than its data holds what the data says and, when it leads, takes no write that
  needs room until enough is deleted: three nodes holding 19 MB started with
  `--max-memory 16777216` answered `-OOM` to every `SET`, and took writes again after
  16,000 keys were deleted.
- **Give every node the same `--max-memory`.** The nodes tell each other their limit when
  they connect. A node with another limit is not refused, since nothing breaks: the
  leader decides `-OOM` and every node stores what is in the log. But the limit of the
  cluster is then that of whichever node leads, so each of the two nodes says so once on
  its error output, and `INFO replication` shows the limits and counts the nodes that
  differ (`max_memory_mismatches`):

  ```text
  shardcoredb: node 3 runs with --max-memory 67108864, this node with --max-memory 0 (no limit): writes are refused with -OOM by the limit of the node that leads, so the limit of the cluster changes with its leader, and a node stores what the log holds beyond its own limit. Give every node the same --max-memory
  ```
- **The share is per shard**: one shard can refuse writes while another has room.
- **Nothing is evicted.** A `--max-memory-policy` that evicts is refused at startup: every
  copy of a shard has to hold the same keys, and what is evicted depends on the reads a node
  has seen. `noeviction`, the default, can be given.
- If a node gets no memory at all for a write of its log, it stops with a message that
  names the shard.

## When things fail

**The leader node stops or is killed.** The other two elect a new leader. Until then they
go on answering `-READONLY` with the id of the old leader (or `-TRYAGAIN`, once they have
given up on it), so a client that follows the id finds nobody there and has to try the
other nodes. With the default timing a client that followed the leader waited 1.3 s. Writes that were
answered are on the new leader; a write the old leader had not answered is undecided.

**Another node stops.** The leader goes on; `peers_connected` of its shards falls to 1.
A cluster of three with one node down has no node to spare: a second failure stops it.

**A node is cut off from the other two.** If it led, it gives up leading after about an
election timeout (`replication: stepped down to follower since quorum is not active` on
its error output) and answers `-TRYAGAIN` to everything on a key, reads included; `INFO`
still shows what it holds. What it had taken before it noticed is answered within a
bounded time, and not when the cluster is whole again: once a shard has had operations
waiting for an election timeout (`--raft-election-ticks`, one second by default) without
leading in contact with a majority, it gives them up.

- A **read** that waited for the leader to be confirmed is answered `-TRYAGAIN`.
- A **write that had not reached the log** is answered `-TRYAGAIN` (or `-READONLY`, when
  the node knows the next leader): nothing was done.
- A **write that is in the node's log** gets no reply and **its connection is closed**:
  the node cannot know whether the write will stand, and says neither that it did nor
  that it did not. The others may still commit it. A client treats a closed connection
  as "unknown", as it has to for a leader that was killed.

A node that only loses its place and hears from the next leader within that time answers
its writes as before, by what became of them in the log. With the default timing a client
has its answer or its closed connection about two seconds after the majority was lost, at
most; in the test with 20 ms ticks it is a fraction of a second. The other two nodes elect
a leader and serve; a node that comes back while another leads answers `-READONLY` with
that leader, never a value of its own.

**No majority** (two of three nodes down). The node that is left answers `-TRYAGAIN`
until a second node is back. Nothing can make it serve alone.

**A node stands still and goes on.** A process that is stopped for a while (the machine is
busy or suspended, its container is paused, the disk holds a thread up) has not been there
to hear the others, and does not count that time as time in which they were silent. A
thread that finds more than one tick overdue first takes what arrived, then counts one
tick, and does not make up for the others. So a leader that stood still for seconds is the
leader when it goes on, if the others have not elected another meanwhile: they do after an
election timeout without its heartbeats, and it then learns of the new leader from the
first message it reads. Nodes that stood still together go on with the leader they had. A
node that did not lead reads the leader's heartbeats before it would ask for votes.
Nothing depends on a node noticing how long it was away: a read is answered only after a
majority has confirmed the leader for it, and a write only when a majority has it, however
much time a node believes has passed. The price is that the timeouts of a node whose
threads are late run long by the time the threads were late.

**A node is started again.** It loads the newest snapshot of each shard, opens the log
behind it, and connects to the others; it executes nothing of its log until it has heard
from a leader or become one, and answers `-TRYAGAIN` until then. What it missed it gets
from the leader's log, or as a snapshot ([below](#snapshots-and-catching-up)).

```text
shardcoredb: shard 1: loaded 2 keys from the snapshot at log entry 3
shardcoredb: shard 0: loaded 5 keys from the snapshot at log entry 4
shardcoredb: node 3 of cluster 7, one of 3 nodes, with its snapshots and logs in /data/n3: it serves clients once it leads, and answers -READONLY or -TRYAGAIN until then
```

Each thread opens the log of its shard by itself, and a shard takes no part in its group
before its log is open: until then the node counts for that shard as a node that is down,
while its other shards may already vote. A start reads the file the log goes on in as a
whole, with the space that is reserved in it (64 MiB), which takes a fraction of a second
on a machine with nothing else to do and seconds on one whose processors, memory or disk
are busy. A shard whose log took a second or more to open says where the time went:

```text
shardcoredb: shard 0: its log took 3.2s to open: 2.9s to read the files, 55.4ms to go through them, 217.8ms until they were synced. The shard takes no part in its group, and the node does not serve, before that
```

**Every node is stopped and started again.** The cluster serves once two nodes are up and
have elected a leader, with every answered write. One node alone answers `-TRYAGAIN`.

**The disk of a node is full.** A log that cannot be written stops the server:

```text
shardcoredb: event loop failed: the write-ahead log of shard 0 cannot be written: No space left on device (os error 28). Nothing that was answered is lost; the server stops, and starts again from the log files
```

The other two go on, with a new leader if that node led. Make room and start the node
again. Started on a disk that is still full, it runs, but cannot store the snapshot the
leader sends it and says so each time it tries (`... cannot be used: cannot write its
file: No space left on device (os error 28). The shard asks for another`); it caught up by
itself once there was room. Leave room for a second snapshot and a second log file per
shard.

**A log file is damaged.** The end of a log that a crash cut short is cut off at the
start. A log that does not read at a place that had been synced refuses the start (see
[the table above](#a-start-that-is-refused)) and the files are left as they are. Such a
node is not brought back: it is removed and a new node, with a new id and an empty
directory, is added in its place; see [Changing the members](#changing-the-members).

**The memory limit is reached.** Writes that need room are answered `-OOM`; reads and
`DEL` go on ([Memory](#memory)). The node does not stop.

**Too many writes waiting.** While a shard has more than 4096 log entries that it has not
executed yet, further writes are answered `-TRYAGAIN` instead of being made to wait.

## Snapshots and catching up

Every shard of every node snapshots on its own, into its directory, when its log file has
`--raft-snapshot-bytes` bytes or when `BGSAVE` or `SAVE` asks the node. Once the snapshot
is on the disk (file synced, renamed, directory synced), the shard goes on in a new log
file and removes the log before it and the snapshot before. In memory it keeps the last
entries before the snapshot, up to `--raft-snapshot-bytes` and at most 64 MiB of them, for
a node that is a little behind. So the disk and the memory a node needs for its logs are
bounded by the setting, not by the number of writes, and a restart executes only the log
since the last snapshot. A snapshot does not make the
shard's thread wait for the disk, and at most two shards of a node write one at a time.
The details are under [A single replicated node](configuration.md#a-single-replicated-node).

`BGSAVE`, `SAVE` and `LASTSAVE` work on every node, for that node alone: `SAVE` answers
when every shard of the node has its snapshot, `LASTSAVE` is the oldest of the times at
which the shards' last snapshots began. `INFO persistence` reports
`snapshot_shards_writing`, `snapshot_apply_holds` and, for the iterations of a thread's
loop during which a shard wrote a snapshot or one travelled, `snapshot_longest_iteration_usec`
(the longest by the clock), `snapshot_longest_iteration_cpu_usec` (the processor time the
thread used in that iteration: far less than the first means the thread was kept off the
processor) and `snapshot_longest_work_usec` (the most processor time any such iteration used).

A snapshot names the members of the cluster. A node that joins, or that came back without
its disk, can hold a part of the log before it has reached the entry that names them. Until
it has, its shards take no snapshot, however long their logs get; they take one as soon as
they have the members, without waiting for another write. `SAVE` on such a node is answered
with the error `ERR the snapshot could not be written; see the server's error output`, and
`BGSAVE` with `Background saving started`, after which the shards without members save
nothing; for both, each of these shards says so on the error output. Ask again once the
node has caught up.

A node that was down gets what it missed from the leader's log, up to a megabyte per
message. Until the node has answered the first of them the leader does not know where the
node's log ends; it sends that message again when the node answers a heartbeat, but at
most once per tick, however many heartbeats the reads of its clients make it send. If the
leader no longer holds what the node misses, it sends the snapshot file of the shard
instead: that is so once the leader has cut its log and the node is further behind the
snapshot than the entries the leader keeps in memory before it (with the default setting,
a node that missed less than 64 MiB of log before the leader's last snapshot is still
brought up to date from the log). The snapshot goes in pieces
of 64 KiB between its other messages, read through the thread's io_uring so that the disk
does not hold the thread up; the node gives up what it holds of the shard, loads the keys
as the pieces come, one piece per iteration of its loop, and goes on from the snapshot
once its file is on the disk. A thread of its own writes that file, so a disk that is busy
with something else makes the transfer slower and does not keep the node from answering
the leader. While about 4 MiB of a shard's snapshot wait for the disk, the thread of that
shard reads nothing more from the other nodes; it goes on telling the leader that it is
there, but a request for its vote is answered only when the disk has taken enough. With `--raft-snapshot-bytes 1048576` on every node, node 3
down, and 40,000 writes of 1 KiB on the other two (42 snapshots and log cuts on the
leader), node 3 came back like this:

```text
shardcoredb: shard 1: loaded 2 keys from the snapshot at log entry 3
shardcoredb: shard 0: loaded 5 keys from the snapshot at log entry 4
shardcoredb: node 3 of cluster 7, one of 3 nodes, with its snapshots and logs in /data/n3: it serves clients once it leads, and answers -READONLY or -TRYAGAIN until then
shardcoredb: shard 0: loaded 10524 keys from a snapshot of another node that ends at log entry 12034
shardcoredb: shard 1: loaded 10626 keys from a snapshot of another node that ends at log entry 13374
```

`INFO replication` then had `raft_snapshots_sent:2` on the leader and `raft_loads_begun:2`,
`raft_loads_done:2`, `raft_loads_failed:0` on node 3, and `INFO keyspace` reported 21,332
keys on all three. A node that goes down while a snapshot arrives starts from what it had
and is sent the snapshot again.

A small `--raft-snapshot-bytes` means more snapshots and more often a whole snapshot for a
node that was away; a large one means more disk and memory for the log and a longer
restart.

## Changing the members

The nodes of a cluster are those of `--peers` at its first start, and from then on those
that the `MEMBER` commands make them. A node is added as a **learner**, which is sent
everything and has no vote; it is made a voter by a second command, when it has caught
up; and a node is removed by a third. One change is made at a time.

```text
MEMBER LIST                 the members, as the node that is asked has them
MEMBER ADD id host:port     the node becomes a learner
MEMBER PROMOTE id           the learner becomes a voter
MEMBER REMOVE id            the node, voter or learner, is a member no more
```

`MEMBER LIST` is answered by every node. The other three are sent to the node that leads
(`role:master` in `INFO replication`); any other node answers `-READONLY Node N leads
the cluster; nothing was done, send the command there`.

### Adding a node

The cluster of [Starting three nodes](#starting-three-nodes), whose nodes 1, 2 and 3
listen for each other from the ports 7000, 7010 and 7020 on, gets a fourth node. Here
node 1 leads, with client port 6381; send the commands to the node that leads yours.

```sh
# 1. Start the new node: an id the cluster never had, an empty data directory,
#    --cluster-state join, and --peers naming itself and nodes of the cluster.
shardcoredb --port 6384 --threads 2 --node-id 4 --cluster-id 7 --data-dir /data/n4 \
  --peers 1=127.0.0.1:7000,2=127.0.0.1:7010,4=127.0.0.1:7030 --cluster-state join &

# 2. On the leader: add it, at the address the other nodes reach it at.
redis-cli -p 6381 MEMBER ADD 4 127.0.0.1:7030       # OK

# 3. Wait until it has caught up, then give it its vote.
redis-cli -p 6381 MEMBER LIST
#   epoch=1 highest_id=4 leader=1
#   id=1 addr=127.0.0.1:7000 role=voter shards=2/2 connected=1 behind=0
#   id=2 addr=127.0.0.1:7010 role=voter shards=2/2 connected=1 behind=0
#   id=3 addr=127.0.0.1:7020 role=voter shards=2/2 connected=1 behind=0
#   id=4 addr=127.0.0.1:7030 role=learner shards=2/2 connected=1 behind=0
redis-cli -p 6381 MEMBER PROMOTE 4                  # OK
```

The new node answers `PING` and `INFO` from the moment it listens. Until it is added it
holds nothing and says `ready:0`; commands on keys are answered as on any node that does
not lead. `ready:1` means that it is a member, knows its leader and has executed the log
up to it.

`--threads` of the new node is that of the cluster, and the address of `MEMBER ADD` is
the first port of its range of peer ports, as in `--peers`. The node can also be started
after it was added. A learner that is not promoted stays a learner: it is sent
everything, and is not counted for a majority.

### Removing a node

```sh
redis-cli -p 6381 MEMBER REMOVE 3                   # OK
```

A node that still runs when it is removed says so and stops by itself, with exit
status 1; its data directory is of no further use, and its id is not used again:

```text
shardcoredb: event loop failed: node 3 is no longer a member of cluster 7: it was removed (members: 1, 2, 4). The server stops; its data directory is of no further use
```

The node that leads does not remove itself. It hands leadership to another voter and
says to which; the command is then sent there:

```sh
redis-cli -p 6381 MEMBER REMOVE 1
# (error) TRYAGAIN node 1 is handing leadership to node 4; send the command there
redis-cli -p 6384 MEMBER REMOVE 1                   # OK
```

### Replacing a node

A node is replaced by adding the new one, promoting it, and removing the old one, in
that order, with the commands above. With the new node added and promoted first, the
cluster has four voters of which three answer while the old one is removed. Removing
first leaves two voters, and the cluster stops if one of them fails before the new node
votes.

**A node that lost its data directory** is replaced in the same way. It cannot come
back under its id: a start on the emptied directory is refused
([A start that is refused](#a-start-that-is-refused)), because the others count on what
the node had acknowledged and voted for, and a start that is forced with
`--cluster-state join` or `new` ends as said under
[A node that starts on an empty directory](#a-node-that-starts-on-an-empty-directory). Start a new node under the next id with
`--cluster-state join`, at an address of its own (that of the lost node stays its
address until it is removed), add and promote it, and remove the id that is lost. While the old id is a member that does not answer,
`MEMBER LIST` on the leader has it with `connected=0`:

```text
id=2 addr=127.0.0.1:7010 role=voter shards=2/2 connected=0 behind=0
```

Do this while a majority of the voters still answers: with two of three nodes lost, no
node leads, and no `MEMBER` command is taken
([What does not change](#what-does-not-change)).

### What the commands answer

`+OK` means that the change is made **in every shard of the leader node**: each shard is
a group of its own, the change is made in the first and the others follow it within a
few ticks. For `MEMBER REMOVE` it means that the node is a member of no shard there.
`MEMBER LIST` and `INFO` on that node, asked on any connection after the `+OK`, have the
change. Wait for the `+OK` before you ask: a `MEMBER LIST` or `INFO` sent behind the
command in the same write is answered from what the node has while the change is still
being made. The other nodes apply the change as they apply any entry of the log.

A command that asks for what is the case already answers `+OK` again: it can be sent a
second time when the reply was lost. If the node stops leading while a command waits,
**the connection is closed without a reply**, as for a write whose outcome is not known:
the change was made or it was not, and sending the command again, to the node that leads
now, finds out and makes it if it was not.

A command that is refused has done nothing. The refusals, in the order in which they are
looked for:

| When | Reply |
|---|---|
| The node does not lead | `-READONLY Node 2 leads the cluster; nothing was done, send the command there`, or `-TRYAGAIN the cluster has no leader that serves it right now; nothing was done, try again` |
| `ADD` of a member at another address than it has | `-ERR node 4 is a member at another address` |
| `ADD` of an id more than 1000 above the highest the cluster has had | `-ERR node id 5000 is more than 1000 above the highest id this cluster has had (4); the lowest free id is 5` |
| `ADD` of an id that is not above the highest the cluster has had | `-ERR node id 3 is not above the highest id this cluster has had (4); ids are never reused. The lowest free id is 5` |
| `ADD` at the address of a member | `-ERR the address is that of node 2` |
| `ADD` at ports that do not exist or that a member on the same host has | `-ERR node 5 at 10.0.0.5:65535 needs the ports 65535 to 65536 with 2 threads, and the highest port is 65535`, or `-ERR node 5 at 10.0.0.2:7001 would take the ports 7001 to 7002, and node 2 at 10.0.0.2:7000 has 7000 to 7001` |
| `ADD` while there is a learner | `-ERR there is a learner already (node 4): promote or remove it first` |
| `PROMOTE` of a node that is not a member | `-ERR node 4 is not a learner` |
| `REMOVE` of an id above every id the cluster has had | `-ERR node 9 is not a member` |
| `REMOVE` of the only voter | `-ERR node 1 is the only member that votes` |
| Another change is not made in every shard yet | `-TRYAGAIN a change of the members is in progress (epoch 5, 1 of 2 shards); nothing was done, try again` |
| The node leads the first shard and not every other one yet | `-TRYAGAIN this node leads 1 of the 2 shards right now; nothing was done, try again` |
| `PROMOTE` of a learner that has not caught up | `-ERR node 4 is not caught up: shard 1 is 5210 entries behind` (or `has not heard from it`, or `is still bringing it to where its log goes on`) |
| `REMOVE` that leaves too few voters that answer | `-ERR removing node 3 would leave 2 voters of which 1 answers: the cluster would stop` |
| `REMOVE` that leaves too few voters that are caught up | `-ERR removing node 3 would leave 2 voters of which 1 is caught up in shard 1: its writes would wait for the others` |
| `REMOVE` of the leader itself | `-TRYAGAIN node 2 is handing leadership to node 1; send the command there` |

- **Ids are never used again.** The cluster remembers the highest id it has had, and a
  new node gets an id above it. A node that was removed comes back as a new node, with a
  new id and an empty directory. `REMOVE` of an id at or below the highest that is not a
  member answers `+OK`: it was removed already.
- **An id is at most 1000 above the highest.** An id that is added takes every id below
  it with it, so one typed wrong costs a thousand ids at most and not all there are. The
  last id a number can hold, 18446744073709551615, is no node's: `--peers` refuses it as
  well.
- **The ports are checked as a start checks them.** A node listens for the other nodes
  on its port and the `--threads - 1` ports above it, with the number of threads of the
  node that takes the command: they must exist, and be no port of a member on the same
  host.
- **A mistake in an address is repaired under a new id.** A node that was added at an
  address or under a host name where nothing answers is a learner that never catches
  up. The cluster goes on with it and its nodes start with it; remove it, and add the
  node under the next id.
- **One learner at a time, one change at a time.** A change is finished in every shard
  before the next is taken, whichever node leads by then.
- **After a change, let every node get to it before you give up a machine.** `+OK` says that
  the node which made the change has it in every shard. Another node goes by the voters of
  before until it has made the change as well, and if it has to elect a leader meanwhile it
  may need one of them. So do not empty the directory of a voter before every other node
  shows the new `members_epoch` in each `shard_N` of `INFO replication`.
- **Caught up** means, in every shard: the leader has heard from the node, sends it
  entries as they come rather than a snapshot, and the node is within 4096 entries of
  the end of the leader's log. A learner is promoted when it is caught up. A `REMOVE` is
  refused when, of the voters that would be left, fewer than a majority are caught up in
  some shard: the writes of that shard would wait until the others are. The rule is
  about availability, not safety: a voter that is far behind counts towards the majority
  and cannot help reach it. The command may be sent again until it is taken.
- **`PROMOTE` and `REMOVE` are decided by answers that are newer than the command.**
  When the command comes, every shard of the leader asks the members with a heartbeat.
  The command is taken as soon as enough of them have answered that in every shard, which
  takes a few ticks, and refused if they have not within one election timeout. What the
  leader knew before does not count: a node that ended a moment ago still looked well
  then. A `REMOVE` is refused when, of the voters that would be left, fewer than a
  majority answer. The removal itself is confirmed by the old voters, the node that
  leaves among them, so it would be answered `+OK`, and no write could be confirmed after
  it. A node that is down can always be removed while a majority of the others answers.
  The answers are from before the change is made: a voter can still end between its
  answer and the change, as it can at any time afterwards, and a cluster left with too
  few voters by that waits for one of them to come back.
- **A command that waits ends.** If the change is not made in every shard within ten
  election timeouts, the connection is closed without a reply, as when the node stops
  leading: the change was made or it was not, and the command is sent again.
- **The leader does not remove itself.** It hands leadership to the voter that has most
  of its log among those that answered and are sent entries as they come, and says so; the command is then sent to the new leader.
- **A node that was removed stops** by itself, once every one of its shards has removed
  it ([below](#what-carries-a-change)). While it still runs it answers `MEMBER LIST`
  with the last members it knew and refuses commands on keys with an error.
- **`--peers` at a later start is a hint.** The members are those the node wrote down
  (`node.meta`, above); a `--peers` that differs is said in a warning and used only to
  find the cluster.
- **Promotion is by hand.** Nothing promotes a learner or removes a node that is down by
  itself.

### Watching a change

`MEMBER LIST` is an array of lines. The first is `epoch=E highest_id=H leader=L`: the
number of changes made, the highest id the cluster has had, and the node that leads (0
if none is known). Then a line per member:

| Field | Meaning |
|---|---|
| `id`, `addr`, `role` | The member, the address the other nodes reach it at, and `voter` or `learner` |
| `shards=k/N` | In how many of the N shards of this node the member is what the first shard says. Below N while a change is on its way through the shards |
| `connected` | `1` if every thread of this node has a connection to the member (always `1` for the node itself) |
| `behind` | Only on the node that leads every shard: how many entries the member is behind the end of the leader's log, in the shard where it is furthest behind. Missing for a member the leader has not heard from |

`INFO replication` has the same per member (`member_4:addr=10.0.0.4:7000,role=learner,shards=2/2,connected=1,behind=0`),
and `cluster_voters`, `cluster_learners`, `members_epoch` and `members_diverged`: the
number of shards of this node whose members are more than one change away from those of
the first shard. It is 0 unless something is wrong; such a shard proposes nothing and
waits.

### What carries a change

- The members of a shard, each with its address and whether it votes, are in the shard's
  snapshot (format version 3) and in the entries of its log, and the members of the
  cluster are in `node.meta` (above). A snapshot of format version 2 names its members by
  id alone; it is still read, with the addresses of the members the node began with,
  which are its members since a server that wrote that version could not change them. A
  version 2 file whose ids are not those is refused with a message rather than read with
  addresses that are a guess.
- A change is one entry of the log of the first shard. Each other shard has its own log
  and its own members; its leader proposes the same change when it sees that the first
  shard has applied one, so that every shard ends with the same members. A node that
  ends between the two leaves shards with different members, and whichever node leads
  them next finishes the change.
- A node that is started with `--cluster-state new` by mistake where `join` was meant stops
  if `--peers` names nodes of the cluster: they tell it that other nodes have founded it.
  Alone in `--peers` it founds a cluster of its own, and stops when a node of the real
  cluster that counts it as a member reaches it.
- Every thread connects to the members of its own shard, at the addresses the members
  have, and stops connecting to a node that was removed. The node with the lower id connects, as before; a node that has had
  no connection to one with a lower id for 50 ticks connects itself, so that a node which
  was removed while it was down, and to which nobody connects any more, asks, is told
  the members and stops.
- A member can be named by a host name. The names the start knows of are looked up
  before anything is served. At the first start (`new` or `join`) they are those of
  `--peers`, and one that does not resolve refuses the start. At a later start the
  members are those of the data directory, which no option changes, so a member whose
  name is not found (a mistake when it was added, a host that is gone) does not keep the
  node from starting: it says `cannot find node 2 at db2.example:7000, where the members
  of the cluster or --peers have it: ... The node starts without a connection to it and
  looks for it again`, and the member can be removed once a node leads. A name that
  comes with a change of the members, and every name while the server runs, including
  those of `--peers` that are tried for a member that is not reached, is looked up on a
  thread of its
  own (`scdb-names`), not on the thread of a shard, which would keep its clients and the
  heartbeats of its group waiting for the name server: the shard asks again a little
  later whether the answer is there and connects to the node when it is. A name that is
  not found is said once in the log (`cannot find node 4 at db4.example:7000: ... It is
  looked for again`).
- **A node whose address changes behind its name is found again without a restart of the
  others.** A container or a pod that is started again keeps its host name and gets
  another address. What an operator can rely on:
  - A node that is connected is left alone: nothing is looked up for it, whatever its
    name points to meanwhile.
  - While a thread is not connected to a member, it looks for it every 10 ticks (one
    second with the default tick): the member's name is looked up again when the answer
    is 5 seconds old, on the thread of the names, once for all shards of the node, and
    the next connection is made to the address the name has then. The log says so, per
    shard: `shard 0: node 3 is dialled at 10.0.3.17:7000 from now on, where
    db3.example:7000 points now; it was dialled at 10.0.3.9:7000`.
  - So from the moment the name points to the node's new address and the node listens
    there, the others connect to it within about 7 seconds with the default tick: 5 for
    the age of the answer, 1 for the look, and the wait before the next dial, which
    starts short again at a new address. A connection attempt to the old address that
    gets no answer at all is given up after 20 ticks, which can add 2 seconds. What the
    resolver of the operating system or a name server in front of it keeps of the old
    answer comes on top; the server itself asks anew each time. In the tests with real
    nodes (tick 20 ms) it took 3.3 to 3.8 seconds.
  - The node that came back helps where it can: it looks the names of the others up at
    its start and, if it has the higher id, connects to them itself after 50 ticks
    without a connection. That alone is not enough when the others moved as well.
  - A whole cluster that is started again at new addresses behind the same names finds
    itself, also when every node starts before the names of the others point to where
    they are now: each keeps looking, and connects when the names do.
  - Where `--peers` of this start names another address for a member than the members
    have, the two are tried in turns of 50 ticks each, beginning with the one the node
    was last connected at; going through the members for another reason does not change
    whose turn it is. The log says when the second address is first
    tried (`node 2 is not reached at ..., where the members of the cluster have it;
    trying ... of --peers as well`). An address whose name does not resolve takes no
    turn: the other one is tried alone, so a member whose old name is gone is reached at
    the address of `--peers`, and the log says that as what it is (`cannot find node 2
    at db2.example:7000, where the members of the cluster have it: ... It is dialled at
    10.0.2.9:7000 instead, which is db2-new.example:7000 of --peers, and the name is
    looked for again`).
  - Not covered: a node that listens somewhere else than its name says and `--peers`
    does not name. And a node listens on the address of `--bind` or `--peer-listen`, not
    on what its own name points to.
- **A node that was removed stops, once every one of its shards has removed it and a
  node that stays has the removal.** The change begins in the first shard and the others
  follow; until a shard has, the node is a member of its group, with a vote the group may
  need. A shard that has made the removal waits one election timeout, in which a leader
  hands the shard over, and for a node that stays to show, with the members it sends,
  that it has applied the removal too. A shard that was told of the removal by another
  node has that already. A shard that applied it itself may be the only one that knows
  it is committed: of two nodes, the one that stays still counts both until it hears so,
  and can elect nobody without the one that goes. So while no node that stays answers,
  the removed node goes on, answers the others, and says every 500 ticks `shard 0: this
  node was removed from the shard's group, and no node that stays has said that it has
  the removal: the node goes on ...`. Then the shard says `shard 1: this node was
  removed from the shard's group`, and when all have, the server ends with `node 3 is no
  longer a member of cluster 7: it was removed (members: 1, 2, 4). The server stops; its
  data directory is of no further use`, and is not started again on that directory. A
  node that is stopped before that, by hand or by a crash, starts again and finishes: a
  shard that had made the removal opens and stands back, from its log or from a snapshot
  that no longer names the node, and the other shards are the members they still are.
- A node that waits to be added answers `PING` and `INFO`, with `ready:0`. Added, it is
  `ready:1` once its shards know their leader and have executed what the leader had
  committed, like any other node that does not lead.
- Nodes that speak different versions of the protocol between nodes (it is at version
  2) refuse each other's connections and say so; run the same version of the server on
  every node.
- There is no joint consensus: one node is added, promoted or removed per change, which
  is what keeps any two majorities, of the members before and after, overlapping.

### What does not change

- **A lost majority is not recovered.** `MEMBER` needs a leader, and a leader needs a
  majority of the voters. With two of three data directories gone, the node that is left
  cannot be made to serve. Replace a node that is lost while the others still answer.
- **A node must come back with the data directory it had.** A node that comes back
  without entries it had confirmed, or without the votes it gave, can make the others
  lose an answered write or elect two leaders for one term: they count on both. The
  server refuses what it can recognise:
  - **An emptied or missing directory is refused at the start**, unless the node is told
    that this is the first start of a new cluster (`--cluster-state new`) or that it is
    to join one (`--cluster-state join`; the messages are in
    [the table above](#a-start-that-is-refused)). Do not give either to a node of a
    cluster that exists under the id it had. What becomes of a node that is started so all
    the same is under
    [A node that starts on an empty directory](#a-node-that-starts-on-an-empty-directory).
  - **A node whose log ends before what the leader counts on stops**, before it votes,
    answers another node or writes anything, and whenever it is started again:

    ```text
    shardcoredb: event loop failed: shard 0 cannot go on: member 2 (term 3) counts on this member to hold the log up to entry 85, and its log ends at entry 44: this member has lost entries that it had acknowledged. The server stops without having voted or answered another node since it found out. That is what a data directory that was emptied or put back from a copy looks like, or one whose disk lost what was written and not synced. Such a node cannot rejoin its cluster under its id, because the others count on what it had acknowledged. Do not start it again on this directory. Replace it: start a new node under an id the cluster never had with --cluster-state join, add and promote it with MEMBER ADD and MEMBER PROMOTE on the node that leads, and take this one out with MEMBER REMOVE
    ```

    The other nodes go on without it. With `--wal-sync never` a node whose machine lost
    power can come back in this state.
  - **A node that has committed another log than its leader stops** as soon as the leader
    sends it an entry that differs from one it has committed, or that it has committed
    beyond the end of the leader's log:

    ```text
    shardcoredb: event loop failed: shard 0 cannot go on: member 3 leads term 5 and has another entry 41 (of term 5) than this member (of term 2), which has committed its log up to entry 60: the two have not been members of one group all the time. The server stops. Keep this data directory, and do not start the node again on it for now. One of the two nodes has lost a part of its log, and it may be the other one: ...
    ```

    The node that stops is not always the one that lost something: see
    [Two nodes that have committed different logs](#two-nodes-that-have-committed-different-logs).
  - **Never put a data directory back from a copy.** The check above needs a leader that
    remembers how far this node's log went. After a change of leader no node remembers,
    and an older copy of a directory is taken for the directory itself: the node rejoins
    with entries and votes missing, and nothing tells. Nor can the node know at its start,
    or between its start and the leader's first message, in which it may already have
    voted. A copy of a data directory is not a backup of a node; a backup of the data is
    what a client reads from the cluster.

### A node that starts on an empty directory

A node whose directory is empty may be new, or it may have been a member under the same
id and have lost its disk. The second has forgotten the entries it acknowledged and the
votes it gave, and the others count on both: with its vote, a node that lacks an answered
write can be elected, and the write is gone. Nothing in an empty directory tells the two
apart. The other nodes do:

- **A node that is started with `--cluster-state new` votes for nobody before its cluster is
  founded** ([above](#founding-a-cluster)), which takes every first node at the same time.
  Nodes that are founded already say so and take part in no second founding. Their list of
  the first nodes has another number for this node than the one it has just drawn, so the
  node knows that it has lost its disk:

  ```text
  shardcoredb: cluster 7 was founded before (mark 4410d9c1e07f2b68), and with this node: its data directory was lost. The node is a member that holds nothing. It gives no vote in a shard before it has caught up there
  ```

- **`--peers` has to name the nodes that the cluster began with**, in the same way as on the
  first start of this node, and not the members of today. A node that is told that its
  cluster was founded by others than it was started with takes nothing and stops:

  ```text
  shardcoredb: event loop failed: this node cannot be of cluster 7: node 2 is of a cluster that was founded by the nodes [1], and this node was started to found one with the nodes [5, 6]. The server stops. If --peers was wrong, empty the data directory and start the node again with the first nodes of the cluster as --peers; otherwise it is of another cluster
  ```

  Every node of a cluster with a mark can say who the first nodes were. In a cluster that
  was begun by an earlier version, a node that joined later cannot. A node that comes back
  and is told of its cluster by such a one goes by no list, and says so. It has no members
  (`cluster_nodes:0`) until the cluster names them, with the first change of the members in
  the log of each shard or with a snapshot, and has not caught up before. If it then meets
  a node that knows the first nodes, and they are others than its `--peers`, it stops with
  the message above. After a restart the list is not compared any more.
- **A node that holds nothing gives no vote in a shard before it has caught up there**,
  whether it came back like that or joined, and does not ask to be elected. `node.meta`
  names those shards before any of them runs, and that holds over restarts. A shard has
  caught up when its log holds everything up to a commit index that a leader sent it, at
  an entry of that leader's term: what the cluster had committed when that leader was
  elected is then in its log again. A snapshot that ends at such an entry does the same.

  ```text
  shardcoredb: shard 0 has caught up with the leader of its group: it holds what that leader has committed, and votes from here on
  ```

- **A leader that counts on what the node had acknowledged stops it**, as
  [above](#what-does-not-change).
- **A node that is started with `--cluster-state join` under an id that a member has as a
  voter stops**: it was a member before.

  ```text
  shardcoredb: event loop failed: shard 0 cannot go on: a member of the cluster has this node as a voter of the shard's group (after 0 changes of its members), and the node was started to join with an empty data directory: this member has lost entries that it had acknowledged. ...
  ```

- **Nodes with different marks take nothing from each other.** Two clusters that were given
  the same id by mistake stay apart, and say so once per node, with one exception: if a node
  of the other cluster has this node in its members, and this node does not have that one in
  its own, this node stops. That is what its own cluster looks like to a node that was
  founded a second time by mistake, and a healthy node is stopped by it as well when a stray
  node of another cluster with the same id counts it as a member. Started again, it goes on
  until it meets that node again; stop the stray node. Give every cluster an id of its own.

A node that was founded with its cluster, or has caught up, is an ordinary member, and
nothing of this concerns it again. While a member that came back empty has not caught up
it does not count for what the cluster can lose: before another voter is stopped or
removed, wait until it says `ready:1`.

**What stays open.**

- **A cluster that began with one node and has grown.** Its first node has nobody to ask
  when it is founded. If it loses its disk, the command it is started with every day does not
  take the empty directory. If `--cluster-state new` is in that command, with the `--peers` the
  node had at first, it founds a cluster of its own and answers writes, until it
  meets a node of the cluster it was a member of. Then it stops and says so. Nothing is
  merged: the writes it answered in between are in its directory only. The same goes for
  the first nodes of a larger cluster if *all* of them come back empty with `new` and none
  of them reaches a node that was added later, and for a node that comes back with a wrong
  `--peers` that names only itself, or only nodes that are empty as well, as long as it
  meets no other. This is the reason to have
  `--cluster-state new` in no start script.
- **A node that lost its disk together with a majority of the others.** An answered write is
  on a majority, and no rule brings it back when that is gone.
- **A leader of an earlier term that never counted on the node.** A node gives its vote in an
  election, loses its disk and is started again while the leader it elected cannot reach it.
  A leader of an earlier term, which has not heard of the election yet and has had no answer
  of this node in its own term, sends the node its log and counts what it answers. The two
  can form a majority that the node had already given to the other leader: two leaders answer
  writes, and those of one of them are lost.

  For the first shard this takes an old leader that was kept from running for longer than an
  election takes, since the others elect nobody while they hear from it. For the other shards
  it does not: the node that leads the first shard has their leadership moved to itself by
  an election that does not wait for the old leader to be silent. So it is enough that a node
  loses its disk and is started again within about one to two seconds of an election in which
  it voted, and that the new leader does not reach it in that time.

  It needs both a disk that is lost and a start at once. **A container whose data directory is
  not on a volume does just that with every restart**, see
  [below](#the-data-directory-has-to-outlive-the-process).
- **`--wal-sync never`**: all of this rests on what is synced. A node whose machine lost
  power may have neither its entries nor its vote.

### A data directory that has lost a part

The logs of all shards are looked for before any shard is opened, so that a node never runs
with some of its shards as if they were new. Whether a log and its snapshots fit together is
found when the shard is opened; the other shards of the node may take part with their own
whole logs for a moment before the node ends over that one.

| What is gone | What happens |
|---|---|
| Everything | Refused, unless the start is told that the node is new; see [A node that starts on an empty directory](#a-node-that-starts-on-an-empty-directory) |
| `node.meta`, with the shards still there | Refused, with `--cluster-state new` too |
| The directories of some shards, or of all | Refused; the message names each |
| All log files of a shard, or its newest ones | Refused |
| The newest log file, lost within a few ticks of 10 ms after it was begun | **Not noticed.** `node.meta` follows a moment behind |
| An older log file, with the newer ones there | Refused, if the log needs it: the files have to go on from each other, and from the snapshot |
| The end of the newest log file | **Not noticed, if its first record is left**: it looks like the end of a write that a crash interrupted. Cut back to its header the file is refused |
| The snapshot that the log goes on from | Refused when the shard is opened: `cannot open shard 0 from its log: /data/n3/shard-0: the log follows a snapshot at index 199, the snapshot loaded ends at 0. ...`. An older snapshot is taken if the log reaches back to it |
| The directory of a shard, with that of another shard or node in its place | Refused: every log file names its cluster, node and shard |
| `LOCK` | Nothing: it is made again |

If the files were only moved, put them back, all from this node and from the moment it
stopped. If they are gone, the node is lost as one without a disk is:
[replace it](#replacing-a-node).

Where the loss is not noticed, the node goes on as one that has lost entries it had
acknowledged and votes it gave. What then stops it is what it is told by its leader
([above](#what-does-not-change)), and that can be too late for a write that only it and a node
that is down had.

### Two nodes that have committed different logs

A node stops when its leader has another entry than it has committed itself. One of the two has
lost the end of its log before, unnoticed, and a majority was then made without what it had
held. There are two ways to get there:

- **The node that stops had lost it.** It led with its shorter log, alone or with a node that
  had the entries no more than it did, and then met the others.
- **The leader had lost it**, and was elected with the vote of a node that lagged behind. The
  node that stops is the healthy one, and its directory can hold the only copy of writes that
  were answered.

Nothing in the two logs says which it was. Until it is known:

1. Keep the data directories of all nodes of the cluster, and take a copy of that of the node
   that stopped. Do not start that node again, and do not remove it yet.
2. Keep clients from writing if the writes matter more than the service: every further one is
   added to a log that may be the wrong one.
3. Look for what can shorten a log, on both machines and before the term that the message
   names for the leader: a loss of power or a crash of the machine with `--wal-sync never`, a
   disk or a file system that reported errors or was repaired, and files that were removed or
   put back from a copy.
4. Read from the leader what clients know to have been answered before the node stopped. If
   something is missing that no one has overwritten or deleted, and that did not expire, the
   leader's log lacks it.

If the node that stopped had lost a part, [replace it](#replacing-a-node). Writes that it
answered while it led without the others are in its directory and not in the cluster, so keep
that until nobody misses them. If the leader had, do not remove the node that stopped: stop the
servers, and keep every directory as it is. No command of the server reads the writes out of a
directory on its own, or puts two logs together.

### The data directory has to outlive the process

`--data-dir` belongs on a disk that is still there when the process is started again: in a
container on a volume, in Kubernetes on a persistent volume of each node's own, and never on
the writable layer of a container that is replaced at a restart, on a tmpfs or on the local
disk of a machine that is given back. What looks like a harmless restart is a lost disk
otherwise. With the command of every day such a node is refused; with `--cluster-state new`
in its command it comes back empty every time, and each time it

- gives no vote and is not ready before it has been sent everything again, so that the cluster
  has one voter less to lose;
- is stopped by the leader that counted on it, until another leader is elected;
- may be in one of the cases above that stay open, where answered writes are lost.

A supervisor that starts a node again should therefore use the command without
`--cluster-state`, and a node whose directory is gone should be
[replaced](#replacing-a-node).

## Upgrading

A server reads the data directory of the version before it and brings it forward at its
first start. The version before does not read a directory that a newer server has
written (`/data/n1/node.meta has format version 4, this server reads the versions 1 to 3`), so
there is no way back, and nodes of two versions of the protocol between nodes refuse
each other:

```text
shardcoredb: shard 0: refused a connection with a node: the peer speaks protocol version 2, this server speaks version 3. Nodes that speak different versions of the peer protocol do not replicate with each other: run the same version of the server on every node
```

So a cluster is upgraded as a whole: stop every node, then start every node with the new
server, with the command it was always started with (no `--cluster-state`). Each node
has every write it had, writes `node.meta` anew in the version of the new server, and
reads its snapshots of the older format until the shards write new ones. A start that
is interrupted where `node.meta` is written anew leaves the old file, and the next start
goes on.

**A cluster of which fewer than a majority of the nodes ever started before the upgrade has
to be begun anew.** The nodes that had started are taken as founded; the others find that the
cluster exists, take themselves for nodes that lost their disks, and give no vote. So no leader
is ever elected, as there was none before the upgrade, and no write was ever taken: stop every
node, empty the data directory of each, and start all of them with `--cluster-state new`.

**Never empty a cluster that ever had a leader: it may hold writes.** If a majority of its
nodes had started before the upgrade, 2 of 3 for instance, it may have had one. Such a cluster
goes on with the nodes that had started, and the others catch up when they are started with
it.

A cluster that was begun by a server before the founding was recorded has no mark, and is
taken as founded. Its nodes go on among themselves and take in nodes that join, and a node
of it that comes back empty is told that the cluster exists. A node of a cluster with a
mark and one without refuse each other.

Nodes that are replaced one after the other also arrive: the first new node is refused
by the two old ones, which go on; once the second is new, the two new ones are the
majority and go on, with every write, and the last old one is refused, says `ready:0`
and knows no leader until it is replaced too. Clients see the change of leader that
this brings.

This is checked with the server before the members of a cluster could change (`node.meta`
of version 1, snapshots of format version 2, protocol version 1) against this one, by
[`docker/dev/upgrade-check.py`](testing.md#upgrade-check-against-the-version-before).

## Limits and what has not been verified

Limits:

- **Linux only, feature `replication`, off by default.**
- **One node is added, promoted or removed at a time**, by hand
  ([above](#changing-the-members)).
- **Strings only.** The commands on [collections](commands.md#collections) (hashes, sets, lists and sorted sets) and `TYPE` are
  answered with an error on every node, before anything reaches a log. A node refuses a
  snapshot file that holds a collection, with an error that says so.
- **Hot keys are off** with `--peers`.
- **A request longer than 4,128,768 bytes (about 3.9 MiB) is refused**, since a log entry
  has to fit into a message to another node:
  `-ERR the request is too long to be replicated: more than 4128768 bytes`. A `SET` of a
  4,128,000-byte value was taken; one of 4,200,000 bytes was not.
- **`--wal-sync interval:MS` is refused.**
- **The leader is named by id.** A client has to map ids to client addresses itself.
- **One node serves all clients**, reads included. The other nodes add no read capacity.
- **Commands across shards are not atomic** and are not read at one instant.
- **No authentication and no encryption between nodes**: a peer port accepts any
  connection that presents the cluster id and the settings. Keep the peer ports on a
  trusted network.
- **Replies are not held back for the rest of their pipeline**, and the first requests of
  a new connection are all taken before the size of their replies is known
  ([A single replicated node](configuration.md#a-single-replicated-node)).
- **Shutdown is not graceful**: a leader that is stopped does not hand over first; the
  others notice by its silence.

Not verified:

- **Power loss.** Every crash in the tests is a killed process, which keeps what the
  kernel holds. That an entry is on the disk when `--wal-sync always` says so, and what a
  node loses with `never`, are by construction (write, sync, then report) and by a
  simulation with simulated disks, not by cutting power.
- **Real disks.** Data directories were on the container's file system and on tmpfs. No
  figure says what a sync costs on a real disk: the
  [measurements of a cluster](benchmarks.md) had their data directories on tmpfs.
- **Long runs on x86-64.** The jobs of the pull requests that change the server run on
  x86-64: the server's tests with the feature, the suites against a single node, the client checks with three nodes, the
  simulation, and four runs of 15 seconds of the linearizability test. The campaigns, the
  long runs and the commands of this page ran on one arm64 machine, in one container.
- **Nodes on more than one host.** Everything ran over loopback: peer ports on an address
  that another machine reaches, and real network delay and loss between nodes, are
  untested.
- **A name server.** Host names in `--peers` and in `MEMBER ADD` are tested on real nodes,
  also names that come to point to another address of the same machine, but nearly all of
  them come from a file that the test changes. The resolver of the operating system was asked
  only for `localhost` and for names that do not exist, and a slow one is imitated by a delay
  ([Testing](testing.md)).
- **A cut network, for this page.** The runs here paused and ended processes. The
  [linearizability test](../linearizability/README.md) cuts the connections between three
  real nodes, among its other faults. Its last campaign, 330 runs of 60 seconds with
  none failed ([Testing](testing.md#what-the-campaigns-have-found)), was made before the
  members of a cluster could change; `make check-linux` runs four runs of 15 seconds of
  it at every change.
- **Changes of the members**: tested on three to seven real nodes on one machine, with
  the nodes ended at the places between the steps of a change; not on more than one
  machine, and not with more than one change asked for at the same moment by several
  clients over a long time. The linearizability test can change the members during a run
  (its `membership` mixes): against the server those have passed two campaigns of ten
  runs of 60 seconds per mix, 80 runs in all (see [testing.md](testing.md)).
- **Hot keys with `--peers`**: refused, so never run.
- **Different `--max-memory` on the nodes.** The warning and the `INFO` fields are tested
  on three nodes of which one has another limit; the rule (a node stores what the log
  says, beyond its limit) on a node restarted with half its limit, not on three nodes with
  three limits.
- **An older copy of a data directory after a change of leader**: not recognised, as said
  under [What does not change](#what-does-not-change).
- **A node that comes back empty under its id** loses no answered write in the tests on
  real nodes and in the simulation; the cases that stay open are under
  [A node that starts on an empty directory](#a-node-that-starts-on-an-empty-directory).
- **A lock on a network file system.**
- **Clocks that run at different speeds.** Clocks that are stepped by seconds, forwards
  and back, are a fault of the linearizability test (`clock-skew`); a clock that runs
  fast or slow is not.
- **Client libraries that do not follow the leader.** go-redis with the loop above is
  checked; redis-py, Jedis, Lettuce and the cluster clients are not, and none of them
  follows `-READONLY Node N` by itself.
- **Snapshots between nodes of more than about half a gigabyte**, and snapshots sent
  between hosts: two nodes sent a snapshot at once, a snapshot arriving while the node
  writes one of its own, and either end killed in the middle are tested on one machine
  over loopback (see [Testing](testing.md)).
- **More than three hours.** The longest runs of one cluster are two of three hours, of three
  nodes with two threads each under a light load: one without faults (2.0 million commands),
  and one (1.5 million) with 77 faults (nodes killed, stopped, caught up by a snapshot and
  replaced). Every reply was checked and the nodes were compared as it went. No acknowledged
  write was lost, and memory, open files and log files levelled off
  ([Testing](testing.md#a-long-run-of-one-cluster), also for why both runs were counted as
  failed then: for throughput and a line in a log, on a busy machine). Days, hours under a
  high load, and a quiet machine have not been run.
