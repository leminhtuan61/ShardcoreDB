# Linearizability test

A black-box test of the server's consistency. It starts the real server binary, lets
concurrent clients work on a few keys while faults are injected into the server process,
records when every command was sent and when its reply arrived, and then checks that the
recorded history is linearizable: that there is an order of the commands, consistent with
the times at which they ran, in which every reply is what a single-threaded key-value store
would have given.

The test program is written in Go. It tests one server, or a cluster of servers that reach
each other through the test program ([below](#clusters)), under one of four
[workloads](#workloads) and any mix of [faults](#faults). It also keeps one cluster under
load and faults for hours and checks it as it goes ([the long run](#the-long-run)).

```sh
make -C linearizability test             # the test program's own tests; needs Go only, any host
make -C linearizability run              # the default run (Linux, like the server)
make -C linearizability run-linux        # the default run in the development container
make -C linearizability campaign-linux   # many runs against a cluster, in the container
make -C linearizability soak-linux       # one cluster for hours, in the container
```

More options go through `RUN_ARGS`, or straight to `run.sh`; options after `--` are passed
to the server:

```sh
make -C linearizability run RUN_ARGS="-duration 5m -clients 16 -seed 42"
linearizability/run.sh -duration 1m -rate 0 -- --threads 1
SERVER_BIN=target/release/shardcoredb linearizability/run.sh
```

## What a run does

1. Starts the server on a free local port.
2. Runs the clients (`-clients`, default 8) for `-duration` (default 20 s). Every client
   has one connection and sends one command after the other, on a few keys (`-keys`,
   default 4); which commands, `-workload` says ([below](#workloads)). Values are integers,
   and every value written by `SET` or `MSET` is used once in a run. `-readers` adds clients
   that only read.
3. Meanwhile injects faults, one at a time: every `-fault-every` (default 2 s) on average,
   for `-fault-for` (default 1 s) on average. `-nemesis` chooses which ones.
4. Heals the last fault, checks that the server answers again within `-recovery` (default
   5 s), lets the clients run for another half second, stops them, and reads every key once
   more, which must succeed within `-recovery` as well.
5. Writes the history to `results/history.jsonl` (`-out` sets the directory) and checks it.

For a cluster the output also says how many snapshots the nodes wrote (each with its log
cut behind it), how many a node sent to another that was behind its log, and how many
were taken in, from the `raft_*` lines of `INFO replication`, asked twice a second.

| Exit status | Meaning |
|---|---|
| 0 | The history of every key is linearizable |
| 1 | It is not, or the servers did not serve clients in time after the last fault was healed, or a server ended that the test had not ended. For a violation, the output names the first operation of each bad key that no order explains, and `results/violation.html` shows the history up to it |
| 2 | The test could not do its work: bad options, the server did not start, no command was answered, or the checker did not finish within `-check-timeout` |
| 3 | The run says nothing: the servers did not serve in time, and the test program itself stood still for 2 s or more during the run (the machine slept, or the container was paused). A history that is not linearizable is status 1 whether or not anything stood still |

The first line of output has the seed (`-seed` sets it). The seed decides which commands
every client sends and which faults are injected for how long; how they interleave depends
on timing, so a run cannot be replayed exactly. The history file is the record of a run,
with every fault and what it hit, and can be checked again:

```sh
linearizability/results/harness -check linearizability/results/history.jsonl
```

## Workloads

| `-workload` | Commands | What is checked beyond the linearizability of every key |
|---|---|---|
| `register` | `GET`, `SET`, `SET NX`, `INCR`, `DEL`, each on one key | The default |
| `multikey` | `MGET`, `MSET` and `DEL` on two or three keys at once, and `GET` and `SET` on one. With a handful of keys (`-keys 6`) and more than one thread the keys of a command are on several shards | Every key of a command is checked on its own, with the times of the whole command: a cluster, and a server started with `--multi-key split`, promises that each key is linearizable, not that the keys of one command change together (that a server with `--multi-key atomic` keeps them together is checked by its own tests, `atomic.rs` and `ordering.rs`). A command that was refused with an error must have changed none of its keys |
| `counter` | `INCR` and `GET` | No acknowledged increment is lost and none counts twice: every number read is at least the number of increments acknowledged before the read was sent, and at most the number sent before it was answered; no two increments are answered with the same number |
| `expiry` | `SET` with a time to live of 0.1 to 1.5 s (`PX`), `SET` without, `GET`, `DEL` | A value with a time to live may go away by itself, and a value that was seen gone does not come back. It must be there until the time to live has passed since the write was sent, and gone once it has passed since the write was answered, both within `-clock-bound` (default 500 ms, plus twice `-clock-skew` when the `clock-skew` nemesis runs) |

A `DEL` of several keys answers with the number of keys it removed. All or none says it for
every key; a number in between is taken as "each key was removed, or was not there".

## Clusters

`-nodes N` with N above 1 starts N servers as one cluster:

```sh
linearizability/run.sh -nodes 3 -nemesis partition,kill,pause -duration 1m
```

`run.sh` builds the server with its `replication` feature when `-nodes` is given. The
election timeouts of the server's defaults are a second or more, so give the cluster time
to get going again: `-recovery 15s`.

- **Ports.** The ports of the nodes and of the test program are picked at random between
  10000 and 32000, below the range from which the system gives ports to outgoing
  connections: a node that was killed has to find its ports free when it starts again.
- **Starts.** A node that exits at once is started again, up to five times: the ports of
  a node that was killed can stay taken for a moment.
- **Nodes.** Every node is a process of its own, numbered from 1, with a directory
  `results/node-<id>/` that holds its log (`server.log`) and its data directory (`data/`,
  emptied at the start of a run and kept across restarts within it). A node is started with
  the arguments in `-node-args`, in which placeholders are filled in per node, followed by
  the options after `--`. The default is

  ```
  --port {port} --node-id {id} --peers {peers} --peer-listen {listen} --cluster-id {cluster} --data-dir {data} --threads {threads} --cluster-state {state}
  ```

  `{threads}` is `-node-threads` (default 2), `{cluster}` is `-cluster-id` (default 1),
  `{state}` is `new` at the first start of a node the cluster begins with, `join` at the
  first start of a node that is added later, and `existing` at every later start.
  `{peers}` lists every member as `<id>=127.0.0.1:<port>`, where the port is the first of a
  range of `-node-threads` consecutive ports, and `{listen}` is `127.0.0.1:<port>` with
  the first of the ports the node itself listens on for its peers.
- **Network.** Every node has one address for its peers in `{peers}`, the same on every
  node, and none of them is a port of a node: they are ports of the test program, which
  forwards every connection to the same port offset of the node, where the node listens
  because `--peer-listen` says so. The test program reads from the first 64 bytes of a
  connection, the handshake of the server's peer protocol, which node has dialled (the
  magic number, the version, and the node's number in bytes 32 to 40), and passes them
  on unchanged. A handshake with another magic number or version ends the run with
  status 2: the test could not tell whose connection it is.

  Every pair of nodes therefore talks through the test program, which can disturb each
  direction of each pair on its own, without root:

  | Action | Effect on the traffic from one node to another |
  |---|---|
  | cut | Held back: connections stay open and nothing arrives, as if every packet were lost. What was sent arrives when the link heals, as TCP would retransmit it. A connection attempt while either direction is cut hangs and has failed when the link heals |
  | drop | Broken: the connections between the two nodes are closed, what was in flight is lost, and new connections are closed at once |
  | delay | Everything arrives late by at least a given time |
  | heal | Ends all three |

- **Members.** With the `membership` nemesis ([below](#changing-the-members)) the nodes of
  the cluster change during a run. Clients, faults, the wait for the cluster to serve and
  the final reads go by the members of the moment; a node that was removed keeps its
  directory, and its number is not used again.
- **Clients.** One node serves clients at a time. A client starts at a random node; a node
  that answers `-READONLY` sends it on to the next one, and a node that answers `-TRYAGAIN`
  makes it wait and ask again. Both replies are definite: the command had no effect, the
  operation is recorded as failed, and after a wait that grows with every refusal in a row
  (10 ms to 200 ms) the client issues a new operation. A timeout or a closed connection
  leaves the outcome unknown, as for a single server, and the client moves on to the next
  node. A node closes the connection instead of answering when it cannot say what became
  of a write: one that is in its log when it loses touch with the majority, or one on
  several shards of which some did their part and others refused. Nothing is retried under
  the same operation. The history records the node every operation was sent to.
- **Readers.** A cluster run has 2 clients that only read, unless `-readers` says
  otherwise. A client that also writes leaves a node as soon as a write gets no answer; a
  reader stays for as long as its reads are answered, so a node that has lost touch with
  the others and still answers reads gets caught.
- **Progress.** Before the clients start, and again after the last fault is healed, the
  cluster must serve within `-recovery`: every node says `ready:1` in `INFO replication`
  (each of its shards knows a leader and holds what was committed when the node started),
  one node says that it serves every shard, and that node answers a read of every key. A
  server without the `ready` field is asked for the reads only, one node after the other.
  Clusters need longer than a single server to get going again; raise `-recovery` to what
  an election may take.
- **The leader.** The nemeses that aim at the leader ask every node for `INFO replication`
  and take the node that calls itself `master`, or else the one most nodes name as
  `leader_node_id`. If none is named, as during an election, a random node is taken, and
  the history says so.
- **Clocks.** Every node is started with `SHARDCOREDB_TEST_CLOCK_OFFSET_FILE` naming a file
  `server.log.clock-offset` in its directory. A server built with the `replication` feature
  adds the number of milliseconds in that file to its wall clock and reads the file again
  every 20 ms; it is there for this test and does nothing without the variable. Election
  and heartbeat timing use the monotonic clock and are not touched by it.

## Faults

| `-nemesis` | Fault |
|---|---|
| `pause` | `SIGSTOP`, then `SIGCONT`, of one node: it falls silent, connections stay open. The default |
| `pause-leader` | The same for the leader node, for the length of a fault plus `-election-timeout` (default 2 s): it wakes up as a leader that was replaced while it slept |
| `kill` | `SIGKILL` of one node, then a restart with the same ports and data directory |
| `kill-leader` | The same for the leader node |
| `kill-majority` | `SIGKILL` of a majority of the nodes at once (two of three), then a restart of all of them: for a while no node can serve, and afterwards everything that was acknowledged has to be there |
| `partition` | Links between nodes are cut in one of the four shapes below, picked at random |
| `partition-isolate` | One node cannot talk to any other |
| `partition-split` | Two groups that cannot talk to each other: a majority and a minority, or two halves if the number of nodes is even |
| `partition-bridge` | Two groups that cannot talk to each other, and one node that talks to both (3 nodes or more) |
| `partition-oneway` | An asymmetric partition. One node is cut off in one direction only: nothing it sends arrives, or nothing arrives at it |
| `partition-leader` | The leader node cannot talk to any other |
| `partition-flap` | A network that comes and goes: for three times the length of a fault, a partition of a random shape is cut, healed after a moment, and the next one cut a moment later. Half of the moments are 50 to 300 ms, half between 300 ms and `-election-timeout`: some partitions are over before a node acts on them, others end in the middle of an election. Every partition is a `step` of the fault in the history |
| `delay` | Slow links, each direction of each pair with its own latency and jitter, in one of three ways: every link by up to 200 ms with up to 100 ms of jitter; the links of one node by 100 to 600 ms with up to 300 ms of jitter; or one node heard late by one to two times `-election-timeout`, so that what it sent arrives when it is long out of date. The history has the figures of every link |
| `clock-skew` | The wall clock of one node (the leader node half of the time) is stepped to a random distance of up to `-clock-skew` (default 3 s) from the real time, forwards or backwards, and one time in four back to it. The step stays when the fault ends, so that clocks are apart while other faults change the leader, and a node keeps its offset across a restart. Only steps: a clock that runs fast or slow is not modelled |
| `restart-empty` | `SIGKILL` of one node, its data directory emptied, and a start as for a node that has run before (`--cluster-state existing`). The node has forgotten what it acknowledged and whom it voted for: the start must be refused, which the test takes from the process ending by itself within `-recovery`, and one of the other nodes must say within `-recovery` that it serves every shard. The fault ends with the directory put back and the node started on it. A node that stays up fails the run (3 nodes or more) |
| `restart-stale` | A node that does not lead is killed, its data directory copied, and the node started again. At the end of the fault it is killed once more and started on the copy: the leader counts on entries that the node no longer holds, and the node must stop by itself within `-recovery` when it hears from the leader. Clients go on meanwhile, so a read answered from the copy or a vote given from it shows in the history. Then the directory of the moment before is put back and the node started on it. The node is started on the copy only if one node has led every shard in the same terms since before the copy, and the node has executed entries beyond what it had committed half a second after it was ready again; otherwise the fault stays the kill and restart it began with. The history says which it was, how long the node took to stop, and the last line it wrote (3 nodes or more) |
| `membership` | The members of the cluster change, one step for every fault: a node is added, promoted, removed, or replaced after it lost its data ([below](#changing-the-members)) (3 nodes or more) |
| `none` | No faults |

All but `pause` and `kill` need a cluster. The two `restart-` faults read the shard lines
of `INFO replication` (`term`, `commit`, `applied`). Several can be given, separated by commas; one is
picked at random for every fault, and the node or the links it hits are picked at random
too. Every partition picks anew whether its links are cut (traffic held back) or dropped
(connections broken). The history records what every fault hit.

**The `kill` run against a single server is expected to fail.** The server keeps its data
in memory, so a restart brings it back empty and writes that it acknowledged are gone,
which is not linearizable. `make -C linearizability run-kill` shows it: the run ends with
status 1 and names the keys. The default run, with pauses only, must pass.

A nemesis is anything with `Inject` and `Heal` (`nemesis.go`). The kills and pauses act on
a `Node`, which is a child process (`node.go`); the partitions and `delay` act on the
`Network` between the nodes (`proxy.go`); `clock-skew` writes a node's offset file; the
`restart-` faults move a node's data directory aside and back; `membership` sends the
server's `MEMBER` commands and starts and ends nodes (`member.go`).

## Changing the members

The `membership` nemesis changes who the members of the cluster are while the clients
run, with the commands an operator has:

| Command | Reply |
|---|---|
| `MEMBER LIST` | Any node, from what it has applied: a line `epoch=5 highest_id=4 leader=2`, then one per member, `id=4 addr=127.0.0.1:7030 role=learner shards=2/2 connected=1 behind=0` |
| `MEMBER ADD id host:port` | `+OK` once the node is a learner in every shard |
| `MEMBER PROMOTE id` | `+OK` once the node is a voter in every shard; `-ERR ... is not caught up ...` while it is behind |
| `MEMBER REMOVE id` | `+OK` once the node is in no shard's table; `-ERR ... would leave N voters of which M answers ...` if the cluster could not go on; `-TRYAGAIN` from the leader that is to remove itself, which hands leadership over first |

A node that does not lead answers `-READONLY`, and `-TRYAGAIN` is also the answer while
another change is under way. A command that is sent again after it was done answers
`+OK`. A number is never used twice: a node that was removed stays removed, and a node
that comes back without its data comes back under a new number.

Every fault of the nemesis is one step, which follows from where the cluster stands and
from the seed:

| The cluster has | Step |
|---|---|
| a learner | It is promoted, once the leader lists it as a learner in every shard and connected; one time in eight it is removed instead |
| a voter more than at the start | A voter is removed: the leader one time in three, otherwise one that does not lead |
| a voter less than at the start | A node with the next number is added with `MEMBER ADD` and started on an empty directory with `--cluster-state join`; one time in four it is started first and added then |
| the voters of the start | One of: a node is added (30 in 100); a voter that does not lead is removed (20); the leader is removed (15); a voter loses its data (20): it is ended with `SIGKILL`, its data directory emptied, and the node removed, so that the steps above replace it under a new number; a removal is asked for that must be refused (7): with one of three voters ended for longer than `-election-timeout`, taking out another would leave two voters of which one answers; a node that was removed is started again (8), on its directory as it was left or, if that was emptied, with `--cluster-state join` under its old number |

So a run moves between one voter less and one voter more than it began with, and a
removal that the test expects to be done always leaves voters of which a majority runs.

One command in five goes to a node that does not lead first, and one in five is sent
once more after it was answered `+OK`, which must answer `+OK` again. When the run has
`kill`, `pause` or `partition` nemeses as well (`-nemesis membership,kill,partition`),
they take turns with the steps above, and one command in three is sent while a node,
the leader half of the time, is ended and started again, stopped for longer than
`-election-timeout`, or cut off from the others for that long. Such a command may get no
reply, or one of the refusals that pass (`-READONLY`, `-TRYAGAIN`, a learner that is not
caught up, voters of which too few answer at the moment): it is sent again, to the node
that leads then, until it is answered `+OK`, for up to `-recovery` after the other fault
has ended. Any other refusal fails the run, and so does `+OK` for the removal that had to
be refused.

What is checked beyond the history:

- **The members agree.** After the last fault, every member must list the same members
  with the same roles, each in every one of its shards, under the same epoch, and these
  must be the members that the acknowledged commands make. The test waits for that for
  up to `-recovery`.
- **A removed node does not serve.** From the first time its removal is sent, a node may
  end by itself, which is not counted as a server that ended. From the moment the removal
  is acknowledged, every node that was removed is asked for a read a few times a second
  until the end of the run. Any reply but an error to a command sent after that moment
  fails the run, whatever it says (`checks.go`); the reads are part of the history, so a
  value that is out of date fails the linearizability check as well. At the end a
  removed node has ended, or it runs and refuses.
- **The network is the test's.** Every node must list every member at the address the
  test handed out. A node that has another address for a member would reach it around
  the test program, and the run ends with status 2.

The output of a run says how many members were added, promoted and removed, how many
commands were sent again, and how many of the removed nodes had ended by themselves.
In the history a removal that was acknowledged is a `step` with the node in `removed`,
which is what `-check` goes by when it checks the file again.

## Campaigns

`campaign.sh` runs the test many times against a cluster of three nodes under one mix of
faults, with the threads per node and the workload changing from run to run, and keeps a
table:

```sh
linearizability/campaign.sh -mix kill-leader                       # 30 runs of 60 s
linearizability/campaign.sh -mix flap -runs 10 -duration 2m
linearizability/campaign.sh -mix delay,kill -threads 4 -workloads counter
linearizability/campaign.sh -mix all -runs 1 -first 7 -- -seed 42  # run 7 again with a seed
linearizability/campaign.sh -short                                 # 4 runs of 15 s, about 75 s
make -C linearizability campaign-linux CAMPAIGN_ARGS="-mix clock-skew"   # in the container
```

| `-mix` | Nemeses |
|---|---|
| `delay` | `delay` |
| `asymmetric` | `partition-oneway` |
| `leader-partition` | `partition-leader` |
| `flap` | `partition-flap` |
| `kill-leader` | `kill-leader` |
| `kill-majority` | `kill-majority` |
| `pause-leader` | `pause-leader` |
| `clock-skew` | `clock-skew`, `kill-leader`, `pause-leader`, `partition-leader` |
| `snapshot` | `kill`, `kill-leader`, `partition-isolate`, `partition-leader`, with faults of 2 s (`-fault-for 2s`) and every node started with `--raft-snapshot-bytes 16384`: every shard snapshots and cuts its log many times a second, so a node that was down or cut off is behind the logs of the others and has to be sent a snapshot |
| `lost-data` | `restart-empty`, `restart-stale` |
| `all` (the default) | every nemesis above but the single partition shapes and `membership` |
| `membership` | `membership` |
| `membership-kill` | `membership`, `kill`, `kill-leader` |
| `membership-partition` | `membership`, `partition`, `partition-leader` |
| `membership-snapshot` | `membership`, `kill`, `partition-isolate`, with faults of 2 s and `--raft-snapshot-bytes 16384`: the log of every shard is cut all the time, so a node that is added cannot be caught up from the logs and is sent a snapshot |

The four `membership` mixes are not part of `all` nor of the short campaign.

Any other value is taken as a list of nemeses. Run number *n* has the *n*-th of `-threads`
(default `1,2,4`) and the *n*-th of `-workloads` (default
`register,multikey,counter,expiry`), each list starting over at its end, so 12 runs cover
every pair. Every run uses 6 keys and `-recovery 20s`; options after `--` are added to
every run, and what follows a second `--` is added to the options of every node.

Every run gets a line in `results/campaign/<mix>/runs.tsv` (`-out` sets the directory): its
number, seed, threads, workload, result, counts of operations (among them those whose
connection the server closed), faults, snapshots, starts without data that were refused
and nodes that stopped on an older copy, members added, promoted and removed and removed
nodes that had ended by themselves, for how long the test program stood still, and for a failure the first thing the check reported. The directory of a run that
did not pass is kept next to the table as `run-<number>/`, with the history, the output of
the test and the logs of the nodes. The exit status is 0 if every run passed, 1 if a run
failed, 2 if a run could not do its work.

A run that ends with status 3 (see [above](#what-a-run-does)) gets a line with the result
`VOID`, is kept as `run-<number>-void-<attempt>/`, and is repeated with a new seed, up to
three times. A run that passed although the test program stood still counts as passed:
the order of the operations in the history does not depend on how long anything took.

Two options are for a machine that is shared: `-scratch DIR` lets the runs work in another
directory than the one the table is kept in, for instance on the container's own disk
instead of a directory mounted from the host, and `-hold FILE` starts no run while the file
exists.

`make check-linux` at the top of the repository ends with the short campaign, and the
workflow `Linearizability` runs it on every pull request that touches the server or the
test, in a job of its own.

## The long run

One cluster kept alive for hours, under a moderate load and with a fault now and then, and
checked the whole time. The campaigns are many clusters that live a minute; this is one
that goes through hours of writes, log cuts, snapshots, restarts and changes of its members.

```sh
linearizability/soak.sh 6h                      # three nodes, release build, six hours
linearizability/soak.sh 30m -soak-load 0.5      # options of the test program
linearizability/soak.sh 2h -- --threads 4       # options of the server after --
make -C linearizability soak-linux SOAK_ARGS=30m   # in the development container
```

It keeps no history of the whole run, so what it checks does not grow with the hours.

**The load.** Eight writers, each with keys of its own that no other client touches, and
one connection on which it sends one command at a time. A writer therefore knows what
each of its keys holds, and keeps of it only the number of the last write and the length of
the value; the value itself follows from the key, the number and the length. The commands
are `SET` (plain, `NX`, `XX` and with `PX`), `GET`, `DEL`, `INCR`, `DECR`, `INCRBY`,
`DECRBY`, `MSET`, `MGET` and `DEL` of several keys. Of eight keys six are plain values, one
is a counter and one has a time to live of 1 to 20 seconds. One value in twelve is large
(1 to 16 KiB), the others 12 to 250 bytes. The number of keys in use rises from a quarter
of `-soak-keys` (16000) to all of them and falls back, once every `-soak-period`. The
nodes run with `--max-memory` (14 MiB unless `SOAK_MAX_MEMORY` says otherwise), which the
keys reach near the top: a write that is refused with `-OOM` must leave the key as it was.

At the start the writers run with nothing in their way for 15 seconds; the run then asks
for a quarter of the commands per second that this gave (`-soak-load`), or for `-soak-rate`
commands per second. That is a quarter of what eight connections get out of the cluster,
not of what the machine can do.

**What a write without a reply does.** It may have been executed, or not, or be executed a
moment later. Its key is left alone and may hold what it held or what the write would have
left. When no fault has been under way for a while and the write is 12 seconds old, the
key is read, must hold one of the two, and is used again.

**The faults**, one at a time, on average every `-soak-fault-every` (2 minutes), in a
shuffled order in which every kind comes up:

| Fault | What happens |
|---|---|
| `kill`, `kill-leader` | A node that does not lead, or the leader, is killed and started again 1 to 8 seconds later |
| `pause`, `pause-leader` | The same with `SIGSTOP` and `SIGCONT`, for 3 to 10 seconds |
| `snapshot` | A node that does not lead is killed and kept away until the leader has written two more snapshots in every shard and cut its logs behind them, so that the node cannot be caught up from the log; the node says how many snapshots of another node it took in (`raft_loads_done`). `--raft-snapshot-bytes` is 2 MiB (`SOAK_SNAPSHOT_BYTES`) so that this takes a minute, not an hour. A run in which no node came back by a snapshot fails |
| `replace` | A node under a new number is added as a learner and started with `--cluster-state join`, promoted once the leader has it caught up, and an old voter, one time in three the leader, is removed and has to end by itself (`MEMBER ADD`, `PROMOTE`, `REMOVE`, sent as the [`membership` nemesis](#changing-the-members) sends them) |

After every fault the cluster has to serve again within `-recovery` (30 seconds). A probe
writes one key every 50 ms; the longest time in which none of its writes was answered is
recorded for every fault (`faults.tsv`), and for the time outside of the faults.

**What is checked, and when.**

- *With every reply:* a read gives what the last acknowledged write of the key left, a
  counter is where its increments put it, `NX` and `XX` write when they should and only
  then, a `DEL` removes as many keys as were there, a value with a time to live is there
  until 500 ms before its end and gone 500 ms after. The first reply that does not fit ends
  the run, with the servers as they are.
- *In windows of 15 seconds, one after the other:* a few clients of the linearizability
  test on three keys of the window's own, under the four [workloads](#workloads) in turn.
  The history of a window is checked and dropped. This catches what one writer per key
  cannot: a read that goes back, two clients that both got what only one can have.
- *About every `-soak-check-every` (5 minutes), with the load standing still:* every key
  any writer ever used is read; `DBSIZE` must lie between the fewest and the most keys that
  the acknowledged writes leave (keys that have just run out and writes without a reply
  make the two differ); and every node must have executed the same log entries in every
  shard (`INFO replication`) and hold the same number of keys in every shard
  (`DEBUG KEYS`). That number includes keys that have run out and are not removed yet,
  which every node does in its own time, so the nodes are asked until they agree, for 35
  seconds at most. A node that does not lead answers no reads, so its values are read when
  it leads: the leader is stopped until another node leads, every key is read from that
  node, and the leader is continued.
- *At the end:* the same, after every write without a reply is decided, and the leader is
  stopped and continued until every node has led and has been read in full; then the
  members must agree on who they are.
- *Every 30 seconds* a line per node goes to `samples.tsv`: resident memory, open files
  and threads (from `/proc`), the bytes and the number of its log files and snapshot
  files, `used_memory`, the part of the resident memory that is not a mapped file,
  connections, whether the node leads, and its snapshots written, sent and taken in; and
  a line to `load.tsv`: commands answered, refused and without a reply, commands per
  second, the median, 99th percentile and highest latency of the interval, and what it
  ran under: the load average, how long a write of 4 KiB with an fsync to the same disk
  took without a server (median and 99th percentile, tried every 200 ms), and the keys
  in use. At the end each figure is judged by its trend, not by its maximum: the time
  after the warm-up (a sixth of the run, 5 to 30 minutes) is cut in three, and a figure
  has grown if the median of the last third lies above that of the first by more than a
  part of it and a fixed allowance (25% and 24 MiB for resident memory, 25% and 16 open
  files, one thread, 50% and 64 MiB for the log files) and the line through all samples
  (the median of the slopes between any two) rises by more than that too. Of several
  nodes the highest counts.
- *Throughput and latency* follow what else the machine and its disk do, so a change alone
  is no failure. If throughput fell by more than a fifth from the first third to the last,
  or the 99th percentile of the latency rose to more than twice the first third and 5 ms
  (intervals that a fault, a check or a stall touched are left out), a new cluster with the
  same options is started beside the old one when the time of the run is over. It is filled
  for two minutes; then the two take the same load in turns of 30 seconds, one standing
  still while the other works, until there are 11 pairs of turns. The run fails if in the
  middle pair the old cluster has a 99th percentile of more than one and a half times that
  of the new one and 5 ms more, or less than two thirds of its throughput. It also fails
  if there are fewer than five pairs, as the change is then not explained. This takes about
  15 minutes and happens only after such a change, or always with `-soak-compare`.
- *Every line of every server's log* must be one of those a healthy node writes under
  these faults (`soakExpected` in `soak_sample.go`). A line that is cut, by a kill in the
  middle of it or by the line a server writes to its standard output, is put together again
  and counted. A leader that gives up because it did not hear from a majority in time
  writes a line too; it is no failure, as a machine with too much to do is enough for it,
  and the summary says how often it happened.

A failure is printed when it is found (`FAIL (time): ...`), and again in the summary. The
exit status is 0 if nothing was found, 1 if something was, 2 if the run itself went wrong.

**A machine that stands still.** When the machine or the container is stopped as a whole,
the test program is stopped with the servers. It notices, as a run of the linearizability
test does, by a clock that it looks at every 50 ms: two seconds or more away is a stall.
Every stall is a line of `events.log`; no time limit counts the time of a stall, the length
of the run is counted without it, and the interval of the load it fell into is left out of
the verdicts. A machine that sleeps stops its programs without their noticing, and its wall
clock jumps when it wakes. Keys run out by that clock, on the servers and in what the
writers expect; the jump is a line of `events.log`, and the window of the linearizability
test it fell into gets no verdict.

**The files** of a run are in `results/soak-<date>-<time>/` (`SOAK_OUT`):

| File | What it holds |
|---|---|
| `events.log` | Every fault, check, stall and failure with its time; also printed as the run goes |
| `summary.txt` | The verdicts at the end |
| `samples.tsv`, `load.tsv`, `faults.tsv` | The samples of the nodes, the load per interval, and every fault with the time until the cluster served again and the longest time without an answered write |
| `fresh.tsv`, `fresh/` | Only after a comparison with a new cluster: the turns of both, and the files of the new one |
| `window-<n>.jsonl` | The history of a window that is not linearizable; `-check` reads it |
| `node-<id>/` | The log and the data directory of every node |

## How outcomes are recorded and checked

Every operation ends in one of three ways:

- **ok**: the server answered. The reply is checked.
- **fail**: the server answered with an error reply, among them `-READONLY` and
  `-TRYAGAIN` from a node of a cluster. The command had no effect and is left out of the
  check.
- **unknown**: no reply arrived, because of a timeout (`-op-timeout`, default 1 s), or
  because the connection was closed or broke. The summary of a run says how many of them
  had their connection closed by the server. The command may have been executed, may be executed later (a paused
  server executes what it had already received when it continues), or never. The checker
  accepts any of these: the operation may take effect at any point after it was sent, or
  not at all. The client closes its connection and goes on under a new client number.

A client never sends a command without an open connection, and a command is written once
and never retried. Failed connection attempts are counted in the summary and are not part
of the history.

The model is a register per key that is absent or holds a string (`model.go`). Keys are
independent, so each key's history is checked on its own, which keeps long runs checkable.
A command on several keys is split into one operation per key.

Two checkers know the model:

- **The verdict** comes from a checker of this test (`frontier.go`). It walks the history
  once in the order of time and keeps every situation the server can be in at that moment:
  the state of the key, and which of the operations in flight and of those without a reply
  have taken effect. When a reply arrives, the situations are extended to those in which
  that operation has taken effect with that reply; if none is left, the history is not
  linearizable, and the output names that operation and what the key can have held before
  it. Of two situations that differ only in how many operations without a reply they have
  used up, the one that used fewer can do everything the other can, and the other is
  dropped; and operations without a reply that are alike (two `INCR`s, two `DEL`s, two
  `SET`s whose values no read returned) are let take effect in the order they were sent
  only. That keeps the check within seconds and megabytes for a history with hundreds of
  operations without a reply, linearizable or not.
- **[Porcupine](https://github.com/anishathalye/porcupine)** draws the view of a violation,
  from the history of the first bad key up to the operation that cannot be explained (for
  up to 6000 operations; its search outgrows the machine's memory on long histories that
  are not linearizable and have many operations without a reply). The tests compare the two
  checkers on thousands of random histories.

Before the search, two checks that need none say what they find in the words of the
workload (`checks.go`): the bounds of the counters, and values of refused writes that a read
returned.

A command that was answered with an error must have had no effect, on one key or on
several, and there is no option that allows otherwise.

When a history is not linearizable, it is checked again under a weaker rule, and the
output says if that accepts it: that a key with a time to live may go away at any time.

## Tests

`make -C linearizability test` takes about five minutes and needs neither the server nor
Linux.

- **The checker** (`model_test.go`, `checks_test.go`) is fed histories written by hand,
  among them ones that are not linearizable (a stale read, an acknowledged write that is
  lost, two increments that return the same number, one stale key of an `MGET`, a refused
  `MSET` that wrote one of its keys, a counter that lost or doubled an increment, a value
  that outlives its time to live, goes away long before it, or comes back), and must reject
  those. Sixty operations without a reply on one key are checked in a moment.
- **The two checkers** (`frontier_test.go`) agree on 4000 histories made up at random, of
  which about two in five are not linearizable.
- **The network** (`proxy_test.go`): every port leads to the right node; a cut holds
  traffic back in its direction only and delivers it after the heal; a drop closes
  connections and refuses new ones; a delay holds every byte for its time, and jitter makes
  the times differ; the node that dials is read from the handshake, and a handshake of
  another version makes the network unusable.
- **Cluster runs** (`cluster_test.go`) go against a stand-in for the replicated server
  (`fake_test.go`), which the test binary runs as real processes: it takes the options
  above, answers `-READONLY` and `-TRYAGAIN` like a node that is not the leader, and
  replicates a register over the network with a much reduced Raft that keeps its term, vote
  and state in the data directory.
  - With its safeguards in place it must pass whole runs under each partition shape, under
    the leader cut off, flapping partitions, `delay`, `kill` and `pause`, the leader and a
    majority killed, the leader paused, and under all of them together, with the
    `register`, `multikey` and `counter` workloads. It has no times to live, so `expiry`
    and what `clock-skew` does to it run against the real server only.
  - It refuses a start on an emptied data directory as the server does, so `restart-empty`
    runs against it in full. It does not say how far its log goes: `restart-stale` is a
    kill, a copy and a restart against it, and the conditions under which a node is
    started on the copy are tested on their own (`nemesis_test.go`).
  - It has two deliberately unsafe modes: acknowledging a write before a majority has it,
    and answering a read without checking that the node is still the leader. For each, a
    fixed sequence of steps (cut the leader off, write, wait for a new leader, read)
    produces a history that the checker must reject, and the same steps against the safe
    stand-in produce one that it must accept. The steps wait for what they need: the write
    that the new leader is to have is read back before the leader is cut off, since the
    reply to it does not say that another node has it. Only an election that the steps did
    not ask for spoils them, and they are then played again.
- **Changes of the members** (`member_test.go`). The stand-in has the `MEMBER` commands:
  its table of members is part of the state it replicates, one member changes at a time,
  a learner neither votes nor counts, a node started with `--cluster-state join` takes
  the table it is sent, and a node that was removed ends when it is told.
  - A fixed sequence of commands gets every reply and refusal of the table above from it,
    in the server's words.
  - With its safeguards in place it must pass whole runs under `membership` alone and
    together with `kill`, `partition` and `pause`.
  - It has two more unsafe modes. A node that was removed goes on and answers reads, and
    a leader removes itself without handing over: the read from the removed leader after
    a write to its successor must be rejected, by the linearizability check and by the
    check for replies of removed nodes. And nodes that keep the members they started
    with: the comparison of the members after a node was added must fail. The same steps
    against the safe stand-in pass.
  - The stand-in's log is its whole state, so it has no snapshots and no learner that is
    far behind: `membership-snapshot` says something against the real server only.

- **The long run** (`soak_test.go`) runs for a few seconds against a stand-in of three
  nodes inside the test, and must pass when the stand-in does everything right. It must
  fail when the stand-in is told to do wrong: to answer a `SET`, an `INCRBY` or a `DEL` and
  not execute it (one in forty); to leave a write out on one node, which the next pause of
  the load finds as a shard with another number of keys, or, where only writes that replace
  a value are left out and the numbers stay equal, as a value that is not the acknowledged
  one when that node leads; and when the resident memory of
  the nodes grows with every sample, while the same run with memory that stays level at a
  higher figure passes. The verdict on a series is tried on a level, noise, a rise that
  ends in the warm-up, a pattern that repeats, a node that starts low now and then (all
  bounded) and on a leak, a leak under a pattern and steps upward (all grown). The lines of
  a log are tried on what a node writes, on cut lines, on unknown messages and on a panic.

## The history file

One JSON object per line, ordered by time. Times are nanoseconds since the start of the
run on the test program's monotonic clock.

```json
{"type":"run","seed":42,"workload":"multikey","clients":8,"readers":2,"keys":6,"nodes":3,"node_threads":2,"nemeses":["kill-leader"],"clock_bound_ms":500,"server":"target/release/shardcoredb"}
{"type":"op","client":3,"node":1,"op":"set","key":"key:2","arg":"1000017","call_ns":334500,"return_ns":585375,"outcome":"ok","reply":"+OK"}
{"type":"op","client":4,"node":1,"op":"mset","keys":["key:0","key:3"],"args":["1000018","1000019"],"call_ns":401200,"return_ns":702100,"outcome":"ok","reply":"+OK"}
{"type":"op","client":4,"node":1,"op":"mget","keys":["key:3","key:1"],"call_ns":803000,"return_ns":991000,"outcome":"ok","reply":"*$1000019 nil"}
{"type":"fault","nemesis":"kill-leader","action":"inject","detail":"node 1 (the leader)","at_ns":1437721333}
{"type":"op","client":5,"node":1,"op":"incr","key":"key:0","call_ns":2785001291,"return_ns":3786323000,"outcome":"unknown","error":"i/o timeout"}
```

`op` is `get`, `set`, `setnx`, `setpx` (with `ttl_ms`), `incr`, `del`, `mget`, `mset` or
`mdel` (a `DEL` of several keys). `node` is the node the command was sent to, which is the
one that answered if there is a reply. A fault has an `inject` and a `heal`, and a `step`
for what it does in between: every partition of `partition-flap`, what became of the
node that `restart-stale` started on the copy, and a removal of a member that was
acknowledged, which has the node's number in `removed`. The `inject` of `membership`
says which commands were sent to which nodes and what each of them answered. A `step` of the nemesis `stall` is not a
fault of the test: it says that the test program itself stood still for that long.

Replies are written as `nil` (no value), `$text` (a value), `+text` (a status), `:number`
(an integer), `-text` (an error) or `*` followed by the elements of an array, separated by
blanks.

## Limits

- Against the real server the cluster mode has run with three nodes of one, two and four
  threads each, on one machine over loopback. With the server's default a shard snapshots
  after 64 MiB of log, which a run of a minute does not write: only the `snapshot` mix has
  nodes caught up by a snapshot instead of the logs of the others.
- One fault at a time, except that a stepped clock stays stepped, and that a command of
  `membership` can be under way while a node is ended, stopped or cut off.
- Against the real server the `membership` mixes have passed two campaigns of ten runs
  of 60 seconds per mix with a release build, 80 runs in all, on one machine (see
  `docs/testing.md`). One
  member changes at a time, a cluster of three moves between two and four voters, and at
  most one node is a learner. Whether a removed node voted or was counted after its
  removal is not observed directly, only through the history.
- `restart-stale` starts a node on the copy only under the leader that it had acknowledged
  later entries to. After a change of leader no node remembers how far the log of another
  went, an older copy is taken for the directory itself, and the server's documentation
  says never to put a data directory back from a copy; that case is not injected. Whether
  the node voted before it stopped is not observed directly, only through the history.
- `clock-skew` steps clocks; it does not make one run fast or slow. The bound that the
  `expiry` workload allows around the end of a time to live grows with the skew (twice the
  skew, plus 500 ms), so under `clock-skew` the workload shows that a value seen gone stays
  gone and that the end of a time to live is off by no more than the clocks are, not that
  it is exact.
- A random run finds a fault only if the fault's moment comes up. In a handful of runs of
  8 seconds against the unsafe stand-ins, with one node isolated or paused at a time, the
  stale reads were found in every run and the early acknowledgements in some. Longer runs,
  and more of them, raise the odds.
- The keys of a command on several keys are checked one by one; that they change together
  is not promised and not checked.
- A pass says that no violation was observed in this run, not that there is none.
- The long run reads the values of a node only while it leads, which a node does when the
  check that follows makes it the leader: one node besides the leader in a check during
  the run, every node at the end. Between those the nodes that do not lead are compared by
  how far they have executed their logs and by the number of keys in every shard. A key
  with a time to live that is missing on one node and runs out before the node is read is
  not seen.
- The long run has no faults of the network and no stepped clocks; those are the
  campaigns'. Its nodes are on one machine. The allowances of its verdicts on trends are a
  judgment: growth below them passes.
