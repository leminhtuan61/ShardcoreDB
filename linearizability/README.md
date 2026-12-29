# Linearizability test

A black-box test of the server's consistency. It starts the real server binary, lets
concurrent clients work on a few keys while faults are injected into the server process,
records when every command was sent and when its reply arrived, and then checks that the
recorded history is linearizable: that there is an order of the commands, consistent with
the times at which they ran, in which every reply is what a single-threaded key-value store
would have given.

The test program is written in Go and checks histories with
[Porcupine](https://github.com/anishathalye/porcupine). It tests one server, or a cluster of
servers that reach each other through the test program ([below](#clusters)).

```sh
make -C linearizability test         # the test program's own tests; needs Go only, any host
make -C linearizability run          # the default run (Linux, like the server)
make -C linearizability run-linux    # the default run in the development container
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
   has one connection and sends one command after the other: `GET`, `SET`, `SET NX`,
   `INCR` or `DEL` on one of a few keys (`-keys`, default 4). Values are integers, and
   every value written by `SET` is used once in a run. `-readers` adds clients that only
   read.
3. Meanwhile injects faults, one at a time: every `-fault-every` (default 2 s) on average,
   for `-fault-for` (default 1 s) on average. `-nemesis` chooses which ones.
4. Heals the last fault, checks that the server answers again within `-recovery` (default
   5 s), lets the clients run for another half second, stops them, and reads every key once
   more, which must succeed within `-recovery` as well.
5. Writes the history to `results/history.jsonl` (`-out` sets the directory) and checks it.

| Exit status | Meaning |
|---|---|
| 0 | The history of every key is linearizable |
| 1 | It is not, or the servers did not serve clients in time after the last fault was healed. For a violation, `results/violation.html` shows the history and how far the checker got |
| 2 | The test could not do its work: bad options, the server did not start, no command was answered, or the checker did not finish within `-check-timeout` |

The first line of output has the seed (`-seed` sets it). The seed decides which commands
every client sends and which faults are injected for how long; how they interleave depends
on timing, so a run cannot be replayed exactly. The history file is the record of a run,
and can be checked again:

```sh
linearizability/results/harness -check linearizability/results/history.jsonl
```

## Clusters

`-nodes N` with N above 1 starts N servers as one cluster:

```sh
linearizability/run.sh -nodes 3 -nemesis partition,kill,pause -duration 1m
```

`run.sh` builds the server with its `replication` feature when `-nodes` is given. The
election timeouts of the server's defaults are a second or more, so give the cluster time
to get going again: `-recovery 15s`.

- **Nodes.** Every node is a process of its own, numbered from 1, with a directory
  `results/node-<id>/` that holds its log (`server.log`) and its data directory (`data/`,
  emptied at the start of a run and kept across restarts within it). A node is started with
  the arguments in `-node-args`, in which placeholders are filled in per node, followed by
  the options after `--`. The default is

  ```
  --port {port} --node-id {id} --peers {peers} --cluster-id {cluster} --data-dir {data} --threads {threads} --cluster-state {state}
  ```

  `{threads}` is `-node-threads` (default 2), `{cluster}` is `-cluster-id` (default 1),
  `{state}` is `new` at a node's first start and `existing` at every later one, and
  `{peers}` lists every node as `<id>=127.0.0.1:<port>`, where the port is the first of a
  range of `-node-threads` consecutive ports.
- **Network.** In a node's `{peers}`, only its own entry is its real peer port. The entries
  of the others are ports of the test program, which forwards every connection to the same
  port offset of the real node. Every pair of nodes therefore talks through the test
  program, which can disturb each direction of each pair on its own, without root:

  | Action | Effect on the traffic from one node to another |
  |---|---|
  | cut | Held back: connections stay open and nothing arrives, as if every packet were lost. What was sent arrives when the link heals, as TCP would retransmit it. A connection attempt while either direction is cut hangs and has failed when the link heals |
  | drop | Broken: the connections between the two nodes are closed, what was in flight is lost, and new connections are closed at once |
  | delay | Everything arrives late by at least a given time |
  | heal | Ends all three |

- **Clients.** One node serves clients at a time. A client starts at a random node; a node
  that answers `-READONLY` sends it on to the next one, and a node that answers `-TRYAGAIN`
  makes it wait and ask again. Both replies are definite: the command had no effect, the
  operation is recorded as failed, and after a wait that grows with every refusal in a row
  (10 ms to 200 ms) the client issues a new operation. A timeout or a broken connection
  leaves the outcome unknown, as for a single server, and the client moves on to the next
  node. Nothing is retried under the same operation. The history records the node every
  operation was sent to.
- **Readers.** A cluster run has 2 clients that only read, unless `-readers` says
  otherwise. A client that also writes leaves a node as soon as a write gets no answer; a
  reader stays for as long as its reads are answered, so a node that has lost touch with
  the others and still answers reads gets caught.
- **Progress.** Before the clients start, and again after the last fault is healed, some
  node must answer a read of every key within `-recovery`. Clusters need longer than a
  single server to get going again; raise `-recovery` to what an election may take.

## Faults

| `-nemesis` | Fault | Status |
|---|---|---|
| `pause` | `SIGSTOP`, then `SIGCONT`, of one node: it falls silent, connections stay open | Implemented; the default |
| `kill` | `SIGKILL` of one node, then a restart with the same ports and data directory | Implemented; not part of the default run |
| `partition` | Links between nodes are cut in one of the four shapes below, picked at random | Implemented; clusters only |
| `partition-isolate` | One node cannot talk to any other | Implemented; clusters only |
| `partition-split` | Two groups that cannot talk to each other: a majority and a minority, or two halves if the number of nodes is even | Implemented; clusters only |
| `partition-bridge` | Two groups that cannot talk to each other, and one node that talks to both | Implemented; 3 nodes or more |
| `partition-oneway` | One node is cut off in one direction: nothing it sends arrives, or nothing arrives at it | Implemented; clusters only |
| `delay` | Every link becomes slow, each by its own amount of up to 200 ms | Implemented; clusters only |
| `clock-skew` | Steps and drift of a node's wall clock | Not implemented: a placeholder that is refused |
| `none` | No faults | |

Several can be given, separated by commas; one is picked at random for every fault, and
the node or the links it hits are picked at random too. Every partition picks anew whether
its links are cut (traffic held back) or dropped (connections broken). The history records
what every fault hit.

**The `kill` run against a single server is expected to fail.** The server keeps its data
in memory, so a restart brings it back empty and writes that it acknowledged are gone,
which is not linearizable. `make -C linearizability run-kill` shows it: the run ends with
status 1 and names the keys. The default run, with pauses only, must pass.

**What `clock-skew` would take.** The nodes are processes on the machine the test program
runs on and share its clock, which the test program must not move: its own timestamps come
from it, and moving it needs root. Each node needs a clock of its own, in one of these ways:

- Start every node under a shim that fakes time, such as libfaketime through `LD_PRELOAD`,
  whose offset can be changed while the process runs. It does not reach a statically linked
  server or one that reads the clock without going through libc.
- Run every node in a virtual machine or a container with its own clock. A container's time
  namespace offsets only the monotonic and boot clocks, not the wall clock, so a container
  alone is not enough.
- Give the server a test-only option that adds an offset to the wall time it reads, and a
  way to change the offset while it runs.

A nemesis is anything with `Inject` and `Heal` (`nemesis.go`). `kill` and `pause` act on a
`Node`, which is a child process (`node.go`); the partitions and `delay` act on the
`Network` between the nodes (`proxy.go`).

## How outcomes are recorded and checked

Every operation ends in one of three ways:

- **ok**: the server answered. The reply is checked.
- **fail**: the server answered with an error reply, among them `-READONLY` and
  `-TRYAGAIN` from a node of a cluster. The command had no effect and is left out of the
  check.
- **unknown**: no reply arrived, because of a timeout (`-op-timeout`, default 1 s) or a
  connection error. The command may have been executed, may be executed later (a paused
  server executes what it had already received when it continues), or never. The checker
  accepts any of these: the operation may take effect at any point after it was sent, or
  not at all. The client closes its connection and goes on under a new client number.

A client never sends a command without an open connection, and a command is written once
and never retried. Failed connection attempts are counted in the summary and are not part
of the history.

The model is a register per key that is absent or holds a string (`model.go`). Keys are
independent, so each key's history is checked on its own, which keeps long runs checkable.

## Tests

`make -C linearizability test` takes about a minute and a half and needs neither the
server nor Linux.

- **The checker** (`model_test.go`) is fed histories written by hand, among them ones that
  are not linearizable (a stale read, an acknowledged write that is lost, two increments
  that return the same number), and must reject those.
- **The network** (`proxy_test.go`): every port leads to the right node; a cut holds
  traffic back in its direction only and delivers it after the heal; a drop closes
  connections and refuses new ones; a delay holds every byte for its time.
- **Cluster runs** (`cluster_test.go`) go against a stand-in for the replicated server
  (`fake_test.go`), which the test binary runs as real processes: it takes the options
  above, answers `-READONLY` and `-TRYAGAIN` like a node that is not the leader, and
  replicates a register over the network with a much reduced Raft that keeps its term, vote
  and state in the data directory.
  - With its safeguards in place it must pass whole runs under each partition shape, under
    `delay`, under `kill` and `pause`, and under all of them together.
  - It has two deliberately unsafe modes: acknowledging a write before a majority has it,
    and answering a read without checking that the node is still the leader. For each, a
    fixed sequence of steps (cut the leader off, write, wait for a new leader, read)
    produces a history that the checker must reject, and the same steps against the safe
    stand-in produce one that it must accept.

## The history file

One JSON object per line, ordered by time. Times are nanoseconds since the start of the
run on the test program's monotonic clock.

```json
{"type":"run","seed":42,"clients":8,"readers":0,"keys":4,"nodes":1,"nemeses":["pause"],"server":"target/release/shardcoredb"}
{"type":"op","client":3,"node":1,"op":"set","key":"key:2","arg":"1000017","call_ns":334500,"return_ns":585375,"outcome":"ok","reply":"+OK"}
{"type":"fault","nemesis":"pause","action":"inject","detail":"node 1","at_ns":1437721333}
{"type":"op","client":5,"node":1,"op":"incr","key":"key:0","call_ns":2785001291,"return_ns":3786323000,"outcome":"unknown","error":"i/o timeout"}
```

`node` is the node the command was sent to, which is the one that answered if there is a
reply.

Replies are written as `nil` (no value), `$text` (a value), `+text` (a status), `:number`
(an integer) or `-text` (an error).

## Limits

- Against the real server the cluster mode has run with three nodes of two threads each.
  The server takes no snapshots yet, so a node that is killed always catches up from the
  logs of the others, and the commands of the test set no deadlines, so expiry is not
  exercised.
- One fault at a time, and `kill` and `pause` hit one node at a time, so a majority is
  never down at once.
- A random run finds a fault only if the fault's moment comes up. In a handful of runs of
  8 seconds against the unsafe stand-ins, with one node isolated or paused at a time, the
  stale reads were found in every run and the early acknowledgements in some. Longer runs,
  and more of them, raise the odds.
- No commands with time limits: the model has no notion of time.
- A pass says that no violation was observed in this run, not that there is none.
