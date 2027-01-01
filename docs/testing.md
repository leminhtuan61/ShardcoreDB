# Building and testing

Requires a recent stable Rust toolchain, and a C++ compiler and `make`.

```sh
cargo build --workspace
make check         # cargo fmt --check, cargo clippy -D warnings, cargo test
```

The C++ compiler and `make` are for the replication crate (`crates/replication`) only: the
Raft library it uses generates code from a Protocol Buffers file, and its build compiles the
Protocol Buffers compiler (`protoc`) from source for that. This happens once per build
directory and takes a minute or more. A `protoc` of version 3.1 or later on the `PATH`, or
named by the `PROTOC` environment variable, is used to generate the code if there is one;
none has to be installed, and the compiler is built from source either way. Xcode's command
line tools on macOS and `build-essential` on Debian and Ubuntu have what is needed; the
development container and the CI runners do too. The server alone
(`cargo build -p shardcoredb`) needs none of this.

The server uses the replication crate only with its cargo feature `replication`, which is off
by default. `make check` lints the server and runs its tests a second time with the feature
on; as built by default, the suites `server`, `multicore`, `backpressure`, `hotkeys` and `turns`
also run against a server that splits commands on keys of several shards
(`SHARDCOREDB_TEST_MULTI_KEY=split` starts it with `--multi-key split`). The tests of the log files of a replicated shard (`crates/shardcoredb/src/walfile.rs`) are
among them and need Linux. With the feature, the suites that start the server (`server`,
`multicore`, `backpressure`, `hotkeys`, `turns`) then run a third time against a single replicated
node (`SHARDCOREDB_TEST_REPLICATED=1`; see `crates/shardcoredb/tests/common/process.rs`),
and `make check-linux` runs the redis-cli and go-redis checks against one as well. These
parts are the targets `check-feature`, `check-node` and `check-clients` of the Makefile, and
the workflow `Replication` runs each as a job of its own. The run with commands
split between shards is the target `check-split`, and a job of the workflow `Server`.
`crates/shardcoredb/tests/replicated_node.rs` holds the tests of what such a node promises
across a restart: acknowledged writes survive `SIGKILL` under load, a log cut at any byte of
its last record loses that record only, a log damaged in a part that had been synced is
refused with the file and the offset, a log that cannot be written stops the server, and
a data directory of other settings is refused.
`crates/shardcoredb/tests/replicated_snapshots.rs` holds those of its snapshots: a write
load of a hundred segments keeps the log files and the resident memory bounded; a server
that ends in the middle of a snapshot, between the rename of the file and the sync of its
directory, or at any file operation of cutting the log and removing its old files has
every acknowledged write after a restart and goes on from there; a restart executes the
log behind the last snapshot and no more; a snapshot under load does not stop the thread
(the longest iteration of its loop is measured), also when it has more to write than the
disk takes, which holds the log back and never the thread; and `BGSAVE`, `SAVE` and
`LASTSAVE`. For the kills the server ends itself: started with
`SHARDCOREDB_KILL_AT=<place>[:<n>]` in its environment it sends itself `SIGKILL` the `n`th
time it is about to start the file operation of that name (`snapshot-syncdir`,
`log-cut-write`, `log-remove-remove`, ...; see `crates/shardcoredb/src/killpoint.rs`). A
signal from outside does not hit the moment between two file operations on purpose.
`SHARDCOREDB_STOP_AT` has it stand still there (`SIGSTOP`) instead. Neither variable has an
effect unless it is set, and neither is an option of the server.

`crates/shardcoredb/tests/replicated_transfer.rs` is about snapshots that travel between
three nodes: a node that was down while the other two wrote more than their logs keep is
sent the snapshot of each shard, and is then made the only node that has the newest
writes, so that everything read afterwards is read from what it was sent. The same with
that node ending itself while a snapshot arrives, before its file is synced, before it is
renamed, between the rename and the sync of the directory, and before its log has the
mark of the snapshot (`install-chunk`, `install-sync`, `install-rename`,
`install-syncdir`, `log-cut-create`), and with the leader ending itself in the middle of
sending (`send-chunk`). Further tests there use snapshots of about 24 MiB per shard, which
take hundreds of pieces: one is sent and loaded; the test kills the node that receives, or
the node that sends, with `SIGKILL` at a moment when a snapshot is on its way, and every
write that was answered is read afterwards from the node that was sent it; a node is
stopped (`SIGSTOP`) just after it began a snapshot of its own and is sent one when it goes
on, which it takes in place of its own; and two nodes of five are sent the snapshots of
their shards at the same time (the nodes that stayed stand still until both are back, and
the test goes round again if no shard was seen sending to both at once). Seven tests are
about the disk of the node that receives. In six it takes nothing for a while, which a pipe
in place of the file does: for several election timeouts, in which the node answers its
clients and the leader, which needs it for a majority, keeps its place; with snapshots that
are longer than what may wait for the disk, of which the node takes in only a part; with a
leader that ends itself in the middle and sends the same snapshot again, or is replaced by
a node with a newer one; and with the node killed or told to stop. In the last the disk is
full (`/dev/full`). A transfer of
hundreds of megabytes is a test of its own that is not run by default (it writes and
holds that much on each of three nodes; it has been run with 256 and with 512):

```sh
SHARDCOREDB_TEST_TRANSFER_MB=256 cargo test -p shardcoredb --features replication \
    --test replicated_transfer -- --ignored --nocapture hundreds_of_megabytes
```

These tests find the node that leads, and wait for a node that was started, by asking
the nodes (`ready` and `shards_served` of `INFO replication`), not by sending writes until
one is taken.

`crates/shardcoredb/tests/replicated_rules.rs` holds the tests of what keeps the copies of a
replicated shard the same, without threads or I/O and on every platform: a shard with a
memory limit takes random commands, and copies started from its log, with other expiry
sweeps and cleaner steps between the entries and a later clock, hold the same; reads remove
nothing; an idle shard still loses its expired keys; a write without room is refused before
it is logged, counting the writes that are on their way; and a write of the log is stored
beyond the limit. `crates/shardcoredb/tests/memory_limit.rs` runs the last three against a
real node as well, across restarts. `REPLICATED=1 docker/dev/redis-diff.sh` compares the
replies of a single replicated node with those of Redis.

`crates/storage/src/collection/restart_tests.rs` fills shards of several sizes with strings,
hashes and sets of several lengths until they refuse writes or evict, loads the snapshot of
each under the same limit, with every policy, and goes on with the shard that was loaded. It
also loads as many bytes as the limit in the order that wastes the most, and holds the log to
the [bound](architecture.md#log-and-cleaner) on what it may take for that.

`crates/shardcoredb/tests/replicated_cluster.rs` starts three server processes on one host
as one cluster: what was written on the leader is there on the node that leads after the
leader is killed, a node that was down catches up from the logs of the others (shown by
killing the node that never was down), a node that does not lead answers `-READONLY` with
the leader's id and one that knows no leader `-TRYAGAIN`, for a command on several shards
as a whole, `HELLO` and `INFO replication` say what the node is, and a node started with
another `--threads` or `--cluster-id` stops with both values in its message while the
others go on, leaves the data directory as it found it and joins when it is started with
the settings of the others, keys with a deadline go on every node of a cluster that gets no commands and
are gone on the node that leads next, a full leader answers `-OOM` while the node that
leads after it holds every acknowledged write and is as full, and a leader whose process
is stopped with `SIGSTOP` for more than two election timeouts and goes on is still the
leader, in the term it had, when nobody else was elected meanwhile (the others are given
an election timeout that does not run out), as are three nodes that were all stopped for
that long: a thread that was away takes what arrived before it counts a tick, and counts
one tick for the time it was away. `make check-linux` also runs a go-redis client against three nodes whose
leader it kills (`crates/shardcoredb/tests/clients/run.sh --cluster`), and ends with a
short campaign of the [linearizability test](../linearizability/README.md) against three
real nodes ([below](#linearizability-campaigns-against-a-cluster)).

The tests of several nodes run next to other work on the same machine, so they take
nothing for granted that a cluster does not promise. A leader that is held up for longer
than the election timeout loses its place if the others elected meanwhile, and then a command is answered `-TRYAGAIN` or
`-READONLY`, or the connection of a write that is in the leader's log is closed without a
reply. The helpers send a refused command again to whoever leads then. A write without a
reply is settled before the test goes on: a write that gives the same store when it is
done twice is sent again; an `INCR` is read back after another write to the same shard was
acknowledged, which decides whether the first one was done, since the log holds every
earlier write that will ever be done. A test of what the nodes say while nothing changes
is run again when the terms of the shards show that an election happened in the middle.
None of this touches what is checked of acknowledged writes: they are read back with
their values from whoever leads. Where a test is about a time (a key that lives 300 ms, an
iteration that must stay short), it compares against what the server can answer for: a key
must be there if the read was answered before its time was up and gone if the read was
sent after, and an iteration is bounded by the processor time the thread used
(`snapshot_longest_work_usec`), not by the clock. Where a test compares what two nodes
hold, it waits for them to hold the same: `commit` and `applied` in `INFO replication` are
figures of the beginning of a thread's last turn of its loop, and a node that is not needed for an acknowledgement has
the write a moment after the client has its reply.

To run `replicated_cluster` through all of that on purpose, give its nodes an election
timeout of a few ticks and hold their processes up from outside:

```sh
SHARDCOREDB_TEST_ELECTION_TICKS=5 cargo test -p shardcoredb --features replication \
    --test replicated_cluster -- --nocapture --skip a_write_on_a_leader_that_lost
# meanwhile, in the same container: stop a third of the servers for 300 ms, again and again
while sleep 0.2; do
  pids=$(for pid in $(pgrep -x shardcoredb); do [ $((RANDOM % 3)) -eq 0 ] && echo "$pid"; done)
  kill -STOP $pids 2>/dev/null; sleep 0.3; kill -CONT $pids 2>/dev/null
done
```

Every test prints how many commands were refused and how many got no reply so far in the
run. The test that is skipped stops nodes itself and expects them to stay stopped.

A test of several nodes that ends with "no node leads every shard" on a machine whose disk
is very busy may have met a limit of the cluster and not a fault: no election succeeds
while a sync takes about as long as the election timeout
([why](replication.md#the-election-timeout-and-the-disk)). Waiting longer does not help
then; a longer timeout does, e.g. `SHARDCOREDB_TEST_ELECTION_TICKS=500`.

The workspace builds everywhere, but the server and its integration tests need Linux. On
other hosts `make check` covers only the portable parts; run the full set in the development
container (see [`docker/dev/`](../docker/dev/README.md)):

```sh
make check-linux   # make check, redis-cli and go-redis against the server, and the short campaign, in the container
```

## Differential test against Redis

`docker/dev/redis-diff.sh` runs one seeded random command stream on Redis (a pinned version,
in a container of its own) and on ShardcoreDB with 4 threads, and compares every reply:
values, integers and error messages, byte for byte. It needs Docker.

```sh
docker/dev/redis-diff.sh                             # 100000 commands, random seed
COMMANDS=10000000 SEED=1 docker/dev/redis-diff.sh    # a long run with a chosen seed
```

The stream covers every supported data command, well-formed and malformed, on a small set of
keys, and follows from the seed alone; the seed is printed, so a failure can be replayed.
Two thirds of the commands are about hashes, sets, lists and sorted sets, which come and go between a few elements and
several hundred; commands of every type meet keys of the others all the time. Neither server
promises an order of fields or members, so the replies to `HGETALL`, `HKEYS`, `HVALS` and
`SMEMBERS` are compared as sorted lists; those of the commands on lists and sorted sets as they are.
Time limits are tracked as intervals: `TTL`/`PTTL` replies are checked against the bounds
the key's deadline allows, short time limits are left to run out during the test, and a
reply for a key that could expire in the middle of a pipeline is counted as a race instead
of compared. CI runs it with a fresh seed on every run. Details are in
[`docker/dev/`](../docker/dev/README.md).

With `TRANSACTIONS=1` some of the commands are sent between `MULTI` and `EXEC` or
`DISCARD`, wrong ones among them, and the replies to all of them are compared. Some
connections `WATCH` keys before, which the other connections change meanwhile: both servers
must carry out the same transactions.

The summary at the end counts the commands by name, and the replies that were not compared
by command and by what kind of reply each server gave, so that a run shows what it covered
and where the races were. The first table follows from the seed; the rest depends on timing.

## Soak test of the log cleaner

`tests/soak.rs` runs a real server with a small memory limit and produces garbage through
client connections for a set time, with the live data far below the limit: overwrites with
changing sizes, deletes, keys that expire, `SETNX`, counters, on evenly and unevenly chosen
keys; a phase in which nearly every key of whole segments dies, one in which every segment
keeps a few live keys, and one of long pipelines of overwrites, which produce garbage faster
than the cleaner's regular step collects it. Every reply is compared with a model, no write
may be refused, and `INFO` is sampled throughout and must add up. The header of the file
says what is asserted and with what margins.

```sh
cargo test -p shardcoredb --release --test soak                 # about 20 seconds
SHARDCOREDB_SOAK_SECONDS=1800 SHARDCOREDB_SOAK_THREADS=4 \
    cargo test -p shardcoredb --release --test soak -- --nocapture
```

`SHARDCOREDB_SOAK_SEED`, `SHARDCOREDB_SOAK_LIMIT_MIB` (per thread) and
`SHARDCOREDB_SOAK_CLIENTS` (per thread) set the rest. CI runs the short version.

## More threads than cores

The integration tests that start servers with several thread counts also run with the
counts in `SHARDCOREDB_TEST_THREADS` (a comma-separated list, default `16`):

```sh
SHARDCOREDB_TEST_THREADS=16,32,64 cargo test -p shardcoredb --release \
    --test multicore --test snapshot --test simulation
```

## Order of commands on keys of several shards

`crates/shardcoredb/tests/ordering.rs` runs the dispatchers of 2 to 8 threads in one thread.
A seeded scheduler decides which client sends next, which thread hands its batch over and
which batch is handled next, and what the clients saw is checked for an order of all
commands that explains every reply and agrees with real time. The runs include copies of hot
keys, a shard without room, clients that go away and snapshots, each alone and together;
time limits that run out while the clocks of the threads move at different moments; commands
with up to 44 keys; and threads whose ages start up to 200 commands apart. At the end nothing
may be reserved, held, waiting or set aside on any thread, and no command may have been
overtaken by more commands of another thread than that thread had under way. The same check
finds a server that splits these commands within 200 seeds. A failure names its seed:

```sh
cargo test -p shardcoredb --release --test ordering                          # 2000 seeds per mix
SHARDCOREDB_ORDERING_SEEDS=200000 cargo test -p shardcoredb --release --test ordering
SHARDCOREDB_ORDERING_SEED=3000069 cargo test -p shardcoredb --test ordering  # one seed again
```

Six of the mixes have transactions of one to five commands among the others. A transaction
is one step of the order, in which its commands are applied one after another. In three of
these the clients watch keys: the order has to say for every transaction of such a client
whether it was carried out.

`tests/lost_wakeups.rs` has a socket keep input to itself, as a kernel does that loses a
wake-up (`SO_RCVLOWAT` does that), and checks that the server finds it, that nothing is
received twice or out of order when the receive is made anew while more input arrives, and
that a paused connection is left alone.

`tests/closed_connections.rs` holds the server's end of a connection, as a kernel does that
is late to close it, and checks for each way in which a connection ends that the client gets
its replies and then the end. It also checks that a server whose clients have gone sleeps.

`tests/transactions.rs` checks transactions on a real server: the sum of several accounts
stays the same for every reader while money is moved between them, by transactions and by
`WATCH` with retries; a connection that is lost has carried out all of its transaction or
nothing, and leaves no key watched.

`DBSIZE` is part of the runs, but its replies are not checked there, since the shards are
counted at different moments; a unit test checks that it counts what has been answered.
`tests/eviction_ordering.rs` does the same with full shards that evict: no write across shards
and no transaction is refused while keys may go, no reader sees values of two writes, no key that an accepted
command names is evicted before the command has run, although everything else on the shard is
replaced twice over in between, and nothing stays held. Hashes and sets among the keys are never evicted
and lose no field, and a write to one evicts strings without using what is set aside. Without a
policy, or with no key that may go, such writes are refused as before.

Copies of hot keys and moving clocks are not combined. `tests/ordering_cost.rs` checks what
these commands cost: `DEL` of many keys and the letting go of many keys that others wait for
take time in proportion to the keys, a command with 200,000 keys leaves no memory behind, and
a command on one key that arrives while another key is held allocates nothing.

## Simulation of a replicated shard

The replication crate runs a group of replicas in one thread, with simulated clocks, disks
and network, all decided by a seed (`crates/replication/src/sim`). The replicas are the
real ones: every simulated node drives its shards through the same per-shard driver that
the server's threads will call (`crates/replication/src/shard.rs`), which holds the
consensus protocol, the write-ahead log and its recovery, the queue that orders client
requests and the handshake and frames between nodes. In a third of the runs the frames
travel over lasting connections that end and are made again when a packet goes missing;
in the others every packet is a connection of its own. After every step the logs of the replicas
are checked against the safety properties of a replicated log, and at the end the replies
the clients got are checked to be those of a single store. In part of the runs a node has
several shards, each replicated by a group of its own, and the policy that brings the
leaders of all shards onto one node runs with them; the log checks look at every shard,
and the client history covers the keys of all of them.

A simulated node gives one tick per timer and none for a timer that finds it late, as a
thread of the server does that was away: after a stall or a jump of its clock it takes
what arrived first and does not make up for the ticks it missed. In half of the seeds of
the long runs a node gives every tick it missed at once instead, before it takes what
arrived: the driver has to be correct under either owner. Scripted runs stall all
three nodes for longer than two election timeouts, three times, and find the terms, the
leader and its service unchanged; and they take the node that leads down, start it again
and take the node that leads then down for good, at forty different moments of the
elections and hand-overs, and find that one of the two nodes that are left serves every
shard within 75 ticks (33 at most in these runs).

The simulated disk also fails: writes and syncs return errors, writes end early, and a node
may be unable to read its files when it starts. A shard stops at the first error of its
log file and acknowledges nothing afterwards, and its node ends and starts over from the
disk; the `disk-errors` preset runs this under power losses. The disk can rename files and
sync its directory, with a rename that is lost by a power loss unless the directory was
synced; nothing in the replication crate renames a file yet.

In three of four runs a shard takes a snapshot of its store whenever its log has grown by a
few entries, cuts the log behind the snapshot once it is on the disk, and keeps little or
nothing before it, so a member that was away is caught up with a snapshot sent in chunks
instead of entries; the `snapshots` preset does this all the time while nodes are cut off,
die and lose power, also in the middle of writing, sending, receiving and loading a
snapshot (scripted runs put a crash at each of these points). The `snapshot-waits` preset
is the same with nodes that take no frames of a shard for up to fifteen ticks at a time
while a snapshot arrives for it, longer than an election timeout, and tell the driver so at
every tick (`Shard::snapshot_waits`), as an owner does that loads what it has before it
takes more. A snapshot is the serialized simulated store. For these runs the checks also compare the state of every store after
every entry it applied and after every snapshot it was loaded from, across all replicas,
and fail if an applied index goes back, an entry is applied twice, or the time of an entry
is earlier than that of the entry before it.

The seed also decides how a node drives its shards. In three of four runs a shard hands out
only a few committed entries per iteration (one, two or three, or as many as fit a few
hundred bytes), so a member that starts with a long log or was behind applies it over many
iterations. In two of three runs a node holds apply for up to eight ticks at some of the
ticks after which its store was busy, as a server does whose store cannot take more for a
while; in a third of the runs writes are refused once more than six entries wait to be
applied. The node fails the run if a shard hands out an operation while apply is held, or
more entries than its bound. In three of four runs a node whose shard has no writes asks
for entries that hold nothing but the time, and the times of all entries are checked not to
go back along the log.

A shard has to be correct whatever the thread that owns it does, so the seed also decides
that. In two of three runs a node hands part of the requests that arrive to a shard after
the pass that proposes, as a server does for a connection that has room again; they wait in
the shard until its next pass. In two of three runs the thread of a single shard is now and
then kept from running, for a random time from a millisecond to four election timeouts,
while the other shards of the node go on: it takes no requests, frames or results of the
disk and gets no ticks, with or without requests that were handed in late. When it runs
again it gets the ticks it missed in one of two ways, by the seed: all of them at once
before what waited for it, or what waited first and then one tick, the others dropped. The
`threads` preset does both often, on a network without faults.

The history of the clients is checked for more than what reads show. A write that was
answered `-TRYAGAIN` or `-READONLY` must have taken effect nowhere: at the end the value of
every key in every store is looked through, and each element must have been appended by a
request that was not refused. The reply to an append holds the element that the store
appended for it, and it must be the element of that request. A request without a reply may
or may not have taken effect, as for a client whose connection was closed.

In one run of four the nodes sync their logs late: at once only what the driver says must
be synced under every setting (a new term or vote, the mark of a snapshot, the beginning of
a segment), and entries at about every other tick, while the driver acknowledges entries as
soon as they are written. Such a node loses what it acknowledged when the power fails, so
these runs have crashes of the process in the place of power losses and are checked like
all others. What a power loss leaves of such nodes is a test of its own: entries that were
written and not synced are gone on some nodes, what is left is a beginning of what was
written, and every vote a node has said is on its disk; after a crash of the process
nothing that was written is missing. In every run of nodes that keep the rules, each vote
is looked for at the moment a node says it (a vote for another member, or a request for
votes): the part of its log that a power loss would leave has to hold it, and the node must
not have said another vote in that term, in this life or an earlier one. A node that syncs
late and treats a vote like an entry is caught by that check.

`cargo test` runs every preset of faults on a few seeds. The long run is an ignored test,
which CI runs in release mode:

```sh
cargo test -p shardcoredb-replication --release -- --ignored --nocapture many_seeds
SIM_SEEDS=1000..3000 cargo test -p shardcoredb-replication --release -- --ignored many_seeds
```

`many_seeds` stops at the first seed that fails. `failing_seeds` goes on and says for every
preset how many seeds failed, the first of them and why:

```sh
SIM_SEEDS=0..300 cargo test -p shardcoredb-replication --release -- --ignored --nocapture failing_seeds
```

A failure names its preset and seed. To run that one again and see the end of its trace:

```sh
SIM_PRESET=chaos SIM_SEED=17 cargo test -p shardcoredb-replication -- --ignored --nocapture one_seed
```

### Changing members

A second set of presets changes the members of the cluster while it runs
(`crates/replication/src/sim/members.rs`,
`crates/replication/src/sim/shards/tests/members.rs`). A cluster begins with three to
five nodes and has eight more in reserve, whose disks are empty. A node reads the
members it was first started with from a file on its disk and the members of today from
its snapshots and logs; nothing in a run is told how many nodes there are. An operator
drawn from the seed asks the node that leads shard 0 for one change at a time, as the
server's command will: it adds a node in reserve as a learner (started before or after
it is added), promotes it, removes a voter, the learner or the node that leads, and
empties the disk of a member, which is then removed under its id while the machine comes
back under a new id, or under the old one, where it is told that the id was removed and
ends. In the preset `members-returns` the machine comes back at once under the id it
had, before anything is removed, as a node that joins or, if the cluster began with it,
as one of a new cluster. In the presets other than `members-peers` the members of the founding are members from
the first moment; the founding itself has runs of its own ([below](#founding-a-cluster)),
and is part of a third of the runs of the presets of faults above. It sends commands twice and to nodes that do not lead, and asks
for changes that the members do not allow. A removed node ends by itself once all its
shards know. Until then it stays up, as a server does, however long that takes: the
others may have stopped talking to it before it heard of the last removal. The operator
stops such a node once every member that stays has the removal in every shard, and the
machine is not started again: with the members it last knew, and others like it, it
could elect a leader of a group that is no more.

A node that joins, or comes back on an empty disk, marks every shard on that disk as not
caught up, as the server does in `node.meta`, and clears the mark of a shard in a write of
its own when the shard has caught up
([Replication](replication.md#a-node-that-starts-on-an-empty-directory)). A machine that
lost its disk is started under the id it had at any moment, also while the id is a member
and while a member has its removal in the log and has not applied it; the script waits for
nothing, and a machine that was stopped by what a member told it is left where it is. A
machine that came back as one of a new cluster and was not stopped goes on as a follower
that has to catch up, and stays a member if it does before it is removed.

The operator loses a disk, removes a voter or leaves a node down only while a majority of
the voters that would remain are up and have caught up: a voter that has not gives no
vote, and one that has not made the last change of the members in every shard may still need
a voter of before. Nor does it lose a disk while a node goes on as the leader of a term that the others
have left, which is the open case of the last check below.

Besides the checks of every other run, in every shard, these hold after every step:

- two members of a group that have applied as many changes have the same members, and the
  members after one change differ from those before by one step: a learner added under an
  id above every id the group has held, a learner promoted, or a member removed;
- an id that has left the members is in no later ones, and an id has one address in every
  group;
- the members of every shard are those shard 0 had after as many changes, and no shard has
  made a change that shard 0 has not, or is more than one change behind it;
- a member that leads is a voter by the members it has applied, and had applied every
  change of its group but the last when it was elected;
- a node that lost its disk leads no shard under the id it had before that shard has
  caught up, and no leader counts an entry as held by that id that the node did not hold
  when the disk was lost;
- a node that came back under its id and takes entries of a leader has not forgotten a
  term: a leader of a term before the one the node had reached when it lost its disk is
  reported as `forgotten term`. This is the case that stays open
  ([Replication](replication.md#a-node-that-starts-on-an-empty-directory)): the leader of
  an earlier term that never counted on the node. The presets keep away from it; two tests
  of their own show it, see below.

At the end the faults and the changes stop, and the cluster has to come to rest: every
member is up, every shard of every member has the members of shard 0, a node that is up
and no member has no members of its own, one node leads every shard, the logs agree, and
the replies the clients got are those of a single store.

| Preset | What happens |
|---|---|
| `members-calm` | Every kind of change in a loop for twenty seconds, with clients and no faults, lost disks included |
| `members-chaos` | The same under crashes, power losses that take what was not synced, partitions, stalls, clock jumps and a slow disk |
| `members-partial` | The node that drives a change goes down when none, some or all of its shards have made it; another node finishes |
| `members-leader` | The node that leads every shard is removed, then a node that leads shard 0 and not every other shard |
| `members-snapshot` | A learner is added behind a cut log and caught up with a snapshot; the leader or the learner goes down while it arrives, or the learner is removed |
| `members-lost-shard` | A member loses the log and the snapshots of one of its shards, and nothing else, under crashes and cut links. It is started again and again and ends each time, until it is removed and replaced |
| `members-joins-long` | A learner gets the log from its first entry and holds enough of it for a snapshot before it has applied the entry that adds it, which is the first to name the members; there it goes on, or it or the leader goes down. No snapshot without members may be begun, and every shard of the learner has one in the end |
| `members-lost-disk` | A member loses its disk under crashes and cut links, is removed and replaced; in half of the runs the machine comes back at once under the id it had, to join or as one of a new cluster |
| `members-returns` | The changes of `members-chaos` with its faults, in which every machine that loses its disk comes back at once under the id it had |
| `members-peers` | The changes of `members-returns` in a cluster that was founded, or that was begun without a mark; more than half of the machines that lost their disks are started with a list of first nodes that is not the one the cluster began with. They stop when they are told the right one, and go by no list while nobody can name it |
| `members-one` | A cluster that begins with one node grows to three and more under the faults of `members-chaos`, and its machines come back under the id they had; the first node comes back to join, since as one of a new cluster it would found another |
| `members-two` | Down to two voters while one of them is cut off and the node that drove the removal goes down, and back to three |

Nodes that acknowledge entries before they are synced lose no power in these runs, as in
the others. `cargo test` runs each preset on three seeds. The long run and the run of one
seed, with as many lines of the end of its trace as `SIM_TRACE` says:

```sh
SIM_SEEDS=0..1000 cargo test -p shardcoredb-replication --release -- --ignored --nocapture member_changes_many
SIM_PRESET=members-chaos SIM_SEED=17 SIM_TRACE=300 cargo test -p shardcoredb-replication -- --ignored --nocapture member_changes_one
```

One case has a test of its own next to the presets, because no preset gets there often: a
node that leads two voters is removed, its first shard makes the removal and keeps a
snapshot behind it, and the node is cut off and goes down before its other shards have made
the removal (`a_removed_node_that_goes_down_between_its_shards_starts_again`). Those shards
count two voters still, so the node that stays needs the one that goes, which has to start
again on a shard whose snapshot no longer names it. A node that refuses to start on such a
snapshot (the fault `RefuseRemovedSnapshot`) leaves the cluster stopped, and the test shows
both.

A node that comes back empty has tests of its own beside the presets
(`crates/replication/src/sim/shards/tests/members.rs`, and on the member alone in
`crates/replication/src/group/tests.rs`):

- a node that comes back empty beside a node that is behind elects nobody, as a node that
  joins and as one of a new cluster, and a node that forgets that it started empty (the
  fault `ForgetEmptyStart`) is caught by the checks;
- a node that comes back empty beside nodes that have founded the cluster and hold nothing
  yet elects nobody with them until it has caught up;
- a node that starts late goes down with a part of the log: it gives no vote when it is
  back, nobody is elected while the leader is down, and it votes once it holds what the
  leader has committed;
- a write that is cut short at every byte leaves no entries on the disk without the
  commit index that came with them;
- a leader that is kept from running beyond an election, while the disk of the third node
  is lost and the second node is away: a leader that had counted on the node stops it when
  it is back; one that never had is followed, and the checks report `forgotten term`.

What these runs do not cover is the owner's part that the simulated node does not have: a
removal is not refused because too few of the voters that would be left answer; the
operator of the runs never asks for a change that leaves fewer voters that have caught up
than a majority. A promotion is asked for only when every shard's leader has heard from the
learner, as the server does.

### Founding a cluster

Before its first election a cluster is founded
([Replication](replication.md#founding-a-cluster)). The protocol of that is a state machine
without any input or output of its own (`crates/replication/src/founding.rs`), and is tested
in two ways.

**Every state.** A test goes through all states that two and three nodes can get into
(`crates/replication/src/founding/tests.rs`). In every state any node can go down and come
back, with its disk or, a limited number of times, without; any connection can be made or
lost, with what was sent on the one before still on its way; any message can arrive, late
or twice, or never; and what a node writes is on its disk or not when it goes down. It
checks in every state that there are no two clusters of which each could have answered a
write while a majority kept its disks, and from every state that the founding ends once all
nodes are up and nothing fails any more. It fails without either of two steps (the ignored
test `every_step_is_needed`): that a list is written down before anybody is founded with it,
and that a node may go back to an older list when a founded node tells it to. The other rules
have tests of single histories in the same file. Two nodes are part of `cargo test`; three are an ignored test,
with the number of lost disks from the environment:

```sh
FOUNDING_LOSSES=1 cargo test -p shardcoredb-replication --release -- --ignored --nocapture three_founders_found
```

**Every order of two connections.** The walk above has one connection between two nodes at a
time. Real nodes can have two, when both connect at once or one was started again. A test of
its own (`crates/replication/src/shard/tests/members.rs`,
`a_connection_that_stays_is_heard_in_every_order_of_events`) goes through every order in which
the opening, the handshake, the messages and the closing of the two reach both nodes, with the
code that frames them. As long as one connection stays, each node hears the other, and the two
do not go on asking; and of a node that lost its disk and connects anew, the number it had
before is never taken for the one it has now.

**In the simulation**, where nodes with their files and connections found the cluster as the
server does, and go on to elect leaders and serve clients
(`crates/replication/src/sim/shards/tests/founding.rs`). Two to five nodes go down, lose
power, links and disks, most of them in the first moments of the cluster; a disk may be lost
at any time as long as it holds no list of the numbers of all, since no cluster can have
been founded with its node. Once a node has written such a list, the others may found the
cluster with it, and its disk is lost only if a majority of the nodes in the list keep
theirs or have caught up since. At the end every node is up, except one that a leader has
stopped because it counted on the log it lost, and which is removed; the cluster serves, and
the history of the clients is checked. Besides: three nodes
that all go down after every single event of their founding, with and without power; a
founder that loses its disk right after its first vote; two first nodes of a cluster whose
members have changed, which both come back empty and reach each other first; and the only
founder of a cluster that has grown, which stops when it meets the cluster, and serves one of
its own as long as it does not. And for the members that a node begins with when it comes back
empty: a founder of a cluster whose members never changed, which catches up from the log
alone; a node of a cluster that has changed all of its members, started with a wrong list and
then cut off together with a node of that list, which elect nobody; and a node that first
meets one that joined and cannot name the founders, with the right list and with a wrong one.

```sh
SIM_SEEDS=0..1000 cargo test -p shardcoredb-replication --release -- --ignored --nocapture foundings_many
SIM_SEED=17 cargo test -p shardcoredb-replication -- --ignored --nocapture foundings_one
```

### Flipped bits in a log file

The checksums of the write-ahead log notice every flipped bit. What a member does about one
depends on where it is, because a record that does not verify is also what a power loss
leaves of a write that was interrupted, and that must be cut off, not refused.

The driver tells the two apart by *sync marks* (`crates/replication/src/wal.rs`). The bytes
it hands out for one append begin with a sync mark whenever everything it handed out before
has been reported as synced: the file it writes to up to that place, and the files of the log
before that one in full. A sync mark can be verified by itself, from its own bytes, its
offset and the header of its file, so it is found behind records that do not verify, and
also in a file whose header does not verify. When a shard is opened (`Shard::open` in
`crates/replication/src/shard.rs`) with the files of its log:

- A record that does not verify, with a sync mark anywhere behind it, in the same file or
  in a later one: the record had been synced. The log is refused, with an error that names
  the file and the offset where it stops reading, and the file and the offset of the sync
  mark (`OpenError::Damaged`).
- A record that does not verify, with no sync mark behind it: the tail of the last write.
  The file is cut there, and a file behind it is passed over, as before.
- A header that does not verify, with a sync mark in its file or in a later one: refused in
  the same way, at offset 0.
- A header that does not verify, with no sync mark behind it: the only file of a log
  without a snapshot is refused if it holds anything behind the place of the header, since
  records are written only after the header was synced, and is begun anew if it holds
  nothing else; its shard never wrote, so it never acknowledged anything. A file behind
  the first one was begun and never reported as synced, and is passed over. The first of
  several files is refused.
- A last file, behind another, whose records verify as far as they go and that holds
  neither a hard state nor a sync mark: the first write to it lost its end. The file is
  passed over and removed, and the log goes on in the file before it. Going on in such a
  file would leave a segment that cannot be read without the one before it, and the owner
  removes the oldest file first; a power loss between two removals then left a log that no
  longer opened (found by the `snapshots` preset).
- A log that reads and ends before the entry that its own hard state says is committed:
  refused (`RecoverError::CommitBeyondLog`).

A sync mark is only as true as the reports it is written after. When a member starts, its
owner therefore syncs every file of the log that it keeps, not only the one that is written
to, before it reports the first sync (`Start` in `crates/replication/src/shard.rs`).

A member whose log is refused does not start. In the simulation its node ends at once, every
time it is started, and its files are left as they are; the other members carry on if they
are a majority. Nothing in the code repairs such a file or rebuilds a member from the
others: a member that refused to start stays down until an operator has dealt with its
files. The rule is strict about files that the log no longer needs as well: a file from
before a snapshot that is still there is read, and refused like any other.

**The limit.** From the last sync mark of a log on, that mark included, nothing in the
files says whether the bytes were synced. That part is what was handed out since the driver
last saw everything synced: the last append, and those before it that were handed out while
a sync was still on its way, or that were written without one. Damage there is taken for an
interrupted write and cut off, also if the bytes had been synced, and the member comes back
without the records from there on. A record is covered from the moment anything is appended
behind bytes that are synced; for an entry that is usually the append that records it as
committed. A member that does not sync every append (`ShardConfig::sync_entries` off) writes
a mark only behind a sync that it was told of, so more of its log is in that part: all it
wrote since. A snapshot file has no such marks at all: one that does not read back is taken
for a write that a crash cut short and passed over, wherever the damage is. The first run
below flips no bits in snapshot files; the second does.

Flipped bits are two runs of their own, not among the presets of `many_seeds`, because they
do not end with every node up:

```sh
# Bits flipped anywhere before the last sync mark of a log: fails at the first violation or panic.
SIM_SEEDS=0..1000 cargo test -p shardcoredb-replication --release -- --ignored --nocapture flipped_bit_seeds
# The limit: bits flipped from the last sync mark on. Prints how the runs end; they are not safe.
SIM_SEEDS=0..300 cargo test -p shardcoredb-replication --release -- --ignored --nocapture flipped_bits_behind_the_last_sync_mark_seeds
```

In the first run every member with a flipped bit refuses to start and is down at the end,
no other node is, and the remaining members, if they are a majority, agree and have given
their clients the replies of a single store; without a majority nothing more is asked than
that nothing was violated. `cargo test` runs it on a few seeds, with a scripted case of a
member whose record of an acknowledged entry is damaged. In the second run a member that
cut off records it had acknowledged is most often stopped by the consensus library, which
panics when the leader tells the member to commit an entry it no longer holds, and sometimes
a committed entry is lost and the checks report it. `one_seed` knows the two runs as
`corruption` and `corruption-unguarded`.

## Upgrade check against the version before

`docker/dev/upgrade-check.py OLD NEW [DIRECTORY]` takes two server binaries built with the
`replication` feature, one from before a change of the formats on disk or of the protocol
between nodes and one with it, and runs clusters of three nodes on one host. It is not part
of `make check`, which has no old binary; run it by hand when such a change is made:

```sh
git worktree add /tmp/before <commit before the change>
(cd /tmp/before && CARGO_TARGET_DIR=/target/before cargo build -p shardcoredb --features replication)
cargo build -p shardcoredb --features replication
python3 docker/dev/upgrade-check.py /target/before/debug/shardcoredb "$CARGO_TARGET_DIR/debug/shardcoredb"
```

| Step | What has to hold |
|---|---|
| `stopped` | A cluster of the old server writes until every shard has snapshots and a cut log, and is stopped with `SIGTERM`. The new server on those directories has every write, every `node.meta` is of its version afterwards, and the members change from there: a fourth node is added, sent a snapshot and promoted, the first node is removed and ends, and the three members have every write after a restart |
| `killed` | The same, with the old cluster ended by `SIGKILL` in the middle of writes |
| `interrupted` | The new server, started on directories of the old one, ends itself where `node.meta` is written anew (`meta-write`, `meta-rename`): the file is the old one still, and the next start goes on and has every write |
| `mixed` | Two nodes of one version and one of the other, both ways round, on directories of the old server: the two go on and take writes, the new server names both versions of the protocol in its log or, if they speak the same one, the third node takes the writes as well, and the new server on all three directories afterwards has every write, also those of the meantime |
| `back` | The old server on a directory the new one has written refuses, and changes no file of it but `LOCK`, in which every server that takes a directory writes its process id |

The changes of the members are made with the `MEMBER` commands of the new server. The exit status is 0 if every step holds; if one does
not, the directories and logs stay where the message says.

## Linearizability campaigns against a cluster

The [linearizability test](../linearizability/README.md) starts three real nodes that reach
each other through the test program, lets clients work on a few keys while faults are
injected, and checks the recorded history. `linearizability/campaign.sh` repeats that under
one mix of faults, with one, two and four threads per node and four workloads in turn
(single-key commands, `MGET`/`MSET`/`DEL` across shards, counters, keys with a time to
live):

```sh
linearizability/campaign.sh -mix kill-leader     # 30 runs of 60 s; see the README for the mixes
linearizability/campaign.sh -short               # 4 runs of 15 s under every fault, about 75 s
```

The faults are slow links (latency and jitter), partitions in one direction, the leader
node cut off, partitions that come and go, the leader node killed, two of three nodes
killed at once, the leader node stopped for longer than an election takes, wall clocks
stepped by seconds, nodes that come back behind the logs of the others and are sent a
snapshot (`--raft-snapshot-bytes 16384`), a node started again on an emptied data
directory, and a node started again on an older copy of its own data directory. For the stepped clocks the server has an offset
for tests: built with the `replication` feature and started with
`SHARDCOREDB_TEST_CLOCK_OFFSET_FILE` naming a file, it adds the number of milliseconds in
the file to its wall clock (`crates/shardcoredb/tests/test_clock.rs`).

`make check-linux` runs the short campaign.

The test program stands between the nodes: every node is started with the same `--peers`,
which name ports of the test program, and with `--peer-listen` for the port it listens
on itself. The test program reads from the handshake which node has dialled.

The test program also has a nemesis that changes the members of the cluster during a run
(`membership`: nodes added with `MEMBER ADD` and started with `--cluster-state join`,
promoted, removed, the leader among them, and replaced under a new number after they
lost their data), alone and while nodes are killed, stopped and cut off, with the mixes
`membership`, `membership-kill`, `membership-partition` and `membership-snapshot` of
`campaign.sh`. Besides the history it checks that the members agree on who they are
afterwards and that a node that was removed has ended or refuses. They are not part of the
mix `all` nor of the short campaign.

Two campaigns of these mixes ran three nodes on one arm64 machine in the development
container, with a release build, ten times for 60 seconds under each of the four mixes,
with one, two and four threads and the four workloads in turn. Every run passed: no
history that is not linearizable, no members that differ between the nodes afterwards,
no change that did not end, no removed node that served.

| Build | Runs passed | Operations | Members added | Promoted | Removed | Removed nodes that ended by themselves | Snapshots sent to nodes behind the logs (`membership-snapshot`) |
|---|---|---|---|---|---|---|---|
| The `MEMBER` commands at cca5590, merged with ea5c8c3 | 40 of 40 | 4,889,780 | 113 | 82 | 108 | 74 | 112, of which 100 taken in |
| fa0f671 | 40 of 40 | 1,985,958 | 101 | 82 | 105 | 71 | 53, of which 47 taken in |

The second campaign ran while the machine was busy with other work, which is why it
has fewer operations: on the quiet machine the two builds answer the same number in the
same seed. Under `membership` alone about six nodes are added, five promoted and six
removed in a run; with kills or partitions in the same run, which take turns with the
steps, one or two of each.

### What the campaigns have found

Two campaigns ran three nodes on one arm64 machine in the development container, with a
release build, 30 times for 60 seconds under each mix. The first found one fault in the
server, which has been fixed since; the second, after the fix, found none.

#### After the fix: 330 runs, none failed

The second campaign ran at commit 157888b, which has snapshot transfer through the ring,
the `ready` field, `--cluster-state`, operations given up after an election timeout
without contact, and no reply for a write on several shards that was done in part. The
test asks that a command answered with an error had no effect on any of its keys; it has
no option that allows otherwise. Threads per node are 1, 2 and 4 in turn and the workloads
`register`, `multikey`, `counter` and `expiry` in turn, so each mix has 10 runs with each
number of threads.

| Mix | Runs | Passed | Operations | Refused | Without a reply | Of those, connection closed by the server | Faults |
|---|---:|---:|---:|---:|---:|---:|---:|
| `delay` | 30 | 30 | 2,037,934 | 7,828 | 1,124 | 0 | 593 |
| `asymmetric` | 30 | 30 | 2,240,297 | 13,375 | 1,364 | 4 | 599 |
| `leader-partition` | 30 | 30 | 1,048,957 | 40,233 | 3,894 | 24 | 597 |
| `flap` | 30 | 30 | 1,698,715 | 6,850 | 753 | 4 | 356 |
| `kill-leader` | 30 | 30 | 1,460,817 | 74,888 | 5,414 | 4,732 | 478 |
| `kill-majority` | 30 | 30 (one on a second check) | 843,286 | 78,653 | 6,406 | 3,054 | 438 |
| `pause-leader` | 30 | 30 | 1,006,221 | 10,287 | 6,961 | 0 | 362 |
| `clock-skew` (with the leader killed, stopped, cut off) | 30 | 30 | 1,130,698 | 30,024 | 4,396 | 1,175 | 487 |
| `all` (every nemesis, the two below among them) | 30 | 30 | 1,427,943 | 21,985 | 2,424 | 852 | 440 |
| `snapshot` (`--raft-snapshot-bytes 16384`, faults of 2 s) | 30 | 30 | 1,219,066 | 44,093 | 3,205 | 1,474 | 440 |
| `lost-data` (`restart-empty`, `restart-stale`) | 30 | 30 | 1,813,797 | 10,696 | 684 | 630 | 362 |
| **Total** | **330** | **330** | **15,927,731** | **338,912** | **36,625** | **11,949** | **5,152** |

- **One run had no verdict at first.** In run 4 of `kill-majority` (seed
  1798595345638947923, `expiry`, 1 thread, 286 operations without a reply) the check did
  not finish within its two minutes. The history was kept and checked again with a limit
  of 20 minutes: linearizable, after 3 min 16 s. It is counted as passed.
- **Snapshots.** In the `snapshot` mix the nodes wrote 11,876 snapshots with the log cut
  behind them, sent 201 to nodes that were behind the logs of the others, and 179 of those
  were taken in before the next fault.
- **A node without its data.** 228 times (185 in `lost-data`, 43 in `all`) a node was
  killed, its data directory emptied, and the node started without `--cluster-state new`.
  Every start was refused, and each time one of the other two nodes said that it served
  every shard before the directory was put back.
- **A node on an older copy of its data.** 211 times (173 and 38) a node was started on a
  copy of its data directory that was older than entries it had acknowledged since, under
  the leader that it had acknowledged them to. Every time the node stopped by itself, and
  no history of those runs shows a read answered from the copy or anything else that is
  not linearizable. The test does not see directly whether the node voted before it
  stopped, and it starts a node on the copy only while the leader is unchanged: after a
  change of leader no node remembers how far the log of another went
  ([Replication](replication.md#limits-and-what-has-not-been-verified)).
- **Closed connections.** A node that cannot say what became of a write closes the
  connection, and the test counts that as an operation without a reply. Where nodes are
  killed most of them are simply the connections of the node that died. Where the leader
  is only cut off or stopped there are few or none, because the clients of the test give
  up after one second (`-op-timeout`) and the server gives a write up after an election
  timeout without contact, which comes later: these runs do not show the server's bound
  on the wait of a client.
- The second campaign had fewer operations per run than the first. The machine was shared
  with other jobs both times, and nothing here is a measurement of speed.

After the campaign `main` moved on, by changes to the index of the store and to parts
of the replication crate that the server does not use yet. At commit 2525e32 every mix ran 4
more times for 60 seconds (one run of each workload; 1, 2, 4 and 1 threads): all 44 runs
passed, with 2,672,941 operations, 4,482 without a reply and 690 faults; 34 starts on an
emptied directory were refused, 26 nodes stopped on an older copy, and 35 of 48 snapshots
that were sent were taken in.

What 60-second runs on one machine can say is limited: a fault is found only if its
moment comes up, the network is the test program on loopback, and a pass means that no
violation was seen.

#### Before the fix: 300 runs, 10 failed for one reason

- Nine mixes at commit 56be2c3 with the clock offset, before the nodes of a cluster took
  snapshots: 270 runs, 20.4 million operations, 4394 faults. 262 runs passed. The 8 that
  failed all had the `multikey` workload and two or four threads per node, under the mixes
  `asymmetric`, `leader-partition`, `flap` and `all`.
- The mix `snapshot` at commit e626112, with nodes killed and cut off for seconds while
  every shard snapshots after 16 KiB of log: 30 runs, 1.9 million operations, 439 faults,
  20124 snapshots written with the log cut behind them, 351 snapshots sent to a node that
  was behind the logs of the others, 291 of them taken in before the next fault. 28 runs
  passed; the 2 that failed had the `multikey` workload and two threads per node.

All 10 failures had the one reason below, and their histories passed once it was allowed
for. Nothing else was found.

**A command on several keys that was answered with an error could have been applied to
some of its keys.** `MSET` and `DEL` with keys in several shards are refused as a whole when the
node knows that it does not serve one of the shards. When a shard loses its place as the
leader while the command is under way, the part for that shard is refused after the parts
for the other shards were taken into their logs, and the client got the error of the
refused part: `-TRYAGAIN The shard of the key has no leader that serves it right now;
nothing was done, try again`, or the `-READONLY` reply. The other parts were committed all
the same. A client that takes the error at its word sees values it believes were never
written, or keys gone that it believes are there; taken per key, the history is no longer
linearizable.

The server no longer answers such a command: an `MSET` or `DEL` of which one shard
refused its part and another did its part gets no reply and its connection is closed, as
for any write whose outcome is unknown, and the error is sent only when every shard
refused ([Replication](replication.md#commands-on-several-keys)). The test then records
an operation without a reply, which may or may not have taken effect, key by key.

The smallest history that showed it, from a run with two threads per node in which the
leader node was cut off from the others for 1.1 s (seed 1798548853797946838; times in
seconds since the start of the run, the partition lasted from 8.009 to 9.102):

```
8.996 - 9.129  client 25, node 1   MSET key:3 1004034 key:0 1004035 key:4 1004036   -TRYAGAIN ... nothing was done, try again
9.162 - 9.163  client 24, node 1   MGET key:0 key:4                                  nil, 1004036
```

The command that showed it in 4 of 12 runs of 20 to 30 seconds before the fix. In the
first campaign 10 of the 60 runs with the `multikey` workload and two or four threads per
node failed; in the second all 66 such runs passed, 6 of them under `leader-partition`:

```sh
linearizability/run.sh -nodes 3 -node-threads 2 -workload multikey -keys 6 \
    -nemesis partition-leader -duration 30s -recovery 20s
```

## A long run of one cluster

The campaigns are many clusters that live for a minute. The long run of the
[linearizability test](../linearizability/README.md#the-long-run) keeps one cluster of three
real nodes (release build) alive for a given time, under a load that asks for a quarter of
what its clients get out of the cluster, and checks it as it goes:

```sh
linearizability/soak.sh 6h                           # Linux, like the server
make -C linearizability soak-linux SOAK_ARGS=30m     # in the development container
```

- **Load:** eight writers with keys of their own: values of 12 bytes to 16 KiB, counters,
  keys with a time to live, `SET` with `NX` and `XX`, `MSET`, `MGET`, `DEL`, on a set of
  keys that grows to 16000 and shrinks to a quarter of that again and again, under a
  `--max-memory` that the keys reach near the top.
- **Faults**, on average every two minutes: a node killed and started again, stopped and
  continued, the same for the leader, a node kept away until the others have cut their
  logs so that it needs a snapshot, and a node replaced under a new number with
  `MEMBER ADD`, `PROMOTE` and `REMOVE`.
- **Checked with every reply:** a read gives what the last acknowledged write of its key
  left, and a counter is where its increments put it. No history of the run is kept: a
  writer knows what its keys hold, and a key whose write got no reply is left alone until
  it is read back. Short windows of the linearizability test run beside the writers.
- **Checked about every five minutes, with the load standing still:** every key is read;
  `DBSIZE` fits; all nodes have executed the same log entries and hold as many keys in
  every shard; another node is made the leader and every key is read from it too. At the
  end every node is read as the leader.
- **Sampled every 30 seconds:** resident memory, open files, threads, log files and
  snapshot files of every node, and throughput and latency of the load. Each series is
  judged by its trend after a warm-up (the last third against the first, and the slope),
  not by its maximum. Throughput and latency depend on the machine as well, so a load that
  became slower is compared with a new cluster, in turns, before it counts as a failure.
- **The logs of the servers** must hold no line but those a healthy node writes.
- **A machine that stands still** (a container that is paused) is recognised and noted;
  no time limit counts that time.

The checks themselves are tested against a stand-in that is told to do wrong: a run fails
when an acknowledged `SET`, `INCRBY` or `DEL` is dropped, when one node leaves writes out
(by the number of its keys, or by its values once it leads), and when memory grows with
every sample.

**What has been run.** One run of 30 minutes on 2026-12-31, on `main` at 63641ef plus
the long run itself, three nodes of two threads in the Linux development container (Docker
Desktop on an Apple M1 Pro, 8 vCPUs, the data directories on the bind-mounted macOS disk),
`--max-memory` 14 MiB and `--raft-snapshot-bytes` 2 MiB:

- 1,164,464 commands were answered at about 650 a second, a quarter of what the eight
  writers got when nothing held them back; 3,105 of them with `-OOM`. 357 had no reply.
- 14 faults: 3 kills and 4 stops of a node that did not lead, 2 kills and 2 stops of the
  leader, a node kept away twice, which came back by a snapshot both times, and one node
  replaced. After a kill or a stop of the leader no write was answered for 1.4 to 3.1
  seconds; outside of the faults never for more than 0.2.
- No acknowledged write was lost and no counter was off; the nodes were equal at all six
  checks; every key was read from every node as the leader at the end; 120 windows were
  linearizable; no line in the logs was unexpected.
- Between the first and the last third after the warm-up of 5 minutes, open files stayed
  at 36, log files at 4 MiB and snapshot files at 5 MiB per node. Throughput was 650 and
  645 commands a second. The 99th percentile of the latency rose from 27 to 57 ms, close
  to what the verdict allows (twice the first third and 5 ms).
- Resident memory of the highest node rose from 58 to 67 MiB. The runs of three hours below
  show where that ends.

**Three hours, twice.** On 2027-01-01, on `main` at 7a2d634, the same cluster and machine,
two runs at the same time: one without faults that asked for 650 commands a second, one
with faults that asked for 206. Measurements of others stopped both as a whole six times,
for 4 hours and 17 minutes in all, which no limit counts.

- No acknowledged write was lost and no counter was off. 2,004,973 and 1,483,133 commands
  were answered; the nodes were equal at all 37 and 35 checks; 680 and 687 windows of the
  linearizability test had no violation, two of each without a verdict because the clock
  jumped; 77 faults, ten of them a node that came back by a snapshot and ten a node
  replaced.
- **Resident memory levels off.** Without restarts every node was at 53 to 59 MiB in its
  first ten minutes, and from the twentieth minute to the end at 60 to 66 MiB (medians of
  ten minutes, highest sample 68.0). What rises at first is the receive buffers: each
  thread has 1024 of 16 KiB (`--recv-buffers`, `--recv-buffer-size`), which take memory
  when they are first filled. They reached 31.9 of the 32 MiB that two threads have, and
  stopped; the rest of the process stayed at 26 to 31 MiB. A node that is started again
  begins low and fills them again, faster the more it receives.
- Open files, log files and snapshot files were the same in the last third as in the first.
- **Throughput and latency followed the machine, not the age of the cluster.** Without
  faults the 99th percentile went from 259 to 416 ms and throughput from 168 to 107
  commands a second, at a load average of up to 50 on 8 vCPUs. Twice a new cluster with the
  same options ran beside the old one for 20 minutes:

  | Age of the old cluster | Pairs of intervals | 99th percentile, old to new | Throughput, old to new |
  |---|---|---|---|
  | 40 minutes | 30 | 1.15 (0.94 to 1.27) | 0.88 (0.86 to 0.98) |
  | 2.5 hours | 26 | 1.02 (0.95 to 1.30) | 0.91 (0.86 to 1.08) |

  These are medians with their 95% intervals. Two clusters of nearly the same age, 8
  minutes and new, differed as much when they took turns: 1.10 and 0.81.
- Both runs ended as failed, for two things that are no fault of the server and that the
  run judges differently since. Throughput had fallen by more than a fifth, which failed a
  run by itself; now it leads to a comparison with a new cluster. And a leader wrote that
  it gave up because it did not hear from a majority in time, twice without faults and
  seven times with them; a new cluster on the same busy machine wrote it too. That line is
  now expected, and counted in the summary.

**Not shown.** More than three hours, a quiet machine, and nodes on machines of their own.
The comparison in turns has been run on real servers once, for a cluster of 8 minutes; that
it finds a cluster that did become slow is shown only against the stand-in.

## What is tested

Each layer of the server has its own kind of test. Status labels are defined in
[Status and roadmap](roadmap.md#status-labels).

| Layer | Technique | Status |
|---|---|---|
| Protocol | Unit tests at every split point, round-trip property tests, `cargo-fuzz` targets built and run in CI | Implemented |
| Server I/O | Integration tests against the real binary: pipelining, partial reads, tiny receive buffers, large values with a slow reader, disconnects; clients that never read or read late, with the server's memory checked against a bound; the hard limit; a request next to connections that send without end, where what it waited for is counted in commands executed meanwhile and not in time; connections stopped for all the reasons there are, with their input, their end or their loss coming at any time, which must all go on; Miri on the buffer ring; `redis-cli` and go-redis client checks | Implemented |
| Storage interface | Behavioural conformance tests written against the trait and instantiated per implementation | Implemented |
| Storage engine | The same conformance tests; property tests of random set/get/del/expiry/time-advance sequences, with sweep and cleaner steps, against `HashMapStore`; random operations on strings, hashes, sets, lists and sorted sets together, with cleaner and sweep steps, snapshots loaded into another engine and a memory limit, against `HashMapStore`; the test suite under Miri; a bytes-per-key test with an upper bound | Implemented |
| Log and cleaner | Model tests: random sets, overwrites of the same and of another size, deletes, deadline changes, sweep steps, cleaner steps and snapshot steps interleaved over many seeds; after every step every key reads back as the model says, every index entry points at a well-formed log entry, and the live bytes counted per log segment equal a recount. Overwrites of the same size must leave the log byte for byte as it was. A log limited to a few segments refuses writes with an error and recovers. Memory, by the engine's accounting: after a random 90% of the keys are deleted or expire the log shrinks to the live data plus a stated slack; a hot-counter workload does not grow the log; an overwrite-heavy workload with changing sizes reaches a steady state. A step of the cleaner is bounded by its budget, moving an entry during a snapshot serializes its index segment first, and a step serializes at most one. The model test also runs under two thousand seeds in release mode in CI. A server test deletes most keys and checks through `INFO` that the idle server gives the segments back. The parts of the log's dead bytes that `INFO` reports are recounted from the segments after every step of the model test | Implemented |
| Memory limit | Engine: a log with a limit refuses writes when it is full of live data and takes them again after deletes; large items count; a refused write succeeds once the cleaner has released a segment. Server: bursts of overwrites from several connections against a small limit must all succeed (the cleaner runs on demand); a server full of live data refuses writes with `-OOM`, keeps serving reads and takes writes again after deletes; a limit that is too small is a startup error | Implemented |
| Eviction | Engine (`evict_tests`): random operations against a model, where the keys that are missing must be exactly as many as were counted as evicted, none of them held, written by the operation or by the batch in progress, and none without a deadline under `volatile-clock`; memory within the limit at every step; keys in use survive a scan; what sets the mark of use; a write walks two segments at most; the steps of the cleaner come to an end when nothing else happens; everything held ends in a refusal; a large value and an `MSET` are stored whole, or refused with nothing evicted, whatever has to stay; a large value is still there after the next writes; an `MSET` over its own keys is stored whenever it is without a policy; keys with a deadline are found however thinly they are spread; no write under `volatile-clock` copies more than its share; what one step copies for a snapshot is bounded; an allocator that refuses ends in a refusal (`evict_allocator`); snapshots taken under eviction hold exactly the keys of their beginning; without a policy the same results and the same memory as an engine that was never given one. Server (`eviction`): writes of four times the limit from several connections, `volatile-clock`, counters and deadlines, `MSET` and `MSETNX` that fit and that do not, a key with copies on other threads, snapshots loaded into the same and into half the memory, and the combinations of options that are refused. The store of a replicated shard, given a policy, keeps every key over its limit. Hit ratios (`eviction_sim`): the simulated policy stays at or above what its tables show, and the engine within 1.5 points of its simulation. `PROPTEST_CASES=2000` makes the random tests longer. `cargo test -p shardcoredb-storage --release --test eviction_sim -- --ignored --nocapture` prints the tables of [Architecture](architecture.md#eviction) | Implemented |
| Multi-core | A deterministic simulation of several dispatchers with a seeded scheduler, and tests against the real server: random pipelines mixing local, cross-shard and multi-key commands from concurrent connections, compared reply by reply with a model, over many seeds and thread counts (including 16 threads, more than the cores of the CI machine, pinned and not); pipelines, multi-key commands, `DBSIZE`, `INFO` and a snapshot with a restart over 16 shards; clients disconnecting with results pending; signals; the SPSC ring under Miri with several schedules | Implemented |
| Commands on keys of several shards | The simulation [above](#order-of-commands-on-keys-of-several-shards): strict serializability of `MSET`, `MGET`, `DEL`, `EXISTS`, `MSETNX` and the commands on one key over many seeds, with withdrawals, refusals for memory, lost clients and snapshots, and nothing left behind. Unit tests of the rules of a shard (who holds a key, who waits, who gives way, whose age a waiting command inherits) and of deadlines judged by one time. Against the real server on 4 threads: no `MGET` or `EXISTS` sees half of an `MSET` or `DEL`, one of the clients competing with `MSETNX` wins, a pipeline keeps its order, `DBSIZE` counts what has been answered, clients that are lost or closed leave no key held; the server suites with both values of `--multi-key` | Implemented |
| Replication: the per-shard driver | Unit tests of the per-shard driver on hand-driven nodes. A deterministic simulation of a group of replicas that runs that driver: the consensus protocol, write-ahead log, recovery, peer handshake and frames and request queue as they are, on simulated clocks, disks (lost unsynced data, torn writes, renames lost without a directory sync) and network (delay, loss, duplication, partitions), under crashes, power losses, stalls, clock jumps and disks that fail, write short and cannot be read, with one or several shards per node and their leaders kept on one node. Election safety, log matching, commit safety, leader completeness and state machine safety are checked for every shard after every step, convergence and the linearizability of the client history at the end. Log compaction and catching a member up with a snapshot run in most seeds, with the state of every store compared across replicas at every index, also after it was loaded from a snapshot. Bits flipped in a log file before its last sync mark: the member refuses to start and the others violate nothing; from the last sync mark on is the stated limit ([above](#flipped-bits-in-a-log-file)). Bounded apply, apply held by the owner, entries of the time alone, logs synced late, requests handed in after a pass and threads of single shards kept from running, with the ticks they missed given at once or dropped, run in part of the seeds, with every vote looked for on the disk when it is said. What a leader takes to be on its way to each follower is compared after every step with the entries it really sent and that were neither acknowledged nor given up, and no entries are sent beyond the limit; replicas with one rule left out show that the checks fire | Implemented |
| Replication: the server | Against the real binary, with the `replication` feature: a single replicated node across restarts, kills and damaged logs (`replicated_node`), its snapshots and log cuts with kills at every file operation (`replicated_snapshots`), the time and memory rules (`replicated_rules`, `memory_limit`), three nodes on one host through the loss of the leader, refusals, mismatched nodes, expiry and the memory limit (`replicated_cluster`), snapshots sent between nodes with kills on either side (`replicated_transfer`), nodes that listen elsewhere than where they are reached (`replicated_peer_listen`), nodes that are added, promoted and removed, through restarts, a kill while the members are recorded, a name server that is slow or does not know a member, a node that comes back at another address behind its host name and is found by the nodes that went on running, a whole cluster that comes back at other addresses before its names follow (the names are in a file that the test changes, `SHARDCOREDB_TEST_HOSTS`; the rules of looking a name up again, of the turns of two addresses and of a name that does not resolve have unit tests with a resolver of their own in `cluster/names.rs` and `cluster/reach.rs`), a first peer that is set up differently, and a removed leader that is cut off from the node that stays or stopped between its shards (`replicated_membership`), the `MEMBER` commands on three to seven nodes: a cluster moved to other nodes, the refusals, a removal right after another voter has ended, ids and ports that are not taken, what `MEMBER LIST` and `INFO` say on every thread right after a `+OK`, commands on keys and on the members in one write, a node added under a host name that does not exist, a node that was down during two changes, and the nodes ended before a change is proposed, when the first shard has applied it, before another shard follows, while the members are recorded and while a learner takes a snapshot in, and a node that comes back on an emptied directory under the id it had, started to join or as one of a new cluster, beside a node that is behind, beside the leader it had, beside a leader that never counted on it, right after its removal, as a learner, with a part of the log and a restart in it, and ended before `node.meta` says that it has caught up; the founding of a cluster whose third node comes late, ends between its steps, loses its disk before it, or was started with other nodes; and the only founder of a grown cluster that comes back empty (`replicated_member_commands`, the tests `lost_disk`); the existing server suites and the client checks against a single replicated node; go-redis following the leader of three nodes; the [linearizability test](../linearizability/README.md) against three nodes, of which `make check-linux` runs a short campaign. Not covered: power loss, real disks, more than one host ([Replication](replication.md#limits-and-what-has-not-been-verified)) | Implemented |
| Cluster of nodes | Black box: three server processes whose links go through the linearizability test program, under slow links, partitions (also in one direction, of the leader node, and coming and going), kills of the leader node and of a majority, a leader node stopped for longer than an election, stepped clocks, and nodes caught up by a snapshot; clients on single keys, on several shards at once, on counters and on keys with a time to live; every key's history checked for linearizability, counters for lost and doubled increments, refused commands for effects; a node started without its data or on an older copy of it must not go on. The one finding so far is fixed ([above](#what-the-campaigns-have-found)) | Implemented |
| Long run of a cluster | One cluster of three real nodes under a moderate load for a given time, with nodes killed, stopped, kept away until they need a snapshot and replaced with the `MEMBER` commands ([above](#a-long-run-of-one-cluster)): every reply against what its key must hold, all keys read back and the nodes compared with the load standing still, every node read as the leader at the end, memory, open files, threads and files judged by their trend, throughput and latency over time, the servers' logs line by line; the checks fail against a stand-in that drops a write, lets a node differ or grows | Implemented; run for 3 hours so far |
| Hot keys | Unit tests of the sketch (a key read far more than others is found; uniform reads over 250,000 keys promote nothing) and of the rounds that hold a write's reply. Dispatcher tests with hand-overs in a chosen order: a read from a copy needs no round trip; a write is answered only once every copy has it, while a thread that has not seen it may still return the old value; a pipelined read behind a write or a read of the same connection goes to the owner; `DEL`, `PEXPIRE` and a deadline closer than the margin reach the copies; `MSET` and `DEL` over several shards and `MSET` on the owner's shard alone are answered after the copies have the result; a key with a hash tag is copied and written through the shard of its tag; a key read no more loses its copies; copies are not counted by `DBSIZE`. A randomized dispatcher test: one write at a time from random threads, reads from every thread, batches handed over in random order, over 200 seeds; no read dispatched after a write was answered returns an older value, and no reader sees a value go back. The multi-core simulation runs every interleaving a second time with copies made after three reads. Against the server: the same property with readers in pipelines on 4 threads while 2,000 writes come from every thread; `DEL`, `PEXPIRE`, `SET ... PX`, `PERSIST` and `INCR` of hot keys seen on every thread; a snapshot after writes to hot keys restores each key once with its last value; `--hot-keys off` | Implemented |
| Semantics | Differential test: the same seeded random command stream on a pinned Redis and on ShardcoreDB with 4 threads, every reply compared; run in CI with a fresh seed each time | Implemented |
| Snapshot | Engine: random writes, deletes, expiry changes, sweeps, cleaner steps and snapshot steps interleaved over many seeds, the loaded snapshot compared with the model as it was when the snapshot began; a bound on the engine's extra memory during a snapshot. Server: connections writing during `BGSAVE` on several thread counts, restart (also with a different thread count), comparison with a model per connection; the server killed in the middle of a snapshot; heavy writes during a snapshot. Files: truncation at every length and a flipped bit at every position are detected; wrong version and missing files are startup errors | Implemented |
| Mass expiry | An engine test expires a large number of keys that nobody reads and checks that the engine's accounted memory comes back down; another checks that log segments in which everything has expired are dropped by the cleaner without a sweep; a server test checks that expired keys are swept while the server is idle | Implemented |
| Soak | A running server with a memory limit under continuous garbage for a set time ([above](#soak-test-of-the-log-cleaner)): every reply against a model, no refused write, `INFO` self-consistent, a bound on the share of reclaimable dead bytes under load and the cleaner's threshold at rest, process memory within a bound and, in a long run, compared between the middle and the end. A short run in CI | Implemented |
