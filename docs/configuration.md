# Server options

The server is configured from the command line only; there is no configuration file yet.

The server needs Linux with kernel 6.0 or later.

```sh
cargo run --release -p shardcoredb -- --port 6379
```

The server listens on `127.0.0.1` unless `--bind` says otherwise; there is no
authentication, so do not expose it to an untrusted network.

By default the server starts one thread per available core and pins each to a core.
`--threads N` sets the number of threads, which is also the number of shards; `--no-pin`
leaves the threads unpinned. `SIGINT` or `SIGTERM` stops the server.

| Option | Meaning |
|---|---|
| `--bind ADDR`, `--port PORT` | Address and port to listen on (default `127.0.0.1`, `6379`; port `0` picks a free port) |
| `--threads N` | Number of threads, each owning one shard: 1 to 256 (default: one per available core). See [Number of threads](#number-of-threads) |
| `--no-pin` | Do not pin threads to cores |
| `--snapshot-dir DIR` | Directory for [snapshots](snapshots.md): `BGSAVE` and `SAVE` write there, and the server loads from there when it starts (default: none, no snapshots) |
| `--recv-buffers N`, `--recv-buffer-size BYTES` | Receive buffers per thread (default 1024 × 16 KiB) |
| `--ring-capacity N` | Capacity, in batches, of the ring between each pair of threads (default 64) |
| `--spin-us MICROS` | How long a thread waiting for results from other threads polls before it sleeps (default 0). The poll ends early when the thread has I/O to handle |
| `--output-buffer-limit BYTES` | Replies a connection may have waiting to be read by its client before the server stops taking requests from it; it resumes at half of this (default 1048576; 0 disables) |
| `--output-buffer-hard-limit BYTES` | Replies waiting to be read above which a connection is closed (default 67108864; 0 disables; must not be below `--output-buffer-limit`). A single reply larger than this cannot be delivered |
| `--max-memory BYTES` | Most memory the stored items may take up, divided evenly between the threads (default 0: no limit). See [Memory limit](#memory-limit) |
| `--hot-keys on\|off` | Copy the keys that are read far more than others to every thread, which then answers reads of them itself (default `on`; `off` with `--peers`). See [Hot keys](#hot-keys) |
| `--exact-queue-size` | Fail to start instead of running with smaller io_uring queues when the kernel cannot allocate the preferred size; use it when measuring |

`shardcoredb --help` prints the same list, and the [replication options](#replication-options),
which cannot be used yet.

## Number of threads

`--threads` takes 1 to 256; a larger number is a startup error. The intended setting is the
default, one thread per core the process may use.

- **More threads than cores.** The server starts and works: thread `i` is pinned to core
  `i` modulo the number of available cores, so several threads share a core, and a line on
  standard error says so. Nothing is gained by it, since threads on one core take turns,
  and a thread that polls (`--spin-us`) then keeps another from running. With `--no-pin`
  the scheduler places the threads and nothing is printed. The tests run 16 threads on
  fewer cores, pinned and not; 32 and 64 threads on 8 cores have been run with the same
  tests.
- **What a thread costs.** Three file descriptors (a listening socket, an io_uring and an
  eventfd); the receive buffers, 16 MiB by default, which take memory only as they are
  used; one spare log segment of 1 MiB, counted in `used_memory` from the start; and about
  84 MiB of address space.
- **What a pair of threads costs.** Every thread has a ring to every other thread, of
  `--ring-capacity` slots of 96 bytes: about 6 KiB per ordered pair with the default
  capacity, so `N × (N − 1) × 6 KiB` in total. That is 1.5 MiB with 16 threads, 6 MiB
  with 32, 24 MiB with 64 and over 300 MiB with 256, and it is most of what an idle server
  with many threads holds. A smaller `--ring-capacity` reduces it.
- **Limits.** The limit on open files is the first one reached: the server holds
  `3 × N + 3` descriptors before the first client connects (771 with 256 threads), and
  every connection takes one more, so raise `ulimit -n` accordingly. A server that cannot
  open its descriptors does not start. No locked memory is needed (`ulimit -l` does not
  matter on the kernels the server supports).

## Memory limit

`--max-memory BYTES` limits what the stored items take up. Every thread's shard gets an
equal share, rounded down to whole megabytes, and at least 4 MiB per thread is required
(the server refuses to start with less).

- **What counts.** The segments of a shard's log, 1 MiB each, with whatever they hold:
  live items, items that were deleted or replaced and not yet collected, and unused space.
  Also the items too large for the log (over 4096 bytes). One segment of every share is
  kept for the log cleaner, so a shard takes one megabyte less than its share.
- **What does not.** The index (about 12 bytes per key), the buffers of connections and of
  a snapshot in progress, and the rest of the process. Leave room for them: the limit is
  not a limit on the resident memory of the process.
- **When a shard is full.** A write that needs room first makes the log cleaner reclaim
  what deleted and replaced items have left behind. If there is nothing to reclaim, the
  write is answered with `-OOM` and changes nothing. A segment with less than 4096 dead or
  unused bytes is not worth reclaiming, so a full shard can hold that much in every
  segment (see [Limitations](limitations.md)). Reads, deletes and writes that do not
  grow a value go on working. Nothing is evicted (`maxmemory_policy` is always
  `noeviction`).
- **Shares are per shard.** Keys are spread over the shards by hash, so the shares fill
  evenly when there are many keys; a single shard can still be full, and refuse writes to
  its keys, while others have room.

`INFO` reports the limit as `maxmemory` and what is used as `used_memory` and the `log_*`
fields ([INFO fields](commands.md#info-fields)).

## Running on macOS or an older kernel

On macOS, or any host without a recent Linux kernel, run it in the development container
(Docker required; see [`docker/dev/`](../docker/dev/README.md)):

```sh
PUBLISH=6379 docker/dev/run.sh cargo run --release -p shardcoredb -- --bind 0.0.0.0
redis-cli -p 6379 ping        # from the host
```

## Hot keys

With one shard per thread, every read of a key is executed by the thread that owns it, so a
key that most clients read puts its load on one thread, and reads arriving on the other
threads each make a trip to the owner and back. With `--hot-keys on` (the default) each
thread counts a sample of the `GET`s it executes, and copies the few keys of its shard that
are read far more than the others to every other thread, which answers `GET` of those keys
from its copy. The design is in [Architecture: hot keys](architecture.md#hot-keys).

- **Writes wait for the copies.** A write to a copied key (`SET`, `DEL`, `INCR`, `EXPIRE`,
  ...) is answered only once every thread has the new value, so after its reply no thread
  returns an older one. Such a write costs one more round trip to every other thread.
  Keys written more than once per 32 reads lose their copies and are not copied again for
  the next 64 windows of the sketch (a window is 32,768 reads executed by the owner).
- **Bounded.** At most 16 keys per shard are copied, with values of up to 4096 bytes, so a
  thread holds at most `16 × (threads − 1)` copies. Copies are not counted in
  `used_memory` or by `--max-memory`; `INFO stats` reports them (`hotkeys_copies`,
  `hotkeys_copy_bytes`).
- **Not stored.** Copies are not keys: `DBSIZE`, `INFO keyspace` and snapshots do not see them.
- **Off.** `--hot-keys off` turns detection and copies off; every read goes to the key's
  owner as before. With one thread there is nothing to copy to.

`INFO stats` reports `hotkeys_copied` (keys copied out by their owners), `hotkeys_copies`,
`hotkeys_copy_bytes`, `hotkeys_copy_hits` (reads answered from copies) and
`hotkeys_held_writes` (writes held until the copies had them). `DEBUG COPY key` tells whether
the thread of the connection would answer a read of `key` from a copy.

## Replication options

*Status: a single node.* The nodes of a cluster cannot talk to each other yet. A server
whose `--peers` names it alone runs as a **single replicated node** (see below). With more
nodes in `--peers` the options are read and checked, and an existing data directory is
compared with them; the server then **refuses to run**, with a message that says so, and
writes nothing. It does not serve under the name of a cluster whose other nodes it cannot
reach. Without `--peers` nothing here applies and the server starts as it always has.

### A single replicated node

```sh
shardcoredb --threads 4 --node-id 1 --cluster-id 7 --data-dir /var/lib/shardcoredb \
  --peers 1=127.0.0.1:7000
```

Nothing is replicated to anywhere, and no peer port is listened on. What such a server does
differently from one without `--peers`:

- **Every shard has a write-ahead log** in `<data-dir>/shard-<i>/`. A command that writes
  is put into the log of its shard, and is executed and answered once its log entry is
  written and synced to the disk (`fdatasync`). What several connections write while a sync
  is under way goes out with the next one, so the cost of a sync is shared. With
  `--wal-sync never` a write is answered once its entry is written to the file, and the
  operating system decides when the file reaches the disk: what was answered survives the
  end of the server process, but can be lost if the machine loses power or crashes. The
  server says so when it starts.
- **Reads wait their turn.** A read is answered after the writes the shard took before it,
  never from a state that an unanswered write has not reached.
- **Every shard snapshots on its own**, into the same directory, as
  `snap-<log entry>-<term>.scdb`: when the segment of its log that it writes to has
  `--raft-snapshot-bytes` bytes, and when `BGSAVE` or `SAVE` asks every shard. Once a
  snapshot is on the disk (file synced, renamed, directory synced), the shard goes on in a
  new log file, removes the files of the log before it and the snapshot before, and drops
  the entries before the snapshot from memory except the last `--raft-snapshot-bytes` of
  them (64 MiB at most). So the disk holds a snapshot of the shard and the log since, and
  both that log and the memory for it are bounded by the setting, not by the number of
  writes. At most two shards of a node write a snapshot at the same time. `SAVE` is
  answered when every shard has its snapshot; a shard that holds nothing its last snapshot
  does not answers at once. `LASTSAVE` is the oldest of the times at which the shards'
  last snapshots began (the start of the server before the first).
- **A snapshot does not make the thread wait for the disk.** A server without `--peers`
  makes a write wait when writes change keys faster than the disk takes the copies of their
  old values ([limitations](limitations.md)). A replicated shard stops executing its log
  instead while more than the limit is waiting (a 32nd of the store, at least 8 MiB): the
  thread goes on taking requests, writing the log and answering reads, the writes it has
  taken are answered when the disk has caught up, and beyond 4096 entries that wait to be
  executed further writes are answered `-TRYAGAIN`. `INFO persistence` counts those stops
  (`snapshot_apply_holds`) and gives the longest iteration of a thread's loop while its
  shard wrote a snapshot (`snapshot_longest_iteration_usec`);
  `snapshot_backpressure_waits` stays 0. One iteration still executes what it has begun:
  up to 1024 log entries or 1 MiB of them, whatever they copy.
- **A restart restores each shard from its newest snapshot and the log behind it**, before
  the server accepts connections: every write that was answered is there, and the time a
  restart takes follows the log since the last snapshot, not the number of writes ever
  made. What a crash left of a write that was under way is cut off, and so is a snapshot
  file that was not completed. Keys keep the deadlines they were given. The server says per
  shard what it loaded and how many log entries it executed. A snapshot file that does not
  read is passed over for the one before it, with a message; since the log is cut behind
  the newest, the start is then usually refused.
- **A damaged log is refused, not repaired.** The end of a log that a crash cut short is
  cut off at the start. A log that does not read at a place that had been synced before
  later records were written is something else: the server does not start, names the file
  and the offset, and leaves the files as they are for an operator to look at. (With
  `--wal-sync never` little of a log is known to have been synced, and more of it counts
  as an end that a crash may have left.) Log files written before the log format had
  sync marks are refused as well.
- **A log that cannot be written stops the server**, with a message that names the shard
  and the error. Nothing that was answered is lost; start the server again when the disk
  can be written.

What is missing for now, each refused or said rather than done halfway:

- `--max-memory` is refused together with `--peers`.
- `--wal-sync interval:MS` is refused; `always` and `never` are there.
- While a shard has more than 4096 log entries that it has not executed yet (many
  connections with long pipelines, on a disk whose syncs are slow), further writes are
  answered `-TRYAGAIN` instead of being made to wait.
- A request longer than about 3.9 MiB is answered with an error: a log entry has to fit
  into a message to another node.
- Replies are not held back for the rest of their pipeline, and the first requests of a
  new connection are all taken before the size of their replies is known: the
  [soft limit](architecture.md#clients-that-do-not-read) pauses such a connection only once replies have come
  back, and the hard limit still closes it.

**The default build does not include the replication crate.** The server is built without
it unless the `replication` feature is on:

```sh
cargo build --release -p shardcoredb --features replication
```

A build without the feature still reads the options, and refuses to start with `--peers`
with a message that names the feature; it does not look at the data directory.

`--peers` is what turns replication on; every other option of this table is refused
without it.

| Option | Meaning |
|---|---|
| `--peers ID=HOST:PORT,...` | Every node of the cluster, this one included. `HOST` is a host name or an IP address (an IPv6 address in brackets: `2=[::1]:7000`). `PORT` is the first port of the node's peer port range: thread `i` of a node listens for the other nodes on `PORT + i` |
| `--node-id N` | This node's id, 1 or higher; one of the ids of `--peers`. Required with `--peers` |
| `--cluster-id ID` | A number that all nodes of one cluster share, and that tells it apart from another cluster. Required with `--peers` |
| `--data-dir DIR` | Directory for the logs and snapshots of the node; created if it does not exist. Required with `--peers`. `--snapshot-dir` is refused together with `--peers` |
| `--wal-sync always\|interval:MS\|never` | When the log is synced to the disk: before a write is answered, at most every `MS` milliseconds, or never (default `always`). `interval:MS` is not available yet |
| `--raft-tick-ms MS` | Length of one tick, the unit of the two options below (default 100) |
| `--raft-election-ticks N` | Ticks without a leader after which a node asks to be elected (default 10); greater than `--raft-heartbeat-ticks` |
| `--raft-heartbeat-ticks N` | Ticks between the heartbeats of a leader (default 1) |
| `--raft-snapshot-bytes BYTES` | Bytes of log after which a shard writes a snapshot and cuts its log short behind it (default 67108864, 64 MiB). Also the most a shard keeps in memory of the log before its last snapshot, and, below 64 MiB, the step in which the space of a log file is reserved (1 MiB at least) |

```sh
shardcoredb --threads 4 --node-id 1 --cluster-id 7 --data-dir /var/lib/shardcoredb \
  --peers 1=10.0.0.1:7000,2=10.0.0.2:7000,3=10.0.0.3:7000
```

**What is checked.** An error names the option and the value.

- Node ids are 1 or higher and no id is given twice; `--node-id` is one of them.
- Every host and port can be read. With `N` threads a node takes the ports `PORT` to
  `PORT + N - 1`, which must end at 65535 or below. Nodes that `--peers` gives the same host
  are taken to share a machine: their ranges must not overlap, and none of them may contain
  the client port (`--port`) when the host is this node's. With `--port 0` the client port
  is not known in advance and is not compared.
- `--raft-election-ticks` is greater than `--raft-heartbeat-ticks`, and neither they nor
  `--raft-tick-ms` are 0.
- An even number of nodes is allowed, with a line on standard error: such a cluster stays
  available through the loss of no more nodes than a cluster of one node fewer.
- `--hot-keys on` is refused with `--peers`, and `--hot-keys` is `off` by default with it:
  a thread would answer a read from its copy of a [hot key](#hot-keys) without asking the
  shard's group whether the copy is current.
- The build has to be the io_uring one (Linux), with the `replication` feature.

**`node.meta`.** The logs in a data directory are only valid for the node that wrote them,
with its number of threads: unlike a [snapshot](snapshots.md), a log cannot be loaded by a
server with another `--threads`. On its first start with a data directory a server that
replicates writes the file `node.meta` there: the cluster id, the node id, the number of threads, the rule
that assigns keys to shards, the versions of the log, log entry and snapshot formats, and
the list of peers, closed by a checksum. The file is written under the name `node.meta.tmp`,
synced and renamed, so a server that dies while writing it leaves a directory that the next
start treats as new.

A start that is refused because a cluster of several nodes is not available yet does not
write the file, and leaves a directory without one as it is. A `node.meta` that is there is compared with
the command line and the build on every start:

- **Any difference refuses the start**, with a message that names every value that differs,
  as given for this start and as found in the file. Changing `--threads`, the ids, or the
  host or port of any peer of an existing data directory is not supported. The order of the
  nodes in `--peers` does not matter, and the timing and `--wal-sync` options are not
  recorded and may change between starts.
- **A damaged file refuses the start.** The file is text and can be read, but it is not
  meant to be edited: a file that is not exactly what the server wrote, checksum included,
  is damaged.
