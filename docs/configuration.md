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
| `--bind ADDR`, `--port PORT` | Address and port to listen on (default `127.0.0.1`, `6379`; port `0` picks a free port). A port that is in use is asked for again every 50 ms for up to two seconds, since the port of a server that has just ended stays in use for a moment; a start that had to wait says so on standard error, with the time and the number of tries, and one that still finds the port in use ends with `cannot listen: Address already in use` and status 1 |
| `--threads N` | Number of threads, each owning one shard: 1 to 256 (default: one per available core). See [Number of threads](#number-of-threads) |
| `--no-pin` | Do not pin threads to cores |
| `--snapshot-dir DIR` | Directory for [snapshots](snapshots.md): `BGSAVE` and `SAVE` write there, and the server loads from there when it starts (default: none, no snapshots) |
| `--recv-buffers N`, `--recv-buffer-size BYTES` | Receive buffers per thread (default 1024 × 16 KiB) |
| `--ring-capacity N` | Capacity, in batches, of the ring between each pair of threads (default 64) |
| `--spin-us MICROS` | How long a thread waiting for results from other threads polls before it sleeps (default 0). The poll ends early when the thread has I/O to handle |
| `--output-buffer-limit BYTES` | Replies a connection may have waiting to be read by its client before the server stops taking requests from it; it resumes at half of this (default 1048576; 0 disables). With `--multi-key atomic`, the keys and values of its commands on keys of several threads count as well until these are answered |
| `--output-buffer-hard-limit BYTES` | Replies waiting to be read above which a connection is closed (default 67108864; 0 disables; must not be below `--output-buffer-limit`). A single reply larger than this cannot be delivered; the commands that list a [hash, a set, a list or a sorted set](commands.md#collections) answer with an error instead |
| `--max-memory BYTES` | Most memory the stored items may take up, divided evenly between the threads (default 0: no limit). See [Memory limit](#memory-limit) |
| `--max-memory-policy POLICY` | What to do with a write that finds its shard full: `noeviction` answers it with `-OOM`, `allkeys-clock` and `volatile-clock` evict other keys for it (default `noeviction`). See [Eviction](#eviction) |
| `--hot-keys on\|off` | Copy the keys that are read far more than others to every thread, which then answers reads of them itself (default `on`; `off` with `--peers`). See [Hot keys](#hot-keys) |
| `--multi-key atomic\|split` | What happens to `MGET`, `MSET`, `DEL`, `EXISTS` and `MSETNX` on keys of more than one thread (default `atomic`; `split` with `--peers`, which refuses `atomic`). See [Commands on keys of several threads](#commands-on-keys-of-several-threads) |
| `--exact-queue-size` | Fail to start instead of running with smaller io_uring queues when the kernel cannot allocate the preferred size; use it when measuring |

`shardcoredb --help` prints the same list, and the [replication options](#replication-options),
which need a build with the `replication` feature.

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
- **What a thread keeps of the batches it has emptied.** The threads pass each other
  operations and results in batches, and a thread keeps batches that were emptied to
  hand them over again, so that steady traffic allocates nothing. It keeps at most 64 of
  them, none that has grown beyond 1 MiB, and no more than 16 MiB in all, which is 64 MiB
  at most for a server of 4 threads; what is beyond that is freed. Batches it was handed
  beyond those it handed over go back to the thread they came from, and count until that
  thread has taken them. A batch keeps the size of the most it has carried, which on a
  replicated shard is everything one turn of the log released for the connections of
  one thread. This memory is not counted in `used_memory`.
- **What a pair of threads costs.** Every thread has a ring to every other thread, of
  `--ring-capacity` slots of 120 bytes: about 7.5 KiB per ordered pair with the default
  capacity, so `N × (N − 1) × 7.5 KiB` in total. That is 1.8 MiB with 16 threads, 7.3 MiB
  with 32, 30 MiB with 64 and over 450 MiB with 256, and it is most of what an idle server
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
  grow a value go on working. With a policy that evicts, the write gets its room from other
  keys instead; see [Eviction](#eviction).
- **Writes across threads** (`MSET` and `MSETNX` on
  [keys of several threads](#commands-on-keys-of-several-threads), with `--multi-key
  atomic`) are stored whole or refused whole, so each shard has to be certain that it has
  room before any of them stores a pair. Such a command is answered with `-OOM` when one
  of its shards has less than about 2 MiB left. With a policy that evicts, each shard makes
  the room first; see [Eviction](#eviction).
- **A restart.** A server starts with the snapshot it has saved if `--max-memory` and
  `--threads` are the same, and no key is evicted for that. The same keys can take more
  memory when they are loaded than they did before, so a shard may be above its share
  afterwards: by less than 2 MiB (two segments of its log) if the share is not more than
  255 MiB, and by less than one more for every further 255 MiB of it
  ([why](architecture.md#log-and-cleaner)). Until enough has been deleted it behaves like a
  full one, and the cleaner can take one segment more while it makes room. A snapshot with
  more in it than the share is refused; with a higher `--max-memory`, or fewer threads, it
  loads.
- **Shares are per shard.** Keys are spread over the shards by hash, so the shares fill
  evenly when there are many keys; a single shard can still be full, and refuse writes to
  its keys, while others have room.

`INFO` reports the limit as `maxmemory` and what is used as `used_memory` and the `log_*`
fields ([INFO fields](commands.md#info-fields)).

### Eviction

`--max-memory-policy` says what happens to a write that finds its shard full:

| Policy | Meaning |
|---|---|
| `noeviction` | The write is answered with `-OOM` (the default) |
| `allkeys-clock` | Keys that have not been used lately are evicted for it, whichever they are; hashes, sets, lists and sorted sets are not |
| `volatile-clock` | The same, but only keys with a time to live are evicted; if there are none, the write is answered with `-OOM` |

The option corresponds to `maxmemory-policy` of Redis, and the prefixes mean what they mean
there. What follows them does not: `clock` says how the keys are chosen, which is neither by
the time of their last use (LRU) nor by a count of their uses (LFU), but by one bit per key
that says whether it has been used since the clock last came by
([how it works, and how it compares](architecture.md#eviction)). So the server does not
accept `allkeys-lru` and the other names of Redis: it refuses to start and names the nearest
policy it has.

```sh
shardcoredb --threads 4 --max-memory 1073741824 --max-memory-policy allkeys-clock
```

- **What it needs.** `--max-memory`, with at least 8 MiB per thread; 32 MiB or more per
  thread is better, because a small share leaves the policy little to choose from. A server
  that is given less does not start.
- **What counts as a use.** Reading the value (`GET`, `MGET`, the counters) and any write
  that finds the key. `EXISTS` and `TTL` do not count, as in Redis.
- **Hashes, sets, lists and sorted sets stay.** Only keys that hold a string are evicted. A
  [collection](commands.md#collections) stays until it is deleted or expires, and writes to it
  make room by evicting strings.
- **When a write is still refused.** If nothing more may be evicted, or if the value would not
  fit even then; in the second case nothing is evicted for it. The largest value is 3 MiB
  smaller than the share of a shard, less what may not be evicted. An
  `MSET` whose pairs do not all fit into a shard is answered with `-OOM`; it never evicts the
  keys it has written for the later ones. After the reply they are keys like any other new
  ones: if a command fills more than about a third of a shard, its first keys can be the next
  to go.
- **Commands on keys of several threads.** With `--multi-key atomic` each thread evicts other
  keys until it has room for its pairs of an `MSET` or `MSETNX`, and the command is refused
  only if one of them may not evict enough. Once a thread has accepted its part, none of the
  keys the command names there is evicted until the command has taken effect; what an `MSET`
  is about to replace may go before that. Commands under way need their room at the same
  time, so many large ones at once can be refused where one is not.
- **Every shard evicts for itself**, when its own share is full. If values differ much in
  size, or [hash tags](commands.md#hash-tags) put many keys on one shard, a shard evicts while
  others have room.
- **Snapshots.** A server that starts again with its own snapshot and the same limit has all
  keys. If loading has taken a little more than the limit, keys are evicted for that once
  something is written or removed, and not before. A snapshot that does not fit into the
  limit is loaded as far as it fits, and a line on standard error says how many keys were
  evicted. With `noeviction` the server does not start with it.
- **Not with `--peers`.** The nodes of a cluster have to hold the same keys, and what is
  evicted depends on the reads a node has seen. A policy that evicts is refused at startup.

`INFO` reports `maxmemory_policy`, `evicted_keys` and `evicted_used_keys`
([INFO fields](commands.md#info-fields)). The policy cannot be changed while the server runs.

On a node started with `--peers` the limit is enforced earlier and by an estimate; see
[A single replicated node](#a-single-replicated-node) and
[Replication: memory](replication.md#memory).

## Running on macOS or an older kernel

On macOS, or any host without a recent Linux kernel, run it in the development container
(Docker required; see [`docker/dev/`](../docker/dev/README.md)):

```sh
PUBLISH=6379 docker/dev/run.sh cargo run --release -p shardcoredb -- --bind 0.0.0.0
redis-cli -p 6379 ping        # from the host
```

## Commands on keys of several threads

Every key belongs to one thread. `MGET`, `MSET`, `DEL`, `EXISTS` and `MSETNX` can name keys
of several, and `--multi-key` says what the server does then. The value is fixed when the
server starts, and `INFO server` shows it as `multi_key`.

- **`atomic`** (the default). Other clients see such a command whole or not at all: an
  `MGET` never returns half of an `MSET`, a `DEL` removes its keys for everybody at once,
  and `MSETNX` works on any keys. Every thread that owns some of the keys holds them for
  the command until all of them do, and only then is the command carried out; a command
  on one key waits for a key that is held. This costs a third message between threads per
  command and thread, and the bookkeeping of the held keys, so these commands are slower
  than with `split`. [How it works](architecture.md#atomic-across-shards).
- **`split`**. Every thread does its part when the command reaches it, each at its own
  time. Another client can see some keys of a `DEL` gone and others still there, an `MGET`
  can return values of different moments, and `MSETNX` on keys of several threads is
  refused with a `CROSSSLOT` error. None of these commands holds a key. One thing does: a
  [transaction](architecture.md#transactions) with `DBSIZE`, `INFO` or `BGSAVE` in it holds
  its keys until it has been carried out, and commands on these keys wait for it. For that
  reason `DBSIZE`, `INFO`, `BGSAVE` and `SAVE` are taken from a pipeline when the commands
  before them have been answered, as with `atomic`.

`--multi-key` also decides which keys a [transaction](architecture.md#transactions) can name:
with `atomic` keys of any threads, with `split` only keys of one thread. The keys it
[watches](architecture.md#watch) count as well.

Commands on one key, and commands whose keys are all on one thread (keys with one
[hash tag](commands.md#hash-tags), or a server with one thread), are the same with both
values, and atomic with both. A server started with `--peers` always splits.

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

*Status: a cluster of nodes, with snapshots.* A server started with `--peers` is a node
of a replicated cluster: every shard is kept in a write-ahead log that is replicated to
the other nodes of `--peers` (see [A cluster of nodes](#a-cluster-of-nodes)). A server
whose `--peers` names it alone is a cluster of one, a **single replicated node** (next
section); what is said there about the log holds for every node of a larger cluster too.
Without `--peers` nothing here applies and the server starts as it always has.

This section is the reference for the options and for what a node does.
[Replication](replication.md) is the guide: how to start three nodes, what a client has to
do, what the cluster guarantees, what happens when a node fails, and what has not been
verified.

### A single replicated node

```sh
shardcoredb --threads 4 --node-id 1 --cluster-id 7 --data-dir /var/lib/shardcoredb \
  --peers 1=127.0.0.1:7000 --cluster-state new
```

`--cluster-state new` belongs to the first start only, as in a larger cluster: every later
start is the same command without it, and then takes only the data directory the node had.
A node that is alone in `--peers` may be one of several by now, if nodes were added to it. If
it lost its directory and were started as new, it would begin another cluster and answer
writes that are lost. The directory has to outlive the process: in a container it belongs on
a volume ([Replication](replication.md#the-data-directory-has-to-outlive-the-process)).

Nothing is replicated to anywhere. The server listens on its peer ports all the same, so
they have to be free and it has to be allowed to use them: a node that once founded a larger
cluster and lost its directory is found there ([Founding a
cluster](replication.md#founding-a-cluster)). What such a server does differently from one
without `--peers`:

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
- **Keys expire by the time of the log.** A write is executed at the time its log entry
  carries. A read sees a key that has run out on the clock as missing, but does not remove
  it; the expiry sweep and the log cleaner remove keys by the time the log has been
  executed up to, not by the clock. A shard that gets no writes while it holds keys with a
  time limit has its time moved by a log entry of its own, about once a second. So the
  memory of a key that has run out is given back up to a second later than without
  `--peers`, `DBSIZE` counts the key for that long, and an idle shard with such keys still
  writes a few bytes to its log every second.
- **`--max-memory` is checked before a write is logged.** A write is answered with `-OOM`,
  and never reaches the log, unless the shard is sure to have room for it and for the
  writes that were taken and are not executed yet. The estimate is cautious: it sets aside
  three megabytes of every shard's share instead of one, counts every write as a new item
  (a write that replaces a value of the same size is refused on a full shard, too), and
  counts keys that have run out until they are removed. Deleting keys makes room at once.
  What is in the log is always stored, and so is a snapshot of it, at the start and when
  another node sends one: after a restart with a smaller `--max-memory` the shards hold
  what their snapshots and logs say, beyond the limit, and take no write that needs room
  until enough keys are gone. If a shard gets no memory at all for a write of its log, the
  server stops with a message that names the shard.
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
  (`snapshot_apply_holds`); `snapshot_backpressure_waits` stays 0.
- **An iteration of a thread's loop takes a bounded part of the work.** The writes of one
  iteration go into log entries of about 256 KiB, and an iteration executes the committed
  entries that add up to as much (one entry at least: a single request can be longer),
  loads at most one piece of a snapshot that another node sends, and copies at most one
  piece of a snapshot that it sends, however much there is; it goes round again without
  sleeping while more is left. A shard that stops executing its log for a snapshot
  therefore stops within 256 KiB of writes. `INFO persistence` gives three figures for
  the iterations during which the thread's shard wrote a snapshot or a snapshot
  travelled to or from it: `snapshot_longest_iteration_usec`, the longest such iteration
  by the clock; `snapshot_longest_iteration_cpu_usec`, the processor time the thread used
  in that same iteration; and `snapshot_longest_work_usec`, the most processor time any
  such iteration used. The last is the work the loop did. Where the first is larger than
  the second, the thread did not run for the difference: its processor went to something
  else, or it waited in the kernel. (In a virtual machine whose own processors are taken
  away by the host, that time can count as used.) One part of an iteration is not bounded
  in bytes: a step of the shard's own snapshot serializes a whole segment of the index, up
  to 3584 keys, whatever the length of their values. With values of 512 bytes that is
  under 2 MiB; with values of 16 KiB it is tens of megabytes in one iteration, and the
  figures above show it.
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

- `--wal-sync interval:MS` is refused; `always` and `never` are there.
- While a shard has more than 4096 log entries that it has not executed yet (many
  connections with long pipelines, on a disk whose syncs are slow), further writes are
  answered `-TRYAGAIN` instead of being made to wait.
- A request longer than about 3.9 MiB is answered with an error: a log entry has to fit
  into a message to another node.
- Replies are not held back for the rest of their pipeline.
- The [output buffer limits](architecture.md#clients-that-do-not-read) hold as on a server
  that is not replicated, although no command on a key is answered before the log has
  been asked, and one turn of the log lets every command run that a connection has sent.
  A new connection gets one such command through at first, and twice as many with every
  reply that turns out to be short, until the server has seen how long its replies are (a
  few turns of the log for the first pipeline of a connection); and a connection is given
  up as soon as what it holds is above the hard limit, between two replies of the same
  turn. Since every command on a key waits here, what [limitations](limitations.md) says
  of results of other threads holds for all of them: a connection that goes from short
  replies to long ones within one pipeline can be above the soft limit by the replies
  then waited for (1024 at most), and is closed if that takes it above the hard limit.

### A cluster of nodes

```sh
shardcoredb --threads 4 --node-id 1 --cluster-id 7 --data-dir /var/lib/shardcoredb \
  --bind 10.0.0.1 --peers 1=10.0.0.1:7000,2=10.0.0.2:7000,3=10.0.0.3:7000 \
  --cluster-state new
```

Every node is started with the same `--peers`, `--cluster-id` and `--threads`, and its own
`--node-id` and data directory. `--cluster-state new` is given at the first start of a new
cluster and at no other, never in a start script: without it a node starts only on the data
directory it had. That first start needs every node up at the same time, once
([Founding a cluster](replication.md#founding-a-cluster)). Afterwards nodes are added, promoted and removed one at a time with the `MEMBER`
commands; see [Changing the members](replication.md#changing-the-members). What a node does on top of what a single replicated node
does:

- **Every shard is replicated on its own.** Thread `i` of a node keeps shard `i`, and talks
  to thread `i` of every other node over connections of its own: it listens on the node's
  peer port plus `i`, **on the address of `--bind`** (the default, `127.0.0.1`, is for nodes
  on one machine), and of every two nodes the one with the lower id makes the connection.
  A connection that fails is made again, after a wait that grows up to 16 ticks.
- **A write is answered once a majority of the nodes has it in its log**, synced under
  `--wal-sync always`, and the node has executed it. A cluster of three goes on through the
  loss of one node; a node that cannot reach a majority answers neither writes nor reads.
- **One node serves clients at a time.** Each shard elects its leader on its own, and the
  nodes then bring the leaders of all shards to the node that leads shard 0, the *leader
  node*. For a moment after an election the leaders can be on different nodes.
- **A node that does not lead a shard says so**, for reads as for writes:
  - `-READONLY Node 2 leads the shard of the key; ...` when another node leads the shard.
    The reply names that node **by its id**, not by an address: `--peers` lists the ports
    the nodes use among themselves, and a client port in it would have to be told to every
    node and kept the same in every data directory. A client that knows the nodes by their
    ids goes to the one named; one that does not tries the next node it knows.
  - `-TRYAGAIN ...` while the node knows no leader for the shard that serves it: during an
    election, on a leader that has lost touch with the majority, on a node that has just
    started.

  Both mean that nothing was done. A command with keys in several shards (`MGET`, `MSET`,
  `DEL`, `EXISTS`) is refused as a whole, before any shard is handed its part, if one of
  its shards is not served by the node. A shard can still refuse its part after the others
  were taken, when leadership changes at that moment (or, for `MSET`, when that shard is
  out of memory). A read is then answered with the error. A write (`MSET`, `DEL`) is
  answered with the error only if every shard refused its part; if some shards have done
  theirs, no error would be true, and the node closes the connection without a reply, as
  for any write whose outcome it cannot report. `DEL` and `MSET` are safe to send again.
  `DBSIZE` reads every shard and is refused like them.
- **`DBSIZE`, `INFO` and `DEBUG KEYS` wait for the writes before them.** They name no key
  and still read what the shards hold, so each shard answers them as it answers a read:
  after the writes it took before, those of the same connection among them, and once it
  has confirmed that it still leads. `DBSIZE` is therefore a count the cluster had while
  the command was under way (shard by shard, like `MGET`). `INFO` and `DEBUG KEYS`
  describe the node that is asked and are answered by every node: where the node does not
  lead a shard, from what it holds of it, without waiting. The sections of `INFO` that
  hold no figure of a shard (`server`, `clients`, `replication`) and the other commands
  without a key (`PING`, `HELLO`, `LASTSAVE`, ...) are answered at once by every node.
- **A write whose outcome the node cannot know gets no reply, and its connection is
  closed.** A leader that has lost the majority, or its place, cannot tell whether a write
  in its log will stand. Once a shard has had operations waiting for an election timeout
  without leading in contact with a majority, it closes the connections of those writes
  without a reply, and answers `-TRYAGAIN` (or `-READONLY`) to the writes that had not
  reached its log and to the reads that waited for it to be confirmed as leader: about two
  election timeouts after the majority was lost, at most. A node that hears from the next
  leader within that time answers its writes by what became of them. The client has to
  treat a closed connection as it treats a timeout: the write may still take effect.
- **`HELLO`** reports `role` `master` on the leader node and `replica` elsewhere, with
  `node_id` and `leader_node_id` (0 while none is known). **`INFO replication`** (also part
  of `INFO` without arguments) has `role` (`master` or `slave`), `node_id`,
  `leader_node_id`, `cluster_nodes`, `cluster_voters`, `cluster_learners`, `members_epoch`, `members_diverged`, `shards_led`, `shards_served`, `shards_ready`,
  `ready`, `shards_catching_up`, `founded`, `founding_waits_for`, one line per shard
  (`shard_0:role=leader,serving=1,leader=1,term=3,commit=120,applied=120,peers_connected=2,ready=1,sending=0,loading=0,catching_up=0,members_epoch=0`),
  one line per member
  (`member_4:addr=10.0.0.4:7000,role=learner,shards=2/2,connected=1,behind=0`),
  `peer_frames_dropped`, and what the members of the shards have counted, added up over
  the shards, as `raft_*` lines. `sending` is the number of nodes the shard is sending a
  snapshot to, and `loading` is 1 while a snapshot of another node arrives. A thread
  publishes the figures of its shard at the beginning of every turn of its loop, which on
  a thread without work is once per tick.
- **`ready:1` says that the node has caught up with its own past.** A node answers `PING`
  as soon as its threads run, which on a node of a cluster is before it has heard from
  the others; until then a command on a key is answered `-TRYAGAIN`. A shard is ready
  (`ready=1` in its line, counted in `shards_ready`) when it knows a leader (on the node
  that leads it: when it serves it), has executed its log up to the entry that was known
  to be committed when it first knew a leader after the start, and is not waiting for a
  snapshot of another node; `ready:1` says that every shard of the node is. From then on a
  command on a key is served or answered with the node that serves it (`-READONLY`).
  `ready` goes back to 0 while a shard has no leader or is being sent a snapshot. It does
  not say that the node has everything the leader has: compare `commit` and `applied` of
  the shard's line on both nodes for that, to within a tick: a thread publishes these figures
  at the beginning of a turn of its loop, so a write that the leader has just acknowledged
  may not be counted in its `commit` until the thread's next turn, a tick later at most. Clients and scripts that start nodes wait for
  `ready:1` instead of sending a command until it is taken.
- **A node that is set up differently is refused.** Nodes compare their cluster id, their
  number of threads, the rule that assigns keys to shards and the snapshot format when they
  connect. A node that finds a difference closes the connection and writes the difference
  to its error output, with its own value and the other node's. A node that has not been
  accepted by any other node since it started then stops with that message: it takes
  itself for the one that is set up wrongly. If that start was the first on its data
  directory, the node removes what it wrote there before it ends, so that the directory is
  as it was found and the node can be started again with the right settings. Of two nodes
  that meet first and differ, both stop.
- **A node that was down catches up from the logs of the others** when it starts again;
  until it has heard from a leader it executes nothing of its own log and answers
  `-TRYAGAIN`.
- **A node that is too far behind for the logs is sent a snapshot.** Every node snapshots
  its shards and cuts their logs short on its own (see
  [A single replicated node](#a-single-replicated-node)), so the leader may no longer have
  the entries that a node needs which was down for long, or which starts for the first
  time when the others have run for a while. (A node that had been part of the cluster
  and comes back with an emptied data directory, or a copy of an older one, is another
  matter: it is not started, or stops when the leader shows that it has lost entries, or
  gives no vote until it has caught up; see
  [What does not change](replication.md#what-does-not-change).) It then sends that node
  the snapshot file of the shard, in pieces of 64 KiB between its other messages and
  only as fast as the node takes them. The file is read through the thread's io_uring:
  the thread asks for a piece and goes on with its other work until the piece is there,
  so the disk never holds it up, and two nodes can be sent their snapshots at the same
  time. The node gives up its store for the shard when the first piece arrives (and a
  snapshot of its own that it is writing just then), loads the keys as the pieces come,
  one piece per iteration of its loop, and goes on from the snapshot once its file is on
  the disk (written, synced, renamed, directory synced; the shard's thread does not wait
  for any of it). Its older snapshot and log stay until then: a node that
  goes down in the middle starts from what it had and is sent the snapshot again, and a
  leader that goes down in the middle sends it again when it is back. A snapshot that
  does not arrive whole, or is not this shard's, is dropped and asked for again.
  `raft_snapshots_sent`, `raft_sends_failed`, `raft_loads_begun`, `raft_loads_done` and
  `raft_loads_failed` of `INFO replication` count them. A node that is sent pieces faster
  than it loads them, or than its disk takes them, keeps about 4 MiB of them per shard in
  memory: beyond that it stops reading from the other nodes until it has worked them off,
  and the sender waits. Meanwhile it tells the node that sends the snapshot at every tick
  that it is there, so that a leader that needs it for a majority does not take it for
  gone. Everything that is done to the file of a snapshot that arrives, each write
  included, is done by a thread of its own, one per shard: on a busy disk the kernel makes
  even a write into the page cache wait.
- **Keys expire by the time of the log, the same on every node.** No node removes a key by
  its own clock: a write finds a key expired by the time of its log entry, and the expiry
  sweep and the log cleaner of every node go by the time the log has been executed up to,
  which the leader moves about once a second on a shard that gets no writes. A node that
  takes over holds the keys and the deadlines the leader before it held.
- **`--max-memory` is checked by the leader**, as on a single replicated node, and should
  be the same on every node: the nodes tell each other their limit when they connect, a
  node whose limit differs is named once in a warning, and `INFO replication` shows the
  limits (`max_memory`, `node_N_max_memory`, `max_memory_mismatches`). The other nodes store what the log says; one with less room
  (a smaller limit, more of its log not cleaned yet) goes beyond its limit rather than
  differ, and when it leads it refuses the writes that need room. The same holds for what
  a new leader finds in its log from the leader before it.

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
| `--peers ID=HOST:PORT,...` | Every node of the cluster, this one included. `HOST` is a host name or an IP address (an IPv6 address in brackets: `2=[::1]:7000`). `PORT` is the first port of the node's peer port range: thread `i` of a node listens for the other nodes on `PORT + i`, on the address of `--bind`, unless `--peer-listen` says otherwise. Host names are looked up when the server starts, which waits for the answers; the first start (`new` or `join`) is refused if one is not found, a later start says so and looks again while it runs. The name of a node that becomes a member later, and every name while the server runs, is looked up on a thread of its own, so that a slow name server holds up no client. While a node is not connected, its name is looked up again every 5 seconds and the next connection goes to the address it has then, so a node that comes back at another address behind the same name is found without a restart of the others ([replication](replication.md)) |
| `--peer-listen ADDR:PORT` | Where this node listens for the other nodes, if that is not where `--peers` says it is reached: thread `i` listens on `ADDR` at `PORT + i`. `ADDR` is an IP address of the machine (an IPv6 address in brackets), or `0.0.0.0` or `[::]` for all of them; a host name is refused. For a node behind a proxy or a port mapping, or one that listens on every address. It concerns this node alone: the other nodes are not told it, `node.meta` does not record it, and it may change between starts. The range is checked like those of `--peers`: it ends at 65535 at the latest, does not contain the client port where the two addresses can be the same, and does not overlap the range of another node that `--peers` names at `ADDR`. Default: the address of `--bind`, at the port of this node's entry in `--peers` |
| `--node-id N` | This node's id, 1 or higher; one of the ids of `--peers`. Required with `--peers` |
| `--cluster-id ID` | A number that all nodes of one cluster share, and that tells it apart from another cluster. Required with `--peers` |
| `--data-dir DIR` | Directory for the logs and snapshots of the node. Required with `--peers`. One server at a time runs on it: a server holds an exclusive lock on the file `LOCK` in it for as long as it runs. `--snapshot-dir` is refused together with `--peers` |
| `--cluster-state new\|existing\|join` | `new`: this is the first start of a new cluster, the data directory is empty or missing (it is created) and becomes this node's; refused on the directory of a node whose cluster is founded. The cluster begins when every node of `--peers` is up ([Founding a cluster](replication.md#founding-a-cluster)). `existing` (the default): the node starts only on the data directory it had; an empty or missing one is refused, because a node that lost its data cannot rejoin. That goes for a node that is alone in `--peers` too. `join`: the first start of a node that a running cluster is to add, on an empty or missing data directory, with `--peers` naming it and nodes of the cluster; it holds nothing until it is added (see [Replication](replication.md#changing-the-members)) |
| `--wal-sync always\|interval:MS\|never` | When the log is synced to the disk: before a write is answered, at most every `MS` milliseconds, or never (default `always`). `interval:MS` is not available yet. Not recorded in `node.meta`: give every node the same. What `never` risks in a cluster is under [Replication](replication.md#--wal-sync) |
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
- `--multi-key atomic` is refused with `--peers`, and `--multi-key` is `split` with it:
  every shard carries out its part of a command through its own log.
- There are no transactions with `--peers`: every command after `MULTI` is refused, and so
  are `EXEC` and `WATCH`.
- `--hot-keys on` is refused with `--peers`, and `--hot-keys` is `off` by default with it:
  a thread would answer a read from its copy of a [hot key](#hot-keys) without asking the
  shard's group whether the copy is current.
- The build has to be the io_uring one (Linux), with the `replication` feature.

**`node.meta`.** The logs in a data directory are only valid for the node that wrote them,
with its number of threads: unlike a [snapshot](snapshots.md), a log cannot be loaded by a
server with another `--threads`. On its first start with a data directory a server that
replicates writes the file `node.meta` there: the cluster id, the node id, the number of threads, the rule
that assigns keys to shards, the versions of the log, log entry and snapshot formats,
the list of peers the node began with, and the members of the cluster as the node last
knew them, closed by a checksum; not where the node listens (`--peer-listen`), which is
not part of what the node is. It is written again when the members change. The file is written under the name `node.meta.tmp`,
synced and renamed, so a server that dies while writing it leaves a directory that the next
start treats as new.

Everything the server can check by itself is checked before the directory is created or
written: the options, the lock, `node.meta`, the `io_uring` setup, the client and peer
ports, the host names of `--peers`. A start that is refused does not write the file and
does not create the directory; in a directory that exists it changes nothing but `LOCK`. A `node.meta` that is there is compared with
the command line and the build on every start:

- **A difference in what the node is refuses the start**, with a message that names every
  value that differs, as given for this start and as found in the file: the cluster id, the
  node id, `--threads` and the formats. Changing them for an existing data directory is not
  supported. The timing and `--wal-sync` options are not recorded and may change between
  starts.
- **`--peers` is not compared after the first start.** The members are then those of the
  data directory. A list that differs from them is said in a warning, and its addresses are
  tried for nodes the directory does not know and for members that are not reached at the
  address the members have for them.
- **A damaged file refuses the start.** The file is text and can be read, but it is not
  meant to be edited: a file that is not exactly what the server wrote, checksum included,
  is damaged.
