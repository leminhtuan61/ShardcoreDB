# Limitations

ShardcoreDB is in early development and is not ready for production. This page lists what it
does not do: first what is deliberately left out of version 0.1.0, then the known limits
of the code on `main`, then those of a [replicated cluster](#replication).

## Not in version 0.1.0

- Lua scripting, and a cluster mode in the sense of Redis Cluster (slots, `-MOVED`, keys
  spread over nodes).
- Replication in the default build. It exists behind the cargo feature `replication`, to
  be tested and measured, with limits of its own ([below](#replication)).
- Data types other than strings, hashes, sets, lists and sorted sets: no streams. Time
  limits on the fields of a hash, `HSCAN`, `SSCAN` and `ZSCAN`, the commands on several sets or
  sorted sets, changes in the middle of a list, ranges of a sorted set by member, and commands
  that wait for an element.
- RESP3.
- Durability beyond point-in-time snapshots, without `--peers` (no append-only file; the
  write-ahead log belongs to replication).
- Authentication and TLS.

## Current limitations of the code on `main`

- **Commands on keys of several shards** (`MGET`, `MSET`, `DEL`, `EXISTS`, `MSETNX`) are
  atomic with `--multi-key atomic`, the default, and what that does not cover is this:
  - A snapshot is exact per shard and the shards start it at different moments, so it can
    hold some pairs of an `MSET` that had not been answered when `BGSAVE` arrived and not
    the others. One that had been answered, or that the same connection sent first, is in
    it whole.
  - `DBSIZE` and `INFO` ask every shard at its own moment. They count every command that
    has been answered, but can count half of one that has not.
  - A time limit that runs out while such a command is under way is judged by one time on
    all shards, but a shard whose clock is ahead of that time may have dropped the key
    already and then counts it as missing. The difference is the time the command takes to
    reach the shard and get its turn there. The other way round, an `MGET` that has to wait
    on one shard can return a value of another shard whose time limit has run out since the
    `MGET` was sent, although a `GET` in between has already found that key gone.
  - With `--max-memory` and no [policy that evicts](configuration.md#eviction), a write
    across shards is refused with `-OOM` when one of its shards has less than about 2 MiB
    left, although a write on one shard still fits: whether there is room has to be certain
    before any shard stores anything. With a policy each shard evicts other keys for it. If
    one shard then refuses, the others have evicted for nothing.
  - A `GET` of a [hot key](configuration.md#hot-keys) answered from a thread's copy has
    the window described below, as before: the owner takes the copies back before it
    accepts a multi-key write, which closes the window for those writes only.
  - They are slower than with `--multi-key split`: a third message per thread, and keys
    held in between. `MSET` of 16 keys reaches 0.80 of the throughput of `split` on 2 cores and
    0.88 on 4, `MGET` of 16 keys 0.81 and 0.86
    ([measured](benchmarks.md#what-atomic-commands-across-shards-cost)).
  - **Commands that write the same few keys run one at a time**, however many clients send
    them, and each takes two trips between threads during which the others wait. On 4
    threads 64 clients that all `MSET` the same 8 keys got 1,500 to 1,600 commands per
    second, where `split` did 7,600 without a pipeline and 106,000 with 16 commands in
    one. That was on a busy machine (8 cores, load 27, no CPU limit), where a thread that
    is woken waits for a core; a quiet machine has not been measured. Commands on
    different keys, and commands that only read, do not wait for each other.
  - **A thread that is held up also holds up writers on other threads.** While one thread
    is busy with a long command, or waits for the disk during a snapshot, the commands
    across shards that need it stay undecided and keep their keys on the other threads:
    writes of these keys wait, and reads of those the command writes. With `split` only
    commands that need the busy thread wait.
  - The keys and values of such a command count towards `--output-buffer-limit` until it is
    answered, so a pipeline of large `MSET`s is paused earlier than with `split` (16
    commands of 16 values of 4096 bytes, not 85, with the default).
- **Transactions** (`MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`) can have keys of any shards with
  `--multi-key atomic`. They differ from those of Redis
  ([all differences](architecture.md#differences-from-redis)):
  - A transaction holds at most 16,384 commands, where each key of a command on several keys
    and each watched key counts as one, and 16 MiB. A connection can watch as many keys.
  - A watched key that expires just while its transaction is carried out can be missing for a
    `GET` in it.
  - With `--max-memory`, `EXEC` is refused with `-EXECABORT` when one of its shards may not
    have the memory for all its writes: when it has less than about 2 MiB left, and with no
    credit for what the transaction deletes or writes over. With a policy that evicts it
    evicts other keys first, and refuses only if it may not evict enough.
  - `MSETNX` on keys of several shards is refused in one.
  - `DBSIZE` and `INFO` in one count all its writes, also those that come after them.
  - A snapshot can hold what a transaction wrote on some shards and not what it wrote on
    others, if it starts while the transaction is under way.
  - A shard carries out its share without a break, and other clients of that thread wait
    meanwhile. How long that takes at the limit has not been measured.
  - With `--multi-key split` all keys, the watched ones included, have to be on one shard. With `--peers` there are no
    transactions: every command after `MULTI` is refused, and so is `WATCH`.
- **With `--multi-key split`** these commands are split by shard and are **not atomic
  across shards**, only within each shard: another client can see some keys of a `DEL`
  gone and others still present, and an `MGET` can return values from different moments.
  `MSETNX` with keys on more than one shard is refused with a `CROSSSLOT` error. Keys that
  share a [hash tag](commands.md#hash-tags) are on one shard, and a command on them is
  atomic with either value.
- Replies on one connection are always in request order, and the commands one connection
  sends for one key take effect in the order it sent them. There is no ordering between
  shards.
- The key-to-shard hash is seeded, so a client cannot compute a key's shard with plain xxh3;
  `DEBUG SHARD key` reports it.
- Without `--snapshot-dir` nothing is written to disk. With it, writes made after the last
  snapshot are lost when the server stops: there is no automatic save, no append-only log
  and no replication. (A server started with `--peers`, as a
  [single replicated node](configuration.md#a-single-replicated-node) or as a node of a
  [cluster](configuration.md#a-cluster-of-nodes), does keep a write-ahead log and
  replicates it, and snapshots each shard on its own to cut the log short; it is there to
  be tested and measured.)
- A command is executed whole, and its thread serves nobody else meanwhile, on any of its
  connections or for other threads. For most commands that is microseconds, but one command
  can be large: an `MSET` of 16 MiB with 400,000 short pairs takes the time of 400,000
  writes, and a `SET` of 16 MiB that of copying the value. Receiving such a command does not
  hold up the others for that long, since they are served between its parts; only the check
  of its arguments when the last part has arrived goes through the whole command once.
- `SAVE` does not block other clients, unlike in Redis: it only delays its own reply until
  the snapshot is complete.
- A snapshot is not one instant across shards (see [Snapshots](snapshots.md#what-a-snapshot-contains)).
- While a snapshot runs, a thread gives the snapshot a fortieth of its time when it is
  busy with clients, so under load a snapshot takes longer than on an idle server.
  Throughput falls by 10 to 12% meanwhile (medians on 2 cores with 10,000,000 keys; the aim was
  less than 10%, [measured](benchmarks.md#a-snapshot-under-load)).
- A burst of writes that changes keys faster than the disk takes the snapshot makes the
  snapshot hold copies of those keys in memory, up to a 32nd of the store (at least 8 MiB
  per thread). Beyond that clients' writes wait until the disk has caught up, on all
  threads, and for as long as it takes if the disk hangs; reads go on. With large values in
  a small store (1,000 bytes and up to 256 MiB per thread, 4,000 bytes and up to 1 GiB) what
  the snapshot writes on its own is over the limit already, so that writes can wait for the
  disk although they copied little or nothing. The limit is looked at before a command.
  Twice the limit can still be reached in two ways: by one command that changes megabytes
  of keys (an `MSET` or `DEL` of thousands of them), and by many writes
  that were already on their way from other threads. Then the thread waits for the disk,
  serves nothing from its shard or its connections while it waits, and sends the replies to
  what it has executed just before only afterwards. `INFO` counts the copies, the writes held
  back and these waits.
  (The thread of a replicated shard never waits there: it stops executing its log until the
  disk has caught up, and serves everything else.)
- `DBSIZE` can count expired keys that have not been removed yet.
- While a write to a [hot key](configuration.md#hot-keys) is in progress (not yet answered),
  a read on one thread can already return the new value while a read on another thread
  still returns the old one. Once the write is answered, every thread returns the new
  value or a later one.
- Hot-key copies take memory outside `--max-memory`, at most 16 values of up to 4 KiB per
  other thread on each thread.
- `SET ... GET` and the `IFEQ` family of `SET` options are not supported.
- Deleted, replaced and expired items leave dead bytes in a shard's log until the cleaner
  has collected them. The cleaner starts only when dead bytes exceed a fifth of the memory
  the log holds, so a shard can hold up to a quarter more than its live items, plus four
  1 MiB segments (two that are being filled, a spare one, and the one segment's worth of
  garbage below which the cleaner does not start). `INFO` reports live and dead
  bytes.
- The cleaner does a fixed amount of work per iteration of the event loop. Without a
  memory limit nothing slows clients down when they produce garbage faster than that (a
  long pipeline of overwrites does): the log then grows until the load drops. With
  `--max-memory` the log grows to the limit and the writes that find it full wait for the
  cleaner instead. How long such a write is held up grows with the share of the log that
  is live, since a fuller log takes more copying per segment released: measured on the
  storage engine alone (release build, 1 MiB segments, a laptop with an Apple M1 Pro), the
  median was 0.1 ms with an eighth of the log live, 0.5 ms with three quarters, 1.1 ms with
  seven eighths and 2.5 ms with fifteen sixteenths; the slowest single writes took up to
  17 ms, and one 0.2 s, on a machine that was busy with other work.
- Without a policy (`--max-memory-policy`) nothing is evicted. The memory limit then
  refuses writes with `-OOM` when a shard is full of live data, which means: every 1 MiB segment of its share but the one kept for the
  cleaner is held, and each has less than 4096 bytes that are dead or unused (a segment
  with less is not worth cleaning). At a refusal up to one segment plus 0.4% of the rest
  of a shard's share is therefore not live data: 25.3% of the smallest share of 4 MiB,
  1.4% of a 100 MiB share. Expired keys count as live until a read or the background sweep
  removes them, unless all the keys in their segment have expired. A value over 4096 bytes
  can also be refused while up to the two segments being filled (2 MiB) are dead or not yet
  written. It covers the log and the large items, not the index, the connections or
  the process as a whole, and every shard has a fixed, equal share of it: one shard can be
  full while others are not.
- [Eviction](configuration.md#eviction) differs from that of Redis:
  - The policies are `noeviction`, `allkeys-clock` and `volatile-clock`. There is no LRU,
    LFU, random or shortest-time-to-live policy, `OBJECT IDLETIME` and `OBJECT FREQ` do not
    exist, and the policy cannot be changed while the server runs.
  - Every shard evicts for itself, within its equal share of the limit. A shard with larger
    values than the others evicts while they have room.
  - The hit ratios that are published come from a simulator with synthetic traces
    ([Architecture](architecture.md#eviction)). In some of them it is behind an exact LRU:
    with many writes that change the size of a value, with some moving hot sets, and with a
    share of less than 16 MiB per thread.
  - A write that finds no room waits until there is some, and its thread serves nobody else
    meanwhile. For a small value that is a few milliseconds. For a large one it is the time
    to evict as many bytes of other keys, about a quarter of a microsecond per key and more
    with long keys and values. On a laptop that was busy with other work, a `SET` of 16 MiB
    into a full shard of 1 GiB took 0.33 s where the others had values of 8 bytes, 0.06 s with
    64 bytes and 0.01 s with 1,000 bytes; one of 128 MiB took 1.8 s, 0.4 s and 0.14 s, and one
    of 512 MiB 7 s, 2.1 s and 0.8 s. With `volatile-clock` the keys without a time to live in
    between are copied as well: with one key in five that has one, 16 MiB took 0.8 s, 0.4 s
    and 0.07 s, and 60 MiB took 2.2 s with values of 8 bytes. A value for which more than
    256 MiB beyond its own size would have to be looked at is refused.
  - With `volatile-clock` a full shard also refuses writes if less than 2 MiB of keys with a
    time to live are left in it and they are spread thinly, less than 4096 bytes in each
    1 MiB segment. With both policies the same holds for strings between collections.
  - A large value needs 3 MiB of a shard's share next to it, so with a share of 64 MiB the
    largest is 61 MiB. Without a policy it is 62 MiB. What may not be evicted counts as next
    to it: with `volatile-clock` a large value can be refused while up to about 2 MiB of other
    values with a time to live are left.
  - Keys are evicted a segment at a time and ahead of need, so `evicted_keys` grows in steps,
    and a full shard has up to a segment free.
  - Next to large collections strings are evicted before the limit is used in full. Garbage
    that is spread thinly over the segments of collections is not collected: the cleaner starts
    when a fifth of the log is garbage, and eviction passes over a segment with less than an
    eighth to gain. With a hash that took half of the limit, about 8% of the limit stayed unused,
    at 64 MiB and at 256 MiB (release builds), and more writes did not raise that; the most that was found in the
    storage engine is a tenth of the limit, after a fifth of the fields of a very large hash had
    been deleted at random.
  - A `SET` with `KEEPTTL` or `XX` of a value over 4096 bytes needs room for the old value and
    the new one. Without these options the old value may be evicted for the new one.
  - Hashes, sets, lists and sorted sets are never evicted, whatever the policy and also if they
    have a time to live. They take up their part of the limit until they are deleted or expire: a shard full
    of them answers writes with `-OOM` under every policy, and a server does not start with a
    snapshot whose collections do not fit. Redis evicts them like any other key.
  - With `--peers` nothing is evicted, and a policy that evicts is refused at startup.
- On a node started with `--peers` the memory
  limit refuses a write before it is logged, by an estimate that errs on the side of
  refusing: three segments of a shard's share are set aside instead of one (the smallest
  share of 4 MiB takes 1 MiB of items), every write counts as a new item even when it
  replaces one, and while writes are on their way a change of a time limit is counted at
  the size of the largest of them. Keys that have run out are removed up to a second
  later than on a server without `--peers`, and count until then. A shard that executes
  its log again holds what the log says even if that is more than the limit.
- **Hashes, sets, lists and sorted sets.** The commands on them are not available on a node started with
  `--peers`.
  - Adding or removing a member of a large set, and changing one field of a large hash, writes the part it is in anew,
    about 512 bytes, unless the new value of a field has the length of the old one or nearly so: more
    work, and when the part moves more dead bytes, than a `SET` of the same value
    ([Data types](architecture.md#large-collections-chunks-in-the-log)).
  - A push to a list of up to 64 elements and 1024 bytes writes the list anew. In a longer one pushes and
    pops change a part of about 512 bytes in place, except where one part ends and the next
    begins: a push and a pop that take turns exactly there write such a part each time.
  - A large sorted set has every member with its score twice: where its name leads, and in the
    order of the scores. So it takes about twice the bytes of a hash with the same contents, and a
    new member or score can write two or three parts of about 512 bytes anew. One of up to 64 members
    and 1024 bytes has them once, and every change writes it as a whole.
  - A field shares such a part with other fields, so a change of a small field next to a
    value of many kilobytes copies that value. So do the members of a set or a sorted set.
  - One command that adds or changes fields in most parts of a large collection needs room for a second
    copy of those parts while it runs. Near the memory limit it is refused, or strings are evicted
    for it, where commands with a few fields each are not.
  - `HGETALL`, `HKEYS`, `HVALS`, `SMEMBERS`, and `HMGET`, `HSET`, `HDEL`, `SADD`, `SREM`,
    `LRANGE`, `ZRANGE`, `ZADD`, `ZREM`, and pushes and pops with many fields, members or elements run in one piece on the thread of the shard, which serves nothing else meanwhile, as in Redis.
  - The memory of a large collection that was deleted, replaced or has expired is released in steps
    afterwards. Until then it counts as used, and a write that needs it waits for it.
  - What a large collection keeps outside the log (8 bytes for every 512 or so, 16 for a list,
    24 or more for the part of a sorted set that is in order) is not limited by `--max-memory`,
    like the index.
- A value that changes its length, even by one byte, is written to a new place in the log;
  only a value of exactly the same encoded size is updated in place.
- A shard's log addresses at most 512 GiB. A write that finds no memory (that limit, the
  memory limit, or the allocator refusing) is answered with an `-OOM` error and changes
  nothing; the server does not otherwise handle running out of memory.
- A single reply larger than `--output-buffer-hard-limit` (64 MiB by default) closes the
  connection; raise the limit to read values or `MGET` results of that size. The commands
  that list a collection are answered with an error instead
  ([Collections](commands.md#collections)).
- The size of a result produced by another thread is only known when it arrives, so a
  connection that switches from small to large values within one pipeline can exceed the
  output buffer limit by the results then outstanding (at most 1024). On a replicated
  node that is so for every command on a key, also of the connection's own thread: none
  is answered before the log has been asked.
- There are no idle timeouts: a paused connection whose client never reads stays open,
  holding at most its pending output.
- Shutdown is not graceful: on `SIGINT`/`SIGTERM` requests in progress are abandoned and
  connections are closed.
- If the kernel cannot allocate io_uring queues of the preferred size, the server starts with
  smaller ones and prints a warning. This changes batching, so use `--exact-queue-size` for
  measurements.
- **Most kernels can lose the wake-up of a receive**, and the input then waits for about
  100 ms until the server finds it by itself
  ([how](architecture.md#input-that-the-kernel-does-not-announce)). It takes a client that
  sends 128 or more small segments while the thread is busy or waits for a processor, and
  the last of them within a fraction of a microsecond. `lost_socket_wakeups` in `INFO`
  counts it. The fault is in `io_uring/poll.c`, and commit 937d38dcacd6 of Linux, "io_uring/poll:
  avoid retry wakeup loss when dropping ownership", repairs it. According to the sources of
  these versions, 6.0.11 to 6.0.19 have the fault, and so do 6.1 before 6.1.191, 6.6 before
  6.6.161, 6.12 before 6.12.115, 6.18 before 6.18.60, 7.0, 7.1, 7.2 before 7.2.14 and 7.3;
  7.3.1 and 7.4-rc1 have the repair. It was seen to happen on 6.4.0, 6.4.16 and 7.0.0. A
  distribution can have repaired a kernel without changing its version.
- **Some kernels close a file late** that the server has closed: when the thread next
  returns from its wait in `io_uring_enter`. Before the server had a way round it, a client
  that closed its sending side and then waited for the end of the connection could wait for
  as long as nobody else used that thread, if the server had to wait for it while it sent
  the replies. Now the connection is ended before the socket is closed, and the thread
  returns from its wait within 100 ms
  ([how](architecture.md#the-end-of-a-connection)), so what remains is that the memory of the
  socket, or the space of a deleted file, can be given back that much later. Commit
  04beb6e0e08c of Linux, "io_uring: check for presence of task_work rather than
  TIF_NOTIFY_SIGNAL", repairs it. According to the sources, 6.3 to 6.5, 6.6 before 6.6.54,
  6.7 to 6.9, 6.10 before 6.10.13 and 6.11 before 6.11.2 have the fault; 6.1, 6.2 and 6.12
  do not. It was seen to happen on 6.4.0 and 6.4.16. Here too a distribution can have
  repaired a kernel without changing its version.
- At most 256 threads. The rings between the threads grow with the square of their number
  (see [Number of threads](configuration.md#number-of-threads)), and more threads than
  cores share cores.

## Replication

What a cluster started with `--peers` does not do, and what nobody has checked. The full
account, with what was run, is in
[Replication](replication.md#limits-and-what-has-not-been-verified).

- **Off by default.** The server has to be built with the cargo feature `replication`.
- **The members change one node at a time, by hand.** A node is added as a learner,
  promoted and removed with the `MEMBER` commands, sent to the leader; nothing promotes a
  learner or removes a dead node by itself, and an id is never used again. A node must
  come back with the data directory it had: one with an emptied directory, or without the log
  of one of its shards, is not started, and one whose log ends before what the leader counts
  on, or differs from the leader's in what is committed, stops with an error. A node that is
  started on an emptied directory all the same, with `--cluster-state new` or `join`,
  gives no vote until it holds what the cluster has committed; the cases this does not
  cover are under
  [A node that starts on an empty directory](replication.md#a-node-that-starts-on-an-empty-directory). A data
  directory must never be put back from a copy: after a change of leader an older copy is
  not recognised. A lost majority cannot be recovered.
- **An old `node.meta` that is put back by hand ends the process once**, if it is from before
  the cluster was founded and the logs are not: the node is told of the founding again and
  stops with a panic. The file is right by then, and the next start works.
- **One node serves all clients**, reads included; the others answer `-READONLY` with the
  id of the leader, not its address, or `-TRYAGAIN`. Ordinary client libraries do not
  follow that by themselves.
- **A write can stay without an answer.** A leader that loses the majority while a write
  waits in its log does not answer it and closes the connection, about two election
  timeouts later at most. Such a write may still take effect later.
- **A disk that is too slow leaves the cluster without a leader.** A vote is answered only
  when it is synced, so while a sync takes about as long as the election timeout (one second
  by default) no election succeeds, and no writes are taken. Answered writes are not lost,
  and leaders come back once the disk is faster; a longer timeout helps
  ([measurements](replication.md#the-election-timeout-and-the-disk)).
- **Commands with keys on several shards are not atomic** (`--multi-key` is `split`, and
  `atomic` is refused), `MSETNX` on keys of several shards is refused with a `CROSSSLOT`
  error, and after
  a change of leader in the middle of one the reply can be an error although some shards
  have done their part.
- **Strings only.** The commands on hashes, sets, lists and sorted sets and `TYPE` are answered with an error, and
  a node does not load a snapshot file that holds one of these.
- **Hot keys are off**, and `--hot-keys on` is refused.
- **A request longer than 4,128,768 bytes (about 3.9 MiB) is refused** with an error.
- **`--wal-sync interval:MS` is refused.** With `never`, writes that were answered can be
  lost when a machine crashes or loses power.
- **A node with another `--max-memory` is not refused**, only named in a warning and in
  `INFO replication`. A node with a smaller limit stores what the log says, beyond its
  limit.
- **Expired keys are removed up to a second later** than without `--peers`, and are
  counted by `DBSIZE` until then.
- **Disk.** Every shard reserves its log file in steps of `--raft-snapshot-bytes`: 64 MiB
  per thread with the default, from the first start. A node whose disk is full stops.
  A data directory is locked with `flock`, which a network file system may not honour.
- **Clients that send large values without pause can cost the leader its place.** When a
  shard cuts its log behind a snapshot, it copies into the new log file, in one iteration
  of its thread, everything that was written while the snapshot was made. The thread
  answers nobody meanwhile and sends no heartbeat. Measured with three nodes of two
  threads on one machine that was busy with other work (load averages of 11 to 24), with
  connections that each send `SET` commands of 16 KiB to the leader and do not wait for
  the answers before they send more, for 15 seconds: with 8 and with 64 such connections
  the leader cut its logs 1 to 32 times, 20 to 130 MiB at a time, and its longest
  iteration took 0.4 to 1.8 seconds with 8 connections and 1.2 to 5.7 seconds with 64.
  Followers ask for an election after one to two seconds without a heartbeat: there was
  one in 4 of 6 runs with 64 connections, in 1 of 6 with 8, and in 1 of 11 with a single
  one, where the logs were not cut and the machine was slow. The cluster goes on with the
  new leader and [what it guarantees](replication.md#guarantees) holds, but clients of the
  old one get errors, and a write in between can wait for seconds. A larger
  `--raft-snapshot-bytes` makes the cuts fewer, not shorter: with 268435456 (256 MiB)
  there were 1 to 5 in such a run, of up to 300 MiB, the longest iteration took 0.5 to 1.4
  seconds with 8 connections and 3.0 to 5.5 seconds with 64, and there was an election in
  all 3 runs with 64. A cut is small if little is written while the snapshot is made, so
  clients that wait for their answers before they send more keep it small.
- **A value of more than about 2 MiB can still overflow the connection to a slow node.**
  What was dropped is sent again. Until the node has taken it, `MEMBER PROMOTE` and
  `MEMBER REMOVE` can be refused because it does not count as caught up; ask again.
- **No authentication or encryption between nodes.**
- **What the tests cover.** In every test all nodes were processes on one machine that reach
  each other over loopback. The jobs of the pull requests that change the server run on
  x86-64: the server's own tests, the simulation, and four short runs of the test of
  linearizability. The campaigns of that test and the long runs were made on one arm64
  machine, in one container. There are the server's own tests of
  one, three and up to seven nodes, with nodes killed at the steps of a snapshot, of a
  snapshot sent to another node and of a change of the members; a test of
  linearizability against three nodes under slow and cut connections, killed and stopped
  nodes, stepped clocks, nodes behind the logs of the others and nodes that lost their
  data (330 runs of a minute in its last campaign, none failed, and four short runs in
  `make check-linux`); and a simulation of the per-shard driver on simulated clocks,
  disks and networks, power losses among its faults ([Testing](testing.md)).
- **Not verified:**
  - **A real disk, and power loss.** A crash in the tests of the server is a killed
    process, which keeps what the kernel holds; power is cut only on the simulated disks.
  - **Long runs on x86-64.** Nothing longer than the jobs of a pull request has run there.
  - **Nodes on several hosts**: real network delay and loss, and peer ports on another
    address than loopback.
  - **More than three hours, and hours under a high load.** The longest runs of one cluster
    are two of three hours under a light load (2.0 and 1.5 million commands), the second with 77
    faults ([Testing](testing.md#a-long-run-of-one-cluster)). No acknowledged write was lost,
    and memory levelled off. The machine was busy with other work.
  - Also: clocks that run at different speeds; three nodes with three different
    `--max-memory`; client libraries other than go-redis with a loop that follows the
    leader; snapshots of more than about half a gigabyte sent between nodes; a campaign
    of the linearizability test that changes the members of more than ten runs of a
    minute per mix (two of that size have passed).
