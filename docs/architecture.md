# Architecture

This document describes the **target design** of ShardcoreDB, component by component. Parts
of it are not built yet: every component carries a status label, and designs that are still
proposals are marked as planned designs. The labels are defined in
[Status and roadmap](roadmap.md#status-labels).

- [Overview](#overview)
- [Request lifecycle](#request-lifecycle)
- [Network I/O (io_uring)](#network-io-io_uring)
- [Protocol (RESP)](#protocol-resp)
- [Command layer](#command-layer)
- [Sharding and cross-core dispatch](#sharding-and-cross-core-dispatch)
- [Reply ordering](#reply-ordering)
- [Multi-key commands](#multi-key-commands)
- [Hot keys](#hot-keys)
- [Storage engine](#storage-engine)
- [TTL and expiry](#ttl-and-expiry)
- [Snapshot without fork](#snapshot-without-fork)
- [Replication](#replication)
- [Observability and operations](#observability-and-operations)
- [Design notes and open questions](#design-notes-and-open-questions)

## Overview

Every core runs one pinned thread that owns an io_uring instance, a listener socket
(`SO_REUSEPORT`), the client connections the kernel hands it, and exactly one data shard.
Threads never share data structures; they only exchange messages through
single-producer/single-consumer (SPSC) rings, one per ordered pair of cores.

```mermaid
flowchart LR
  C1([Client]) & C2([Client]) & C3([Client]) -->|TCP| K{{"Kernel<br/>SO_REUSEPORT<br/>load balancing"}}
  K --> T0
  K --> T1
  K --> TN
  subgraph T0["Core 0 (pinned thread)"]
    direction TB
    IO0["io_uring loop<br/>accept, recv, send"] --> P0["RESP parser<br/>zero-copy"] --> D0["Dispatcher<br/>shard = hash(key) % N"]
    D0 --> S0[("Shard 0<br/>log + segmented index")]
    D0 --> R0["Reply slots<br/>per connection"]
    S0 --> R0
    R0 --> IO0
    SW0["Expiry sweeper"] -.-> S0
    SN0["Snapshot task"] -.-> S0
  end
  subgraph T1["Core 1 (pinned thread)"]
    direction TB
    IO1["io_uring loop"] --> P1["RESP parser"] --> D1["Dispatcher"]
    D1 --> S1[("Shard 1")]
    D1 --> R1["Reply slots"]
    S1 --> R1 --> IO1
  end
  subgraph TN["Core N-1"]
    direction TB
    DN["... same structure ..."]
  end
  D0 <-->|"SPSC rings, batched"| D1
  D0 <-->|"SPSC rings"| DN
  D1 <-->|"SPSC rings"| DN
  SN0 -.->|"io_uring writes"| F[("Snapshot file<br/>per shard")]
```

- **Shared-nothing.** Each shard is touched by exactly one thread, so the data path needs no
  mutexes or atomics. Commands on keys of several shards hold their keys with messages
  ([Atomic across shards](#atomic-across-shards)).
- **Thread-per-core.** No async runtime: one hand-written event loop per core over the
  `io-uring` crate.
- **Message passing.** Cross-shard work moves as batched messages over lock-free SPSC rings
  (N×(N−1) rings for N cores).
- **Linux only.** io_uring, kernel 6.0 or later. On other systems the workspace still builds
  and the portable tests run; the binary only reports that it needs Linux.

Everything in the diagram is on `main`.

## Request lifecycle

A pipelined client connected to core 0 sends three requests in one TCP read. Key `a` lives on
shard 0 (local); key `b` lives on shard 1 (remote). Replies leave in request order even though
the remote one finishes last. (Implemented.)

```mermaid
sequenceDiagram
  autonumber
  participant Cl as Client
  participant IO as Core 0 io_uring
  participant D as Core 0 dispatcher
  participant S0 as Shard 0
  participant Q as SPSC rings 0-1
  participant C1 as Core 1 and shard 1
  participant RS as Reply slots (connection)
  Cl->>IO: GET b, SET a 1, GET a (one TCP read)
  IO->>D: parse 3 requests, seq 1..3
  D->>Q: seq 1 GET b to ring 0-to-1 (batched)
  D->>S0: seq 2 SET a 1
  S0-->>RS: slot 2 = +OK
  D->>S0: seq 3 GET a
  S0-->>RS: slot 3 = value of a
  Note over RS: slot 1 still empty, nothing is sent
  Q->>C1: core 1 drains its ring, executes GET b
  C1-->>Q: reply to ring 1-to-0
  Q-->>RS: slot 1 = value of b
  RS->>IO: contiguous prefix 1..3 ready, one batched send
  IO->>Cl: replies 1, 2, 3 in order
```

## Network I/O (io_uring)

*Status: Implemented; graceful shutdown Planned.*

One event loop per core. Shape of the loop:

```text
loop {
    clock.tick();                    // coarse millisecond clock, once per iteration
    drain_completions();             // accept / recv / send completions
    drain_incoming_rings();          // requests and replies from other cores
    flush_outgoing_ring_batches();   // one publish per destination core
    flush_ready_replies();           // contiguous reply prefixes -> send
    run_background_budget();         // expiry sweep step, snapshot step
    submit_and_wait();               // one io_uring_enter per iteration
}
```

This is a sketch, not the code.

| Mechanism | Why | Status |
|---|---|---|
| Multishot accept | One submission yields a completion per new connection | Implemented |
| Multishot receive with a provided buffer ring | The kernel picks a buffer per chunk; no buffers posted per connection. Requests are parsed in place and only an incomplete tail is copied | Implemented |
| Batched send, one `io_uring_enter` per iteration | Amortises system calls across connections; pipelined requests share a send | Implemented |
| `IORING_SETUP_SINGLE_ISSUER` | Kernel fast path for a single submitting thread | Implemented |
| Deferred task running (`IORING_SETUP_DEFER_TASKRUN`, Linux 6.1) | The kernel queues a ring's completion work (receiving into a buffer, posting the completion) for the thread that owns it, which runs it in one batch when it enters the kernel to wait; nothing interrupts the thread while it works in user space. On Linux 6.0 the ring falls back to cooperative task running (`COOP_TASKRUN`), so the kernel requirement stays 6.0. `INFO` says which one the threads got (`io_uring_task_run`). Recommended for networking servers in the io_uring documentation ([io_uring_setup(2)](https://man7.org/linux/man-pages/man2/io_uring_setup.2.html), [io_uring and networking in 2023](https://github.com/axboe/liburing/wiki/io_uring-and-networking-in-2023)) | Implemented |
| Smaller queues when ring setup fails with `ENOMEM` | The server starts with halved queue sizes instead of failing and prints a warning naming the size it got; `--exact-queue-size` makes it a startup error | Implemented |
| Thread pinning and one `SO_REUSEPORT` listener per core | The kernel spreads connections over cores. For a non-zero port the server first binds a probe socket without `SO_REUSEPORT`, so a second server cannot start on a port already in use and split its connections | Implemented |
| Wake-up through an eventfd read queued in each thread's io_uring | A thread blocked in the kernel sees a batch from another thread as an ordinary completion (see [Sharding and cross-core dispatch](#sharding-and-cross-core-dispatch)) | Implemented |
| Stop on `SIGINT` / `SIGTERM`; a thread that fails stops the others | Clean exit | Implemented |
| Output buffer limits: pausing a connection by cancelling its multishot receive, closing it at a hard limit | Bound memory per connection (see [Clients that do not read](#clients-that-do-not-read)) | Implemented |
| Turns: a limit on what one connection has handled per iteration, and an order in which connections receive | No connection waits without limit because others send (see [Turns of connections](#turns-of-connections)) | Implemented |
| Graceful shutdown: draining in-flight requests and replies before closing | Operability | Planned |
| Registered (fixed) files for the sockets | Saves looking up the socket's file on every send (`fget`/`fput`). Measured at about 0.6% of the server's CPU time (profile of `get` on 2 cores); not worth it, because on the kernels the server supports a socket removed from the fixed table is only released once the requests that were issued before its removal have completed, so one send stuck on a client that does not read would keep closed sockets open | Not done |
| Fixed (registered) buffers | A plain `send` cannot use them (only `SEND_ZC` can); receives already use the provided buffer ring | Not applicable |
| `IORING_SETUP_SQPOLL` | A kernel thread per ring takes the submissions. Tried on 2 cores: 28% (pipeline 1) and 35% (pipeline 16) fewer requests per second, because the polling threads compete with the server's own threads for the same cores | Not done |
| Zero-copy send for large values | Fewer copies for values of many KiB; small replies are slower with it (a second completion per send) | Future |

### Clients that do not read

Replies wait in memory until the client's socket takes them. A
connection whose pending output reaches `--output-buffer-limit` (1 MiB by default) is
paused: the server parses no more of its requests and stops reading its socket, so TCP flow
control holds the client back. Requests already parsed are answered as usual, and when the
output has drained to half the limit the connection continues where it stopped; nothing is
dropped or reordered. Pending output counts the replies not yet sent, the replies waiting in
reply slots, and an estimate for results still outstanding on other threads; a connection
also has at most 1024 such results outstanding. The limits are checked between requests, so
pending output can exceed the limit by the replies to one request and by the error of that
estimate. On a replicated node every command on a key is such a result, because it waits for
the log; a new connection there is charged the limit for each until replies have come back,
and half as much with every short one. A connection that nevertheless holds more than `--output-buffer-hard-limit`
(64 MiB by default) of replies is closed and one line is logged. The server looks at that
after every reply and after every result of another thread, not once per iteration of the
loop, which can bring all the replies of a connection at once (results of other threads for
a connection that is not paused, or one turn of the log on a replicated node): a connection
is closed holding the limit and one reply more at most.

Two kinds of requests make many replies at once: an `MGET`, and an `EXEC`, each of whose
commands has one. There the limit applies while the reply is made. Once a shard has more
than the limit of values or replies for the request, it reads no more of them, and of a
transaction it still carries out every write, without keeping what that answers. What it
has is enough for the connection to be closed when it arrives, and it is not copied any
more then. So such a request takes at most, in units of the hard limit, each time with one
reply more:

| The keys are on | At most | What it is |
|---|---|---|
| One shard | 3 | What the shard has made, the replies put together by the connection's thread, and the reply ready to be sent. The last two only exist together if the reply is within the limit, or if the shard is the thread's own |
| *n* shards | *n* + 1, and 3 at least | The limit from every shard, if all of them answer at the same time, and what the connection's thread has put together before |

A buffer that grows can be there twice for the moment in which it is copied. With the
default of 64 MiB and keys on one shard that is 192 MiB, whatever the client asks for. With
`--output-buffer-hard-limit 0` there is no bound.

`INFO` reports
`connected_clients`, `clients_paused_for_output`, `total_watched_keys` (the keys that some
connection [watches](#watch)) and `client_output_buffer_limit_disconnections`.

### Input that the kernel does not announce

Each thread has one multishot receive per connection and one multishot accept. Some kernels
can lose the wake-up of such a request
([which ones](limitations.md#current-limitations-of-the-code-on-main)): input is in the
socket, the request is in the kernel, and nothing happens until more input arrives. A client
that waits for its reply sends none.

So every socket from which something was received is looked at once when nothing has come for
50 to 100 ms, with a `recv` that takes nothing out. If there is something in it, and the next
iteration of the loop does not receive it either, the receive is cancelled and made anew,
which is what happens when a connection is paused and goes on: the cancelled receive has
ended before the new one begins, so the input stays in order and is received once. One look
is enough, because the wake-up is lost, if it is, while the kernel delivers other input. What
comes after the look has a wake-up of its own. A connection that is paused or closing has
no receive that could miss anything and is left alone.

The rounds are started by a timer on the ring, and only while there are sockets to be looked
at: a thread without traffic sleeps. A round reads one byte per connection. The looks are
system calls, at most 32 per millisecond, and none is made for a connection that receives
all the time. `lost_socket_wakeups` in `INFO` counts what was found.

### The end of a connection

A connection ends when the client has sent all it wanted to send and has its replies, when
it breaks the protocol, when its replies exceed the hard limit, when it is lost, or when the
server stops. In each of these cases the server first ends the connection with `shutdown`
and then closes the socket. Closing alone would not do: it ends a connection only when
nobody else has the socket, and a request of io_uring has it until the kernel frees the
request. What was sent before is delivered before the end. A client that had sent something
which the server did not read gets a reset, as with a close.

Some kernels put a file away only when the thread returns from its wait, and can forget to
return for it ([which ones](limitations.md#current-limitations-of-the-code-on-main)). So
after a connection or an operation on a file (of a snapshot or a log) has ended, the thread
returns from its wait once within 50 to 100 ms, by the same timer that the looks above use.
There is one such timer at most, however many connections come and go, and none when
nothing was closed.

### Turns of connections

A thread serves its connections in turns, one of each per iteration of the loop, and sends
the replies of all of them at the end of it. Two things keep a connection that sends
without end from holding up the others:

- **The length of a turn.** In one iteration a connection has at most 1 MiB of input
  handled, each command counted as 256 bytes more, so at most 4096 commands. The command
  that reaches the limit is the last one and is executed whole. What is left is kept,
  unparsed, the receive is cancelled, and the next iteration goes on with it.
- **The order of the receives.** All connections of a thread, those between nodes included,
  share its receive buffers (1024 of 16 KiB by default), and a multishot receive takes them
  for as long as its socket has data. A receive that finds none free ends with `ENOBUFS`. A
  connection that this happened to is the first to receive in the next iteration, in the
  order of asking, and it receives one buffer only. So does one whose receive had to be
  cancelled. Multishot receives are queued behind all of those. A connection returns to one
  when a buffer comes back that is not full.

*The bound.* A request that reaches its socket during one iteration can find no free buffer
in the next, and is then received and executed in the one after that. Until its reply is
sent, every other connection of the thread has three turns at most: **3 MiB of input or
12,288 commands per other connection**, whichever is less, and the rest of the last command
of each turn. Every further 1024 connections that were refused a buffer before it (as many
as there are buffers) add one turn. Input that the kernel delivers beyond a turn, a full set
of receive buffers at most, is copied in that time but not executed. The bound is on the
work of the thread that the connection belongs to. Commands that other threads send to its
shard come on top, and are limited in the same way by the turns on those threads.

The bound is per connection, so the time it allows grows with the number of connections that
send without end. A single command has no limit but that of its size (see
[Limitations](limitations.md)).

*What it costs.* A connection that sends less than a turn per iteration keeps its multishot
receive and causes no request or system call that was not there before: a pipeline of a
thousand small commands is far below the limit. One that sends more is received one buffer
at a time, which takes one request per 16 KiB, submitted with the others of the iteration.

*Going on.* A connection can be stopped for three reasons: its turn is over, its output is
over the limit, or its next command is a write and the disk is behind with a snapshot. It
is stopped for one of them at a time. The turn is over only until the next iteration, which
begins with a list of these connections, and the thread does not sleep while there is one in
the list. All three continue at the same place of the input and can end in one another.

*Connections between nodes.* They run on the same loop and use the same receive buffers, but
are not stopped and have no turns. Their receives are queued when their completions are
handled, which is before those of any client, so one that found no buffer free gets one
in the next iteration.

`unsafe` is confined to the buffer-ring memory (tested under Miri), the event loop, the
system-call wrappers and the SPSC ring (tested under Miri).

## Protocol (RESP)

*Status: Implemented.*

[`shardcoredb-resp`](../crates/resp/README.md) is an incremental, zero-copy RESP2
request parser plus a reply encoder. It keeps no state of its own between calls. For a
command that arrives in many reads the connection keeps two numbers, how far the command has
been checked and how many arguments are left: each read goes on from there, and the command
is parsed once when it is complete, so the time it takes grows with its length and not with
the number of reads.

- `parser.parse(&buf[pos..])` returns a complete `Request` whose arguments are slices of the
  input, `Incomplete { at_least }`, or a `ParseError`. On an error the server replies
  `-ERR Protocol error: ...` and closes the connection.
- Accepts arrays of bulk strings and inline commands.
- The parser keeps no state between calls apart from a reusable argument table, so one
  instance serves every connection of a thread.
- Limits default to those of Redis: 1,048,576 arguments, 512 MiB per bulk string, 64 KiB per
  inline line. Nothing is allocated from a declared length.
- Encoder: simple string, error, integer, bulk string, null, array header, null array.
- No `unsafe` code.

Deliberate differences from Redis:

- Stricter framing: length headers must end in `\r\n`, bulk bodies must be followed by
  `\r\n`, and a negative array length (`*-1`) is an error.
- Inline commands support quotes only around a whole argument and reject escape sequences.
  Binary arguments need the array format, which client libraries and `redis-cli` send.

| Later | Status |
|---|---|
| Resumable parse state for requests that arrive in many tiny reads (an incomplete request is parsed again from its start when more bytes arrive) | Future, if it proves to matter |
| RESP3 (`HELLO 3`, maps, push messages) | Future |

## Command layer

*Status: string, expiry and counter commands Implemented; command table Planned.*

Today commands are matched by name in one function and executed against a `ShardStore`.

Planned design: a static command table that drives routing and validation.

```rust
struct CommandSpec {
    name: &'static str,
    arity: Arity,        // exact or minimum
    keys: KeySpec,       // None | First | All | Every(step)
    route: Route,        // Local (no key) | Single (one shard) | FanOut (multi-key)
    exec: fn(&mut ShardCtx, &Request) -> Reply,
}
```

| Group | Commands | Status |
|---|---|---|
| Connection | `PING`, `HELLO` (RESP2), `COMMAND` / `COMMAND DOCS` / `COMMAND INFO` / `COMMAND COUNT` stubs, `CLIENT SETINFO` / `SETNAME` | Implemented |
| Strings | `GET`, `SET` with `NX` `XX` `EX` `PX` `EXAT` `PXAT`, `DEL` | Implemented |
| Multi-key across shards | `MGET`, `MSET`, `DEL k1 k2 ...`, `EXISTS k1 k2 ...`; `MSETNX` on keys of one shard | Implemented |
| Diagnostics | `DEBUG CORE`, `DEBUG SHARD key` | Implemented |
| Expiry | `SETEX`, `PSETEX`, `SET ... KEEPTTL`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT` with `NX` `XX` `GT` `LT`, `TTL`, `PTTL`, `PERSIST`, `EXISTS` | Implemented |
| Counters | `INCR`, `INCRBY`, `DECR`, `DECRBY` | Implemented |
| Server | `INFO`, `DBSIZE`, `SAVE`, `BGSAVE`, `LASTSAVE` | Implemented |
| Server | `FLUSHALL`, `CONFIG GET` | Planned |
| More string commands | `SET ... GET`, `GETDEL`, `GETEX`, `APPEND`, `STRLEN` | Future |
| Other types | Hash, Set, List, Sorted Set ([Data types](#data-types)) | Implemented |
| Other types | Stream | Future |
| Transactions | `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` (see [Transactions](#transactions)) | Implemented |
| Scripting | Lua and functions | Future |

## Sharding and cross-core dispatch

*Status: Implemented.*

- **Routing.** `shard = xxh3(key) % N`, where N is the number of threads. The hash is seeded:
  the storage engine indexes the keys of a shard by unseeded xxh3, and sharding by the same
  hash would make all keys of a shard agree in some bits of the index hash. A fixed seed
  makes the two hashes independent.
- **Hash tags.** A key that contains a `{`, followed later by a `}` with at least one byte
  in between, is routed by the bytes between the first `{` and the first `}` after it: the
  rule of the [Redis Cluster specification](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#hash-tags).
  `{user:1}:name` and `{user:1}:mail` are therefore on one shard, and a multi-key command
  on such keys needs no other thread. The shard is `xxh3(tag) % N`, not one of Redis
  Cluster's 16384 slots: which keys share a shard without a tag still depends on N.
  Keys without a complete tag are routed as before; keys with one moved to another shard
  when tags were introduced. The snapshot manifest records which assignment its files
  follow, and a snapshot written with another one is loaded key by key (see
  [Snapshot without fork](#snapshot-without-fork)), so old snapshots still load correctly.
- **Rings.** One bounded SPSC ring per ordered pair of threads (i→j), so N×(N−1) rings, each
  with exactly one writer and one reader ([`crates/spsc`](../crates/spsc)).
- **Batching.** The ring item is a whole batch, not a single request: the operations to
  execute for the other thread plus the results of operations it sent earlier, with their
  bytes in one buffer. A thread hands over at most one batch per destination per loop
  iteration. Emptied batches are pooled, so steady traffic does not allocate. A thread that
  goes round more often than another hands it more batches than it gets back, so each
  thread counts what it was handed by every other thread and puts the emptied batches it
  got beyond those it handed over into its next batch for that thread; otherwise they
  would pile up with the slower thread while the faster one allocates new ones. What a
  thread holds of emptied batches, kept or on their way back, is at most 16 MiB and 64
  batches, so 64 MiB for a server of 4 threads; a batch beyond that is freed.
- **Full ring.** If the ring to a destination is full, the batch stays open and keeps
  growing. A full ring never blocks a thread and never reorders work.
- **What crosses.** A single-key command crosses as its raw request bytes and is parsed again
  by the owning thread; a multi-key command sends each other thread one operation with all
  the keys it owns (see [Multi-key commands](#multi-key-commands)).
- **Wake-up.** Each thread keeps a read on its own eventfd queued in its io_uring, so a
  wake-up is an ordinary completion and the thread blocks in the same `io_uring_enter` it
  uses for I/O. A thread that hands over a batch writes to the eventfd only if the
  destination has set its "sleeping" flag; the destination sets the flag and then checks its
  rings again before blocking, so a wake-up cannot be lost. Busy threads exchange batches
  with no system call. `--spin-us` adds an optional bounded poll while a thread waits for
  results from other threads; the poll ends at once when the thread has I/O of its own to
  handle. Its default is an [open question](#design-notes-and-open-questions).

## Reply ordering

*Status: Implemented.*

Every connection owns a queue of numbered reply slots. A request for another thread reserves
a slot; its result is written into the slot when it arrives, in any order; only the completed
prefix moves to the output buffer.

```mermaid
flowchart LR
  subgraph slots["Connection reply slots (head = next to send)"]
    direction LR
    s1["seq 41<br/>ready"] --> s2["seq 42<br/>ready"] --> s3["seq 43<br/>waiting on core 3"] --> s4["seq 44<br/>ready"] --> s5["seq 45<br/>fan-out, 2 of 3 parts"]
  end
  s1 -.->|"send 41, 42"| W["send buffer"]
  s3 -.->|"blocks 44, 45"| X["held"]
```

- A multi-key command takes one slot that gathers one part per shard. For flow control the
  slot still counts one outstanding result per key, so how keys are spread over shards
  does not change when a connection is paused.
- While no slot is open, replies go straight to the output buffer, and consecutive replies
  that are known immediately share one slot.
- A connection's entry in the server is not released while results for it are outstanding on
  other threads, so a late result can never reach a reused connection.
- A reply that has to wait in its slot is written into a buffer an earlier slot of the same
  connection has used, so replies that arrive out of order do not allocate.
- **One send per pipeline.** The requests of a pipeline can go to several threads, whose
  results come back one thread at a time. The ready replies of a connection are held back
  while replies to requests received before or along with them are missing, and go out in
  one send. The wait ends early once 16 KiB of replies are ready, or after about two
  milliseconds if another thread is held up; requests that arrive in the meantime do not
  prolong it. A connection whose requests are all for its own thread's shard never waits.

## Multi-key commands

*Status: Implemented. Atomicity across shards is implemented, tested and measured with `MSET`
and `MGET` of 16 keys (see [Atomic across shards](#atomic-across-shards)).*

```mermaid
flowchart LR
  Req["MGET k1 k2 k3 k4 k5"] --> Split{"group by shard<br/>(one pass)"}
  Split -->|"k1, k3"| SA["Shard 0 (local)"]
  Split -->|"one message: k2, k5"| SB["Shard 2 (ring)"]
  Split -->|"one message: k4"| SC["Shard 5 (ring)"]
  SA --> G["Gather by<br/>original index"]
  SB -->|"one result"| G
  SC -->|"one result"| G
  G --> Out["Array reply in<br/>original key order"]
```

`MGET`, `MSET`, multi-key `DEL` and multi-key `EXISTS` are split by shard in one pass over
the keys. Every shard that owns some of the keys gets **one message** in the batch bound
for its thread, carrying all of its keys (and for `MSET` their values; for `MGET` the
position of each key in the command), and sends back **one result**: the elements of an
`MGET`, each tagged with its position; the number of keys of a `DEL` or `EXISTS` that
exist; or, for an `MSET`, that it can store its pairs.

A command with all its keys on one shard, as with keys that share a hash tag, is one
operation: executed in one go by the receiving thread if the shard is its own, without
any message, and else sent to the owning thread as one operation with one result. It is
atomic because one thread executes it from first key to last with nothing in between.

A command with keys on several shards is seen whole as well, on a server without
replication: its parts are ordered across the shards as described under
[Atomic across shards](#atomic-across-shards), at the price of a third message per shard.
`MSETNX`, which must not store anything if one of its keys exists, is carried out the
same way. On a server started with `--peers` nothing of this applies: there each shard
executes its part when it reaches it, a command across shards is **not atomic**, and an
`MSETNX` on keys of more than one shard is refused with a `CROSSSLOT` error, as Redis
Cluster does (see [Replication](#replication)).

**Prior art.** Two designs informed this one:

- Ren, Thomson and Abadi, *VLL: a lock manager redesign for main memory database systems*
  (The VLDB Journal 24(5), 2015; first as *Lightweight Locking for Main Memory Database
  Systems*, PVLDB 6(2), 2012). VLL replaces the lock manager's hash table with two
  counters next to each record and has a transaction request **all of its locks at once**,
  in one step, instead of one lock at a time. The paper sets it against H-Store-style
  partitioned execution, where a transaction confined to one partition needs no locks at
  all because that partition's single thread runs transactions one after another. Taken
  here: one shard's part of a command is requested in one step, as one message, and its
  single thread executes it whole, which makes a command on keys of one shard atomic with
  no lock state at all; and, for a command on keys of several shards, a little state per
  key in place of a lock manager and the wait for one's turn. Not taken: all partitions
  agreeing in advance on one order of the transactions (Calvin's deterministic
  sequencing), on which the paper's distributed setting rests; see
  [Atomic across shards](#atomic-across-shards) for what takes its place.
- Seastar, the framework of ScyllaDB ([shared-nothing design](https://seastar.io/shared-nothing/),
  [`smp::submit_to`](https://docs.seastar.io/master/tutorial.html)): each core owns its
  data, and work for another core is sent as a message through a queue between each pair
  of cores, with messages batched. Taken here: a command sends each other core one message
  with all of the work for that core rather than one message per key, and the reply
  gathers one answer per core.

Measured effect: see [benchmarks](benchmarks.md).

### Atomic across shards

*Status: Implemented and tested. Measured with `MSET` and `MGET` of 16 keys on 2 and 4 cores:
0.80 to 0.88 of the throughput of `split`
([benchmarks](benchmarks.md#what-atomic-commands-across-shards-cost)). On by default (`--multi-key atomic`);
`--multi-key split` turns it off, and a server started with `--peers` always splits. The
code is [`crates/shardcoredb/src/dispatch/ordered.rs`](../crates/shardcoredb/src/dispatch/ordered.rs).*

On a server without replication, `MSET`, `MGET`, `DEL` and `EXISTS` with keys on several
shards, and `MSETNX` (accepted across shards instead of `CROSSSLOT`), become atomic: every
other command sees such a command done completely or not at all, and the order in which
commands appear to take effect agrees with the order in which their replies were received
(strict serializability, for these commands and every single-key command). The shards do
not vote on an outcome as in two-phase commit; they **agree on an order**, after the VLL
paper cited above: a command asks for all its keys at once, on every shard, and runs when
it is first in line on all of them.

This is **locking with an order by age**: a shard holds a command's keys for it, and of
two commands that want the same key the older one goes first. From VLL it takes the
request for all keys at once and a little state per key in place of a lock manager (VLL
keeps two counters next to every record; here there is an entry only for a key that is
reserved, and it says who holds the key and who waits). It does not take what
VLL relies on between partitions, an order of all commands agreed before any of them
asks for a key (Calvin's sequencing layer): here each shard orders what reaches it, and
where two shards would disagree the younger command gives way.

A command whose keys are all on one shard is not concerned: it is one operation, executed
by that shard's thread, as before.

```mermaid
sequenceDiagram
  autonumber
  participant Cl as Client
  participant T as Thread 0 (receives the command, owns a)
  participant X as Thread 1 (owns b)
  participant Y as Thread 2 (owns c)
  Cl->>T: MSET a 1 b 2 c 3
  Note over T: age = (clock, thread);<br/>reserve a here
  T->>X: reserve (age, b=2)
  T->>Y: reserve (age, c=3)
  Note over X: first in line for b:<br/>b is held, memory set aside
  X-->>T: accepted
  Y-->>T: accepted
  Note over T: all accepted: the command is decided
  T-->>Cl: +OK
  T->>X: run
  T->>Y: run
  Note over X,Y: store, let go of the keys
```

**Three steps.** The thread that receives the command is its *coordinator*.

1. *Reserve.* The coordinator gives the command an **age**, a number that is unique and
   never changes, and sends each shard involved one message with the keys it owns (and
   the values of an `MSET`). Its own shard gets the same reservation without a message.
   Nothing is written.
2. *Accepted.* A shard accepts a reservation when its turn has come there: no reservation
   that conflicts with it holds its keys or is older and waiting. From that moment the
   shard **holds** the keys for the command. With the acceptance it sends back what the
   reply needs from it: the values of an `MGET`, how many keys of a `DEL` or `EXISTS`
   exist, whether a key of an `MSETNX` exists. When every shard has accepted, the command
   is decided, and the coordinator answers the client.
3. *Run.* The coordinator tells every shard to run its part (store the pairs, remove the
   keys) and let go of the keys; a command that only reads, or an `MSETNX` that found a
   key, tells them to let go.

Two reservations *conflict* if they share a key and at least one of them writes it.
Reads of the same key hold it together.

**State per shard.** The reservations placed there, each waiting or holding its keys, with
the keys and values it was sent. The single-shard commands that wait for a held key. A
table of the keys that either of them names: who holds the key (one writer or any number
of readers), which reservations wait for it, by age, and which single-shard commands, in
arrival order. The bytes set aside for accepted writes. Everything is found through the
keys of the message at hand, so what a message costs does not grow with the number of
commands under way on other keys. It grows in proportion to the keys of the command: a
command that waits remembers the key it waits for, and is not compared with all of its keys
again each time one of them is let go. The tables are not part of `used_memory`; they grow
with the keys that are named at one time (about 40 bytes each) and are made small again
when a command with very many keys is done.

**The order.** Ages are compared, and the older command goes first:

- A reservation that arrives is placed in age order. It waits while a conflicting
  reservation is older and waiting, or holds the keys.
- If a conflicting **younger** reservation already holds the keys, the shard asks that
  command's coordinator to *give way*. A coordinator that has not yet heard "accepted"
  from all its shards reserves it again on every shard **with
  the same age**; it is then placed behind the older command. A coordinator whose command
  is already decided ignores the request: its "run" is on the way, and the older command
  waits for it.

**Why this is atomic and in one order.** A shard holds a command's keys from "accepted"
until "run", and the coordinator sends "run" only after every shard has accepted. So
there is a moment, when the last acceptance arrives, at which every key of the command is
held for it on every shard: its *decision point*. Between two conflicting commands the
one that runs first on a shard was decided first, because the second can only be accepted
there after the first has run; so they run in the same order on every shard, which is the
order of their decision points. Every command behaves as if it had happened whole at its
decision point, and that point lies between the arrival of the request and the reply.
What a shard reads at "accepted" (the values of an `MGET`) is what it would read at the
decision point, because nothing can change a held key in between. This is two-phase
locking with the ages deciding who waits; the ages are not needed for correctness, only
for progress, so they need not follow real time.

**Single-key commands** (and commands on keys of one shard) take no reservation, and meet
one on the owning thread:

| The key is | A read (`GET`, `TTL`, `EXISTS`) | A write |
|---|---|---|
| not reserved, or reserved by commands that still wait | passes | passes |
| held for reading (`MGET`, `EXISTS`) | passes | waits |
| held for writing (`MSET`, `MSETNX`, `DEL`) | waits | waits |

A command may pass a reservation that waits because that command cannot be decided, let
alone answered, before this shard accepts it. It must wait for one that holds the key,
because the command may be decided already and its reply seen: a `GET` would return a
value older than a reply another client has in hand. A write must wait for a read hold as
well, or an `MGET` would combine one shard's state from before two writes with another
shard's state from between them. Commands that wait are run in arrival order as soon as
their keys are let go, and a reservation that arrives after such a command waits for it,
so a command waits for the reservations that were on the shard before it and for no
others. A thread whose shard has no reservation, and which coordinates no command, pays
one test of a counter per command.

**One connection.** The commands of a connection take effect in the order it sent them.
Its multi-shard commands are decided in that order: a command accepted everywhere waits
for the earlier ones of its connection. A single-shard command that follows a multi-shard
command not yet decided, and names one of its keys, is itself sent as a reservation on
its one shard and decided after it (two round trips for that command); one that names
other keys is executed as always. Replies leave in request order as before.

**No deadlock, no starvation.** Take the oldest command in the server that is not decided.
On a shard it can be kept waiting by three things only.

- *Another reservation that waits*: none, since none is older.
- *A reservation that holds one of its keys.* If that command is decided, its "run" is on
  the way. If not, it is younger and was asked to give way when the oldest arrived; it is
  reserved again, which puts it behind: each shard lets go of its keys and places it anew
  in one step, so that nothing younger gets in between.
- *A single-shard command that waits for one of its keys and arrived before it.* Such a
  command has no age of its own, and what it waits for need not conflict with the oldest
  command itself, so it **inherits** the age of the oldest reservation that waits for it,
  and passes it on to the commands it waits for in turn. From then on it is treated like a
  reservation of that age: younger commands that hold its keys are asked to give way, and
  no younger one gets its keys before it. Single-shard commands that arrive later do not
  keep the oldest command waiting.

Whatever the oldest command waits for is therefore either under way or waits for nothing
younger, so the oldest command waits for messages only and is decided. A command keeps its
age through every retry and every thread gives out growing ages, so each command becomes the
oldest in the end. A command gives way at most once per shard to each older command.

**How many commands can go first.** Only an older command that arrives later *overtakes*: it
is placed in front. A younger one never does, since a command that has reached a shard is
there until it has run, also while it gives way. Which commands are older depends on the counters the ages come from, and
these can be far apart, since a thread may have coordinated 100,000 commands while another
has coordinated none. So a shard sends its counter with every answer (accepted, refused,
give way), and the coordinator goes on from there. Once a command has reached a shard, the
shard's counter is past the command's age, and every thread that hears from the shard gives
out younger ages from then on. What another thread has given out before, and sent to that
shard, is still without the shard's answer at that moment, so it is undecided. Therefore a
command is overtaken, for each other thread, by **no more commands than that thread has
under way at one moment**: what its connections have sent and have no reply to, which is
one command per connection without a pipeline, and is bounded with one by the limit on
what a connection may have under way ([below](#atomic-across-shards), *Bounds*). In a
simulation with four connections on the other thread a command waits for at most eight
others, four that were there first and four that overtake it, with the counters 0 to 20,000
commands apart. A command that another shard refuses for want of memory gets no answer from a
shard where it waits, so such a shard sends its counter when it is told to drop the command;
only the refused commands of one round trip come on top of the bound. Single-shard commands are not counted here: those that arrive later pass a
reservation that waits, and do not keep it waiting.

**The age** is `(clock, thread)`: a counter per thread with the thread's number below it,
raised past every age that reaches the thread's shard and to the counter of every shard
that answers the thread. No thread shares it with
another, so there is still no atomic in the data path. Because the decision point
argument does not depend on the ages following real time, a shared atomic counter would
do as well (it would be one `fetch_add` per multi-shard command, on a cache line shared by
all threads, to be fairer between threads by a few microseconds); the code takes ages
from one small type so that it could be exchanged.

**Memory limit.** A shard accepts a write only if its free memory covers the pairs it was
sent, on top of what it has set aside for writes accepted earlier, and sets that much
aside until the part has run; other writes on the shard are refused meanwhile if they
would use it. With a [policy that evicts](#eviction) the shard first evicts other keys until
that much is free, for the command and for the other writes alike, and refuses only if it may
not evict enough. If a shard cannot, it refuses with `-OOM`, the coordinator withdraws the
command everywhere, and nothing is stored. A part that runs therefore cannot fail, which
is why the client can be answered at the decision point. What is free has to be known
without trying, so it is the lower bound a replicated shard uses as well (see
[Replication: memory](replication.md#memory)): a command across shards is refused up to
two segments (2 MiB) and 1/256 of the live bytes before a shard is full, where a command
on one shard is still stored.

**Eviction.** From the moment a shard accepts a part until the part has run or is
withdrawn, the store evicts none of the keys it names, read or written. So a key that an
`MSETNX` has found missing or an `EXISTS` has counted is still so when the command takes
effect, and no pair goes to make room for a later pair of the same command. Before that, keys
are evicted as at any other time: a reservation that waits for its turn protects nothing, and
what an `MSET` replaces may be evicted to make its room.

**Copies of hot keys.** An `MGET` or `EXISTS` across shards reads on the shards that own
the keys, never from a thread's copies. A shard that is about to accept a write to a key
it has copied out first takes the copies back and waits for every thread to confirm, so
no thread can answer from a copy once the command can be decided. The key is copied anew
when it is read again, so such a write costs two messages per thread where a write on one
shard costs one. It counts as a write of the key like any other: a key that is written too
often for its reads is not copied for a while (see [Hot keys](#hot-keys)). Single-key reads of
copies are otherwise unchanged, including the window described under
[Hot keys](#hot-keys) and in [Limitations](limitations.md) in which two threads disagree
while a *single-key* write to a copied key is in progress; this design does not close
it.

**What a read hold costs.** A shard holds the keys of an `MGET` or `EXISTS` from
"accepted" until the coordinator's "let go" arrives, which is one trip to the coordinating
thread and back; it cannot be shorter, because until the last shard has accepted, a write
let through on the first could show the command two states that never existed together.
A single-key write to one of those keys that arrives in between waits that long: two
handovers between threads, each of which waits for the receiving thread's next loop
iteration (microseconds when both threads are busy, and a wake-up through the eventfd
when one sleeps). Reads of the key are not delayed. A workload of `MGET` with `SET` on
the same keys has not been measured.

Commands across shards that conflict with each other run one after another, each with such
a trip of its own: many clients that `MSET` the same few keys get one command per trip out
of the server together, however many cores it has. Counted on 4 threads with 64 clients
that all write the same 8 keys: 9 messages per command (reserve, accepted and run for each
of the three other shards), hardly a retry (5 in 25,600 commands), and 6 times that a thread
goes to sleep and is woken again, since there is nothing else to do between the turns. The
time goes into those wake-ups, not into the queue, whose length does not matter. With
`--spin-us 50` and pipelined commands the same load ran 2.4 times as fast. Commands on
different keys do not wait for each other.

**A shard that is held up holds up others.** A command is decided when the last of its
shards has accepted, and until then the other shards hold its keys. If one thread is busy
with something long (a command with very many keys or a very large value, a snapshot that
waits for the disk), the commands across shards that need it stay undecided, and on every
healthy shard the writes of their keys wait as well, and the reads if the command writes.
With `split` only the commands that need the busy shard wait. Keys that no such command
names are not affected, and neither is a command that only waits for its turn: it holds
nothing on that shard yet.

**Deadlines.** Time does not stop for a held key. A reservation therefore carries the
time its coordinator read when it sent it, and every shard judges the deadlines of the
command's keys by that one time (and raises its own clock to it, so that the commands it
executes afterwards do not see an earlier time). An `MGET` of two keys that expire a
millisecond apart sees both or neither or, if its time lies between the deadlines, the
later one, never only the earlier one. A key that has expired by that time is removed when
the shard accepts, so a later command with an earlier time does not find it again. One
window is left: a key whose deadline lies between that time and the moment its shard
accepts, and that the shard has already removed (its sweep, or a command that touched the
key), reads as missing although it had not expired at the command's time. The window is as
long as the reservation takes to be accepted: one handover between threads, longer when
the command waits behind another. The reverse exists as well. A shard that has accepted does
not look at the key again, and a deadline that passes while another shard keeps the command
waiting is not held up by the held key. An `MGET` can then return a value whose deadline
passed after the `MGET` was sent, next to a value of another shard that was written after
that deadline, although a `GET` in between already found the key gone. So for a key whose time
runs out while such a command is under way the order of commands is not strict. The sweep and every command treat a held key like any
other: an expired key is removed while it is held, and the command's part then acts on
what is there (a `DEL` that counted the key at its time finds nothing to remove; an `MSET`
stores its pair).

**Lost clients, stopping.** A reservation belongs to the coordinating thread, not to the
connection: once a command has been parsed it is carried through to "run" or withdrawn
whether or not its client is still there, and results for a connection that was closed or
given up are dropped as before. Nothing is persistent, so a server that stops leaves
nothing behind.

**Bounds.** Everything that waits stands for a result a connection is waiting for, and a
connection is paused (its requests are neither parsed nor read) while it waits for 1024
results or its pending output is at `--output-buffer-limit` (1 MiB by default). A
multi-shard command counts one result per key (an `MGET` one more, its decision), and its
keys and values count in the pending output until it is answered (the values an `MGET` has
received so far count as output from the moment they arrive, for
`--output-buffer-hard-limit` too, although the reply is only certain when the last shard
has accepted); a single-key command that waits for a key counts one result, and at least
64 bytes, as it does while it travels between threads today, not its length. So with C
connections a shard has at most 1024 × C reservations and waiting commands (512 × C
reservations, each of two keys or more), and the keys and values of reservations it keeps
are at most C × (the limit plus one command, since the limit is checked between commands);
the coordinating threads keep the same bytes once more until the commands are decided. The
bytes of a waiting single-shard command are bounded by its number only: at most 1024 per
connection, each as long as a request may be, for as long as the key is held. At the limit
nothing is refused or dropped: the connection is paused until replies have come back. That
the values of an `MSET` count is on purpose: while the command is undecided they are in
memory twice, for as long as another command or a busy shard keeps it waiting, and nothing
else would bound them. It means that a pipeline of large `MSET`s has at most about the limit
in values under way, 16 commands of 16 values of 4096 bytes with the default of 1 MiB,
where `split` pauses for the number of results only, after 85 of them. One command is always
taken, however large. The
keys and values of commands that wait do not count towards `--output-buffer-hard-limit`.

**Snapshots.** A shard's part of a snapshot is still an exact image of that shard at one
instant, and the instants of the shards still differ. Two things follow for multi-shard
commands. A snapshot that starts while a command is under way can hold some of its pairs
and not others (half of an `MSET`). And a command is answered when it is decided, before
"run" has reached every shard: a shard that is asked to start a snapshot while it holds
keys for a write it has accepted starts it when those writes have run or been let go, so
that a snapshot asked for after a reply contains that write. Only the writes accepted
when the request arrives are waited for, so later commands cannot put the snapshot off.

**Commands without a key.** `DBSIZE`, `INFO`, `SAVE` and `BGSAVE` look at every shard and
name no key that would keep them in order. With ordered commands under way, two things
keep them where they belong:

- *In the pipeline.* Such a command is handled when the replies to all commands its
  connection sent before it are there, and after a `DBSIZE` or `INFO` the connection's
  next command is taken when that has been answered. A connection that sends one of them
  alone does not wait. It is the same with `split`, where a
  [transaction](#commands-without-a-key-and-blocking-commands) with one of these commands
  in it holds keys.
- *After what has been answered.* The figures of a shard wait, like its snapshot, for the
  writes the shard has accepted, so `DBSIZE` never misses a key of an `MSET` whose reply
  any client has seen. It is still not one instant across shards: of a command that has not
  been answered it can count the keys of some shards and not those of others.

Of the commands that other connections of the same thread sent before a `BGSAVE` and that
have not been answered, the snapshot may contain any part; and on a shard that had to wait
it can contain commands received after the `BGSAVE`.

**Cost in messages**, per other shard that owns keys of the command:

| Command | `split` | `atomic` |
|---|---|---|
| Keys of one shard | 0 or 2 | the same |
| `MGET`, `EXISTS`, `MSET`, `DEL`, `MSETNX` across shards | 2 (operation, result) | 3 (reserve, accepted, run); the reply leaves after the first two, one round trip as with `split` |
| refused by one shard | | from each other shard one message more, its counter, if it had not accepted |
| giving way | | 1 request, then a new reservation per shard |
| A single-shard command that follows an undecided multi-shard command of its connection and names one of its keys | 0 or 2 | 4 if the shard is another thread's (reserve, accepted, run, result) |

### Transactions

*Status: implemented and tested, and not measured.*

`MULTI`, `EXEC`, `DISCARD`, `WATCH` and `UNWATCH` with the semantics of Redis, on keys of
any shards. What is said about Redis below was asked of a Redis 8.12.2 server; where a
client can see a difference, it is in the [list at the end](#differences-from-redis).

**In short.** Between `MULTI` and `EXEC` commands are checked and queued on the connection;
no shard knows of them and no key is held. `EXEC` makes them one command of the kind
described under [Atomic across shards](#atomic-across-shards): each shard gets one
reservation with its share of the queue, holds the keys of the share, and carries the share
out when every shard has accepted. `WATCH` notes a number per key on the shard that owns
it, which changes whenever the key does, and the reservation is accepted only if the number
is still the same. A transaction whose keys are all on one shard needs no reservation: it
is one operation, executed in one go by that shard's thread.

```mermaid
sequenceDiagram
  autonumber
  participant Cl as Client
  participant T as Thread 0 (owns a)
  participant X as Thread 1 (owns b)
  Cl->>T: WATCH b
  T->>X: watch b
  X-->>T: number of b
  T-->>Cl: +OK
  Cl->>T: MULTI, INCR a, SET b 1, GET a
  T-->>Cl: +OK, +QUEUED, +QUEUED, +QUEUED
  Cl->>T: EXEC
  Note over T: reserve a here:<br/>INCR a, GET a
  T->>X: reserve (age, b watched with its number, SET b 1)
  Note over X: first in line, number unchanged,<br/>memory set aside: b is held
  X-->>T: accepted
  Note over T: decided, at this time
  T->>X: run (time)
  Note over T,X: each carries out its share in order,<br/>lets go of its keys
  X-->>T: replies of the share
  T-->>Cl: array of 3 replies
```

#### Queueing

A connection in a transaction keeps the request bytes of the queued commands in one buffer.
Each command is checked when it is queued, for its name and the number of its arguments,
and for nothing else. A command outside a transaction pays one test of a flag.

| Inside a transaction | Reply at once | `EXEC` afterwards |
|---|---|---|
| A known command with a valid number of arguments | `+QUEUED` | Carries it out |
| An unknown command, or a wrong number of arguments (also of `MULTI`, `DISCARD`, `WATCH`, `UNWATCH`) | The error it has outside | `-EXECABORT Transaction discarded because of previous errors.`, nothing is carried out |
| `EXEC` with an argument | `-EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command`; the transaction is over, and no key is watched any more. The same outside a transaction | |
| `MULTI` | `-ERR MULTI calls can not be nested` | Not affected |
| `WATCH` | `-ERR WATCH inside MULTI is not allowed` | Not affected |
| `UNWATCH` | `+QUEUED` | Element `+OK`; a watched key that had changed still makes `EXEC` fail |
| `SAVE` | `-ERR Command not allowed inside a transaction` | `-EXECABORT …` |
| `MSETNX` on keys of several shards | The `CROSSSLOT` error; on keys of one shard it is queued | `-EXECABORT …` |
| A command that is more than the transaction may hold | `-ERR transaction too large …`, and the queue is freed | `-EXECABORT …` |

`EXEC` and `DISCARD` outside a transaction are errors (`-ERR EXEC without MULTI`), an empty
transaction answers an empty array, and an error that shows only when a command is carried
out (an option of `SET` that does not exist, a value that is not an integer, a key of
another type, a last key of an `MSET` or field of an `HSET` without a value) is that
command's element in the reply, while the other commands take effect. Nothing is rolled
back.

#### EXEC

The coordinator goes through the queue once and gives each command to the shard of its key.
A command on keys of several shards (`MGET`, `MSET`, `DEL`, `EXISTS`) is divided as it is
outside. A shard's **share** is the list of what falls to it, in the order of the
queue, each entry with its number in the queue: a whole command as request bytes, or one
shard's part of a divided one. The share names the keys to hold, a key that is both read
and written being held for writing, and the watched keys of the shard, held for reading,
with their numbers.

If one shard has everything, watched keys included, the share is sent to it as one plain
operation. It waits like a single-key command for a key that is held, and is then executed
from first entry to last. Otherwise:

1. *Reserve* works as for an `MSET`, with the same ages, the same giving way and so the
   same argument that there is no deadlock and no starvation.
2. *Accepted.* A shard whose turn has come compares the numbers of the watched keys, sets
   aside the memory of the share, and answers *accepted* with the earliest deadline among
   its watched keys. If a number differs it sets nothing aside and the deadline is 0. The
   numbers are compared again at the moment of the answer, which is later if copies of hot
   keys have to be taken back first.
3. *Decided.* When all have accepted, the coordinator reads the time. If a deadline of a
   watched key has passed, the key has expired or has changed: the coordinator withdraws the
   command, and the client gets the null array. Otherwise it sends *run* with that time, by
   which every shard carries out its share.
4. *Replies.* Each shard sends back the encoded reply of each entry, and the coordinator
   puts the array together. **The client is answered now**, not at the decision as an
   `MSET` is: one more message per shard, and a second round trip before the reply.

**Why the replies come last.** An `MSET` is answered at the decision because its reply is
known there. What `INCR a` or `GET a` answer in the middle of a transaction depends on the
entries before them. A shard could find that out at step 2 by carrying the share out on
copies of its keys and exchanging them for the keys at step 3; that saves the second round
trip, but it copies every value that is changed, which for a large hash or list is out of
proportion, and every command would need a form that works on copies. Carried out at step 3
by the same function that executes them outside, commands behave the same, including those
of data types to come. How long keys are held for others is the same either way: from
"accepted" to "run".

**Commands that depend on each other.** Entries on one key are on one shard and are
executed in order, each seeing what the earlier ones did: `INCR n`, `GET n`, `SET n 9`,
`INCR n`, `DEL n`, `EXISTS n` answers 6, 6, OK, 10, 1, 0 if `n` was 5. Entries on
different shards do not see each other, and need not: all keys are held, so no order
between them can be observed.

**Why a changed key is not answered at once.** The first shard that finds one could end the
transaction. But the null array tells the client that the change has happened, so the
transaction needs a place in the order of all commands, behind what its connection has sent
before. If it were answered while an earlier `MSET` of the connection still waits for its
turn, a `GET` behind it in the pipeline could be carried out before that `MSET`, and find
what was there before the change. When all shards have accepted, all keys are held at one
moment, and that is the place. A refusal for want of memory says nothing about other
commands, and is answered at once.

*Not taken:* `MSETNX` on keys of several shards. It is the one command today whose effect
on one shard depends on another one. The shares would have to stop there: each shard
involved carries out its entries up to the `MSETNX`, reports whether one of its keys exists
at that point, and goes on when the coordinator has told it the answer, still holding its
keys. That is one more round trip per such command, and a new state of the protocol, a
decided command that stands still halfway, for one rare command. It can come with the
first command that needs it outside a transaction as well (`RENAME`, `SMOVE`).

**Order on the connection.** As for commands on several shards today: a transaction is
decided after the earlier commands of its connection, one on a single shard that names a
key of an undecided earlier command is sent as a reservation, and replies leave in request
order.

**Memory.** A shard accepts a share only if its free memory covers every write in it, as if
none of them released anything, and sets that much aside. If it does not, the whole
transaction is refused with `-EXECABORT Transaction discarded because of: OOM command not
allowed when used memory > 'maxmemory'.`; a share without writes is never refused. So no
command fails for lack of memory halfway, as in Redis. The same is asked before a
transaction on one shard. A command that writes a stored value anew (`EXPIRE`) is counted
with the longest value the key has or an earlier entry gives it. A collection is counted
once for all writes of the transaction to it ([Data types](#data-types)). One case is not
covered: when a transaction removes fields of a hash or members of a set or sorted set and then writes
to it, the chunks that were put together can need more for a moment; on a shard that is full to
that point, this write fails with the `OOM` error and the others take effect. With eviction,
the bytes are set aside by evicting keys that are not held. The keys the share names, read or
written, are held until it has run, also if the bytes it needs were free from the start: a
write can evict all the same, because free bytes are not all in one place. A command added to the server has to bring two things:
which keys it writes, and an upper bound for the memory it takes.

**Copies of hot keys** are taken back before a share that writes them is accepted, and
entries never read from a copy, as for an `MSET` and `MGET` today.

#### WATCH

*Status: Implemented. The code is in
[`engine/watch.rs`](../crates/storage/src/engine/watch.rs) and
[`dispatch/transaction.rs`](../crates/shardcoredb/src/dispatch/transaction.rs).*

Each shard has a table of the keys that are watched on it: the hash of the key, how many
connections watch it, and a number that is another one after every change. (Two keys with
the same 64-bit hash share an entry: a change of one then counts for the other as well, so
a transaction can fail for nothing, and is never carried out wrongly.) `WATCH` sends each
shard its keys; the shard enters them and answers with their numbers, which the connection
keeps. The keys of one `WATCH` are entered shard by shard, not at one moment, but all of
them before `+OK`, so no change made after the reply is missed. To find out whether a key
has changed, `EXEC` looks it up, which removes it if it has expired, and compares the
number.

The number is raised where the storage engine changes a key, and only if it does: there are
four such places (an item of a key written or its deadline changed, a chunk of a split
collection, a removal, and the sweep, which removes expired keys by itself), and one test
of a pointer in each while nothing is watched. A key that the shard itself removes, because
it has expired or to make room, has its number raised in the same call that removes it,
never later. That gives what Redis does:

| Between `WATCH` and `EXEC` | `EXEC` |
|---|---|
| The key was written by anyone, also by this connection before `MULTI`, also with the same value; got, lost or changed a deadline; was created; was created and deleted again | Null array, nothing is carried out |
| The key expired, whether or not anything has removed it yet | Null array |
| The key was evicted | Null array |
| A command changed nothing: `DEL` of a missing key, `SET NX` on an existing one, `SET` of a missing key with a deadline that is past, `INCR` of a text, `PERSIST` without a deadline, `SADD` of a member that is there, `SREM` or `HDEL` of one that is not | Carried out |
| The key had already expired when `WATCH` was sent | Carried out |
| Watched again after a change | Null array: the first number counts |

`EXEC`, whatever its outcome, `DISCARD` and the end of the connection give up all watched
keys, and so does `UNWATCH`. An `EXEC` after a queueing error answers `EXECABORT`, also if a
watched key has changed. An `EXEC` with an empty queue still looks at the watched keys. The
coordinator sends the shards a message for it, or, for an `EXEC` with everything on one
shard, that shard does it when it has compared the numbers. `INFO` has the number of keys
that are watched, `total_watched_keys`.

A `WATCH` is like a read on the shard: if a key is held for a write, it waits until that
has run, or a write answered earlier would count as a change. It is taken from the pipeline
when the connection's earlier commands have been answered, for the same reason, and an
`EXEC` when the `WATCH` before it has been.

A client that reads a watched key after the `+OK` and finds a value sees the one that the
number stands for, or a later one, also if the value comes from its thread's
[copy of a hot key](#hot-keys): the numbers travel in the same queue as the updates of the
copies, behind them.

*Not taken:* a version in every stored item, which needs no table but costs bytes for every
key in the store, and says nothing about a key that is missing; and holding the watched
keys, with which one idle client could stop the others.

#### Time

The whole transaction has one time, so a key that a `SET … PX 1` in it has stored is there
for all later entries. It is the time of the decision and not of the reservation as for
other commands across shards, because deadlines are computed from it (`EXPIRE k 1`) and a
reservation can have waited. The window described under *Deadlines* above stays: a key
whose deadline lies between that time and the moment a shard runs its share may have been
removed already.

#### Limits

| | Limit | Beyond it |
|---|---|---|
| Entries: queued commands, where each key of a command on several keys counts as one, plus watched keys | 16,384 per connection | The command is refused, `EXEC` answers `EXECABORT`; a `WATCH` is refused and watches nothing new |
| Bytes of the queued requests and the watched keys | 16 MiB per connection | The same |
| Time between `MULTI` and `EXEC` | None: an open transaction holds no key and keeps nobody waiting, only its bytes | |
| Time a shard is taken up by one share | None of its own; at most 16,384 entries. Less than 10 ms with small values is the aim. Not measured yet: a share of 16,384 small writes, and the longest wait of another client of that thread meanwhile. If it takes longer, the limit is lowered or the time is stated here | |
| Size of the reply | `--output-buffer-hard-limit`, as for every command. The transaction has been carried out when the connection is closed. What the replies take until then: [Clients that do not read](#clients-that-do-not-read) | |

Libraries send ordinary pipelines as transactions (redis-py does by default), with
thousands of commands, hence a limit in the thousands. With C connections the queues take
at most C × 16 MiB. They do not count towards `--max-memory`, as input does not today. From
`EXEC` to the decision the bytes exist twice, as those of an `MSET` do. For flow control an
`EXEC` counts as many outstanding results as it has entries, so a connection is not read
further while a large one is under way.

#### Lost connections

If a connection is lost before its `EXEC` has been received, the queue is dropped and
nothing has happened. If it is lost afterwards, the transaction is carried out or fails as
if the client were there, whole in either case, and the reply is dropped. A client that
loses its connection while waiting for the reply cannot know which, as with Redis.

#### Commands without a key, and blocking commands

- `PING`, `HELLO`, `CLIENT`, `COMMAND`, `LASTSAVE` and `DEBUG` are carried out by the
  coordinator when it puts the reply together.
- `DBSIZE`, `INFO` and `BGSAVE` ask every shard, name no key that would order them, and are
  carried out after the other entries have run and let go of their keys, as if they had
  been sent right after the transaction. Their replies stand in their places. Carried out
  in their place, they would have to wait, while keys are held, for the writes of others.
- The server has no blocking command yet. One that is added has to have a form that does
  not wait: in a transaction `BLPOP` takes an element if there is one and answers null
  otherwise, whatever its timeout. Clients blocked elsewhere on a key that a transaction
  fills are served when the share has run, not between its entries.

#### With `--multi-key split` and with `--peers`

*`--multi-key split`*: nothing is ordered across shards, so a transaction has to be on
**one shard**, which it is with a hash tag. The first key that `WATCH` or a queued command
names chooses the shard. A command that names a key of another one gets the `CROSSSLOT`
error and `EXEC` answers `EXECABORT`, as in Redis Cluster; a `WATCH` gets the error and
watches nothing new. Carrying such a transaction out in pieces is not offered: a client
that sends `MULTI` asks for the opposite.

*`--peers`*: refused, and nothing of a transaction reaches a log. It would have to be one
entry in the log of its shard, and across shards an agreement between replication groups,
which do not exist.

- `MULTI` is answered `+OK`. Every command after it, also one without a key and `MEMBER`,
  is refused with an error that says that transactions are not available with `--peers` and
  that nothing was done, and `EXEC` answers `EXECABORT` with the same words. `DISCARD`
  answers `+OK`. After `EXEC` or `DISCARD` commands work again.
- `WATCH` is answered with the same error.
- These replies take their places in the reply queue, so none of them overtakes the reply
  of an earlier command of the connection that waits for the log.

If `MULTI` itself were refused, a client that sends all in one pipeline would have its
commands carried out one by one, without the protection it asked for.

#### Cost in messages

Per other shard that has a share:

| | Messages | Round trips before the reply |
|---|---|---|
| Transaction on one shard | 0, or 2 if it is another thread's | 0 or 1 |
| Transaction across shards | 4 (reserve, accepted, run, replies) | 2 |
| With `DBSIZE` or `INFO` in it, however many | 2 more, for every other thread | 1 more |
| `EXEC` that fails because a key changed | 3 (reserve, accepted, withdraw); 2 if everything is on that shard | 1 |
| `WATCH` | 2 | 1 |
| Giving up watched keys | 1 per shard with such keys, in the batch that is sent anyway; 0 after an `EXEC` with everything on one shard | |

#### Differences from Redis

1. A transaction has a limit of 16,384 entries and 16 MiB.
2. A lack of memory is reported by `EXEC` only, not when a write is queued. It is judged
   per shard and by an upper bound: a transaction with writes can be refused although it would
   just have fitted (from about 2 MiB before its shard is full, as an `MSET` across shards
   is), and one that deletes before it writes gets no credit for what it deletes.
3. `DBSIZE` and `INFO` count all writes of their transaction, also those queued after them,
   and like outside a transaction not at one moment across shards: writes of other clients
   can be counted on some. `BGSAVE` is answered as outside (`Background saving started`,
   or an error if one is running), not with `Background saving scheduled`.
4. With `--multi-key split` all keys must be on one shard, as in a slot of Redis Cluster,
   but what shares a shard is not what shares a slot, except by a hash tag.
5. `MSETNX` on keys of several shards is refused in a transaction, with the `CROSSSLOT`
   error.
6. With `--peers` there are no transactions.
7. A snapshot can hold the effect of a transaction on some shards and not on others, if it
   starts while the transaction is under way. On one shard it holds the share whole or not
   at all.
8. A `GET` answered from a copy of a hot key can, for a transaction on one shard as for a
   single write, be answered with the old value on one thread while another has the new
   one (see [Hot keys](#hot-keys)). A transaction across shards does not have this window.
9. The window of a key that expires just while a transaction runs, under *Time*. It is there
   for a watched key as well: one that expires between the decision and the moment its shard
   runs the share can be missing for a `GET` in a transaction that was carried out.
10. `RESET` and `QUIT`, which end a transaction in Redis, are not commands of this server.
    When they are added they have to.

#### How it is tested

- The model test of the ordering (`tests/ordering.rs`) has transactions with and without
  watched keys among its commands: under every order of messages there must be one
  sequential order of all commands that explains all replies, and a transaction must fail
  if that order has a change between the `WATCH` and the `EXEC`, and must not otherwise.
- The model test of the storage engine compares the number of a watched key with what the
  random commands did to it, strings and hashes of both forms, with expiry, the sweep, the
  cleaner and snapshots: another number after every change, the same one without any.
- The differential test sends the same transactions to Redis, with wrong commands, watched
  keys changed by a second connection, expiry, and every row of the tables above.
- On a real server: transfers between accounts on several shards, by transactions and by
  `WATCH` with retries, while others add up all accounts with `MGET`; the sum must never
  differ, and no transfer may be lost. Connections cut at every stage; afterwards no key may be held or watched.
- Faults put in on purpose, each of which a test has to find: no comparison of the numbers,
  no number raised when the shard removes an expired key or evicts one, or raised only
  later than the removal, a `WATCH` that does not wait for a held key, watched keys that are
  not given up, a deadline judged by each shard's own time, a memory bound that ignores an
  earlier entry.
- With `--peers`: `SET`, `MULTI`, `SET`, `EXEC` in one write gives the four replies in that
  order, and the second `SET` is not stored; after `EXEC` and after `DISCARD` commands work
  again.
- The benchmark of plain `GET` and `SET` must not become slower.

## Hot keys

*Status: Implemented, on by default (`--hot-keys`, see
[Server options](configuration.md#hot-keys)).*

A key lives on one shard, so a key that most clients read puts all of its reads on one
thread, and every read of it that arrives on another thread pays for a trip to the owner
and back. A shared-everything server such as Valkey with I/O threads spreads the same
reads over its threads. To close that gap, the owner of a key that is read far more than
the others gives every other thread a read-only copy, and `GET` of that key is answered
where it arrives. The code is [`crates/shardcoredb/src/hot.rs`](../crates/shardcoredb/src/hot.rs).

```mermaid
sequenceDiagram
  autonumber
  participant A as Thread A (copy)
  participant O as Owner thread
  participant B as Thread B (copy)
  Note over O: sampled GET counts:<br/>key k is hot
  O->>A: copy k = v1
  O->>B: copy k = v1
  A-->>O: ack
  B-->>O: ack
  Note over A,B: GET k answered locally
  A->>O: SET k v2 (from a client of A)
  Note over O: apply v2, hold the reply
  O->>A: copy k = v2
  O->>B: copy k = v2
  A-->>O: ack
  B-->>O: ack
  O-->>A: +OK (after the last ack)
```

**Detection, on the owner.** One `GET` in 8 that the owner executes is counted in a
count-min sketch of 4 × 1024 16-bit counters (8 KiB per thread) with conservative update;
every 4096 samples all counters are halved, so a count is a decaying share of recent reads.
A key whose estimate reaches 64 (about 0.8% of the owner's reads or more) is copied, up to
16 keys per shard and values of up to 4096 bytes. At the end of each window a copied key
loses its copies if the owner's own connections read it fewer than 4 times in the sample,
or if it was written more than once per 32 reads. The owner sees only its own connections'
reads of a copied key, about one in N with N threads when the kernel spreads connections
evenly; the rules scale by that. A key given up for its writes is not copied again for 64
windows, so a key that is read and written a lot is not copied and given up over and over.

The write limit is strict because a write to a copied key waits a round trip through every
other thread before it is answered, and in a pipeline every read that follows the write on
that connection goes to the owner. With one write per 10 reads of one hot key (`mixed-hot`)
and a first limit of one write per 4 reads, a first measurement at 4 cores and pipeline 16
was slower than the build without copies; that measurement was of code changed since and is
not published. With the limit of one write per 32 reads, `mixed-hot` keeps no copies and
matches the build without them; see [benchmarks](benchmarks.md#hot-keys-2026-12-29).

**Copies.** A thread's copies are a hash table keyed by the 64-bit hash of the whole key,
which is also the routing hash of a key without a hash tag, so a hit costs one lookup with no
second hash. Keys with one hash tag share a shard but not this hash, so each can be copied
on its own. A copy holds the value and the deadline.

**Writes.** Every command other than `GET`, `MGET`, `EXISTS`, `TTL` and `PTTL` on a copied
key (including its part of a multi-key `DEL` or `MSET`, and an `MSETNX` on its shard) is
applied by the owner as usual; then the owner sends every other thread the key's new state
(value and deadline, or "gone") and holds the reply until every thread has acknowledged it. Messages from the owner to a thread travel
in order in their ring, so a copy only ever moves forward. Acknowledgements also travel in
order, so the owner's rounds complete in the order they began and are kept in a queue.
A copy is dropped the same way, with acknowledgements, and the owner forgets the key only
once no message about it is unacknowledged, so a later write never skips a thread that
still has a copy.

**What a read sees.**

- Once a write has been answered, a read on any connection returns its value or a later
  one.
- A connection's own commands are never overtaken: a thread answers from a copy only for a
  connection that waits for no result from another thread. Otherwise, in the pipeline
  `SET k v` `GET k`, the copy would not have seen the write yet; and in `GET k` `GET k`, the
  first read could be executed by the owner after a write the copy has not received yet,
  and the second would return an older value than the first. A randomized test found the
  second case.
- While a write is in progress (applied by the owner, not answered yet), one thread can
  return the new value while another still returns the old one. With one thread executing
  every command, Redis shows every reader the new value from the moment of the write.
- A copy of a key with a deadline is not used in the last second before it, because the
  threads read their clocks at different moments of their loops; the owner answers instead.

**What copies are not.** They are not part of a shard: snapshots, `DBSIZE`, `INFO keyspace`
and `--max-memory` do not see them. A thread holds at most `16 × (N − 1)` copies of at most
4 KiB each. A restart starts without copies.

**Cost when no key is hot.** A local `GET` pays a countdown, and one in 8 a sketch update
(4 counters). A remote `GET` checks whether the thread has any copy at all. A write to a key
of the thread's shard checks whether the shard has copied any key out. See
[benchmarks](benchmarks.md#hot-keys-2026-12-29) for the measured cost.

**Borrowed ideas.** No code was taken from any of these.

- Finding the heavy hitters with a small sketch of sampled reads: the count-min sketch
  (G. Cormode and S. Muthukrishnan, "An improved data stream summary: the count-min sketch
  and its applications", *Journal of Algorithms* 55(1), 2005), with the conservative
  update of C. Estan and G. Varghese ("New directions in traffic measurement and
  accounting", SIGCOMM 2002), aged by halving every counter periodically as TinyLFU does
  (G. Einziger, R. Friedman and B. Manes, "TinyLFU: A Highly Efficient Cache Admission
  Policy", [arXiv:1512.00727](https://arxiv.org/abs/1512.00727)).
- Copying only the few hottest keys and keeping the copies coherent on every write:
  NetCache (X. Jin et al., "NetCache: Balancing Key-Value Stores with Fast In-Network
  Caching", SOSP 2017) caches hot keys in a switch in front of the storage servers, which
  detect them with a sketch and update the cache on writes.
- Spreading one hot key over several servers: mcrouter's
  [`KeySplitRoute`](https://github.com/facebook/mcrouter/blob/main/mcrouter/routes/KeySplitRoute.h)
  stores a key under several replica names "to mitigate hot keys overwhelming a single
  host"; each client reads one replica, deletes go to all of them, and sets go to one or,
  with `allSync`, to all. The copies here are made only for the keys found hot, and every
  write reaches every copy before it is answered.

## Storage engine

*Status: Implemented; the server runs one `Engine` per shard.*

### Interface

One shard's storage is a pure library behind the `ShardStore` trait: no I/O,
no threads, no locks, no clock.

```rust
trait ShardStore {
    fn get(&mut self, key: &[u8], now_ms: u64) -> Option<&[u8]>;
    fn set(&mut self, key: &[u8], value: &[u8], options: SetOptions, now_ms: u64)
        -> Result<SetOutcome, StoreError>;   // NX / XX; a deadline in ms, none, or KEEPTTL
    fn del(&mut self, key: &[u8], now_ms: u64) -> bool;
    fn expiry(&mut self, key: &[u8], now_ms: u64) -> KeyExpiry;   // TTL / PTTL / EXISTS
    fn set_expiry(&mut self, key: &[u8], expiry: SetExpiry, now_ms: u64) -> bool;  // EXPIRE family, PERSIST
    fn sweep(&mut self, budget: usize, now_ms: u64) -> Sweep;     // look at `budget` slots, free the expired
    fn expiring(&self) -> usize;                                  // keys that have a deadline
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool;
}
```

Rules of the interface:

- The store never reads a clock; the current time is a parameter of every operation.
- Deadlines are absolute milliseconds on the caller's timeline.
- An expired key behaves exactly like a missing one.
- Expiry is lazy, on access; `sweep` collects expired keys that are never accessed again.
- A successful `set` replaces the expiry as well as the value, unless it asks to keep it.

There are two implementations:

- `Engine`: the storage engine described below.
- `HashMapStore`: the trait over a standard hash map. It is the reference model the engine is
  property-tested against. The server uses `Engine`, one per shard.

Counters are built by the server from `get` and `set`. Snapshots are a set of methods on
`Engine` itself (`snapshot_begin`, `snapshot_step` and companions), not part of the trait.
Planned additions to the interface: get-and-set and a scan cursor.

### Layout

```mermaid
flowchart LR
  H["xxh3(key)<br/>64 bits"] --> Dir["Directory<br/>top bits select a segment"]
  Dir --> Seg1["Segment<br/>Swiss table, up to 4096 slots"]
  Dir --> Seg2["Segment"]
  Dir --> SegN["..."]
  Seg1 --> Ctl["Control byte per slot<br/>7-bit hash tag"]
  Seg1 --> Off["8-byte word per slot<br/>40-bit item reference<br/>+ 24 more hash bits"]
  Off --> Log["Log (per shard)"]
  Log --> Head["1 MiB segments,<br/>items appended at the head"]
  Log --> Surv["survivor segment:<br/>items moved by the cleaner"]
  Log --> Big["items over 4096 bytes:<br/>own heap block"]
```

- **Segmented Swiss table.** A directory, indexed by the top bits of the key's hash, points
  to segments; each segment is a small Swiss table of at most 4096 slots. A full segment
  first grows in place in steps of 1/8, then splits in two. Neither touches any other
  segment, so there is no whole-table rehash and no doubling of memory during growth.
- **Slot.** One control byte (a 7-bit hash tag) plus one 8-byte word holding a 40-bit item
  reference and 24 more hash bits. Growing and splitting work from the hash bits stored in
  the slots, without reading the keys.
- **Log.** Items are stored one after the other in 1 MiB segments. A new item is appended at
  the head of the log with a bump pointer: no size classes, no rounding and no alignment
  padding, so an item takes exactly its own size. An item is located by its byte offset in
  the log, which fits the 40-bit reference (512 GiB per shard). An item over 4096 bytes gets
  its own heap block. See [Log and cleaner](#log-and-cleaner).
- **No `unsafe` code** in the crate, and no locks: one log and one index per shard. Items
  are read through byte slices, which is why they need no alignment.
- **Lookups** read a control word, a slot word and the item; a batch of requests can
  overlap these cache misses with prefetch hints. See
  [Lookups and prefetching](#lookups-and-prefetching).

### Lookups and prefetching

A lookup of a key hashes it (xxh3), reads the directory and the segment's header (small,
and in the caches), then the control word of the key's home group, then the slot word
whose tag matched, then the item in the log: two cache lines for a 64-byte item that does
not start on a line boundary. The control words of a segment are stored together, apart
from the slot words, so they take 1/9 of the index (about 12 MB at 10 million keys) and
are the part most likely to be in a cache; a lookup of a key that is not there, and the
probe of an insert, read nothing else. In a store much larger than the caches the slot
word and the item are cache misses, and each depends on the one before it.

A profile of `get_hit` at 10,000,000 keys in the Linux VM (perf with a software clock,
as the VM has no hardware counters) put about 42% of the samples on the first read of the
item, about 13% on the control word, about 13% on the slot word, 3% on hashing and 1% on
comparing the key; bounds checks did not show.

**Prefetch hints for batches.** `ShardStore::prefetch_index(key)` starts loading the
control word and the slot words of a key's home group: both addresses follow from the hash
alone, so the two misses overlap. `prefetch_item(key)` then reads them, takes the first
entry whose tag and hash bits match and starts loading the first two cache lines of its
item. Neither changes anything. A caller with several requests in hand calls the first for
every key, then the second for every key, then executes the requests, so that the misses
of different requests overlap instead of following one another. The server does this for
up to 16 requests at a time: for a pipeline, it parses the requests that have arrived
ahead of the one it executes (a lone request is parsed once, as before), and for the
single-key operations another thread sends it in a batch (the list of keys of a
multi-key command is not hinted). Only keys of the thread's own shard are prefetched. The hints are plain loads whose value is thrown away (`std::hint::black_box`),
not prefetch instructions, so the crate keeps its `#![forbid(unsafe_code)]`.

**Tried and not kept: one cache line per group.** Storing each group's control word with
its 8 slot words (7 slots and a spare byte, to fit 64 bytes), as MICA, CLHT and Dash do,
makes a lookup that finds its key read one line of the index instead of two. It cut
`get_hit` by 13 to 20% and the batched lookup by another 9 to 14%, but the control words
were then spread over the whole index, about 110 MB instead of 12 MB: a lookup of a
missing key took 1.6 to 2.1 times as long and an insert 31 to 66% longer, at 0.4 more
bytes per key.
See [Faster index lookups](benchmarks.md#faster-index-lookups-2026-12-28) for the figures.
The code is not on `main`.

**Prior art.** The bucket of one cache line with short fingerprints next to the
references, tried above, is that of MICA (Lim, Han, Andersen and Kaminsky, NSDI '14),
CLHT (David, Guerraoui and Trigonakis, *Asynchronized Concurrency*, ASPLOS '15) and Dash
(Lu, Hao, Wang and Lo, *Dash: Scalable Hashing on Persistent Memory*, VLDB '20); the tag
bits kept in the index entry are those of FASTER's hash index (Chandramouli et al.,
SIGMOD '18). MICA also prefetches the index buckets and then the items of all requests of
a batch before it processes them; the same two stages are the group prefetching of Chen,
Ailamaki, Gibbons and Mowry, *Improving Hash Join Performance through Prefetching*
(ICDE '04). No code was taken from any of them.

### Item format

```text
flags u8 | klen u8 | vlen u16 | version u32 | [deadline u64] | key bytes | value bytes
```

- The header is 8 bytes, plus 8 for the deadline when the key has one. A key without a
  deadline does not pay for the field.
- The deadline is an absolute `u64` in milliseconds: millisecond resolution as `SET ... PX`
  needs, no maximum TTL, no per-shard epoch to maintain, and Unix timestamps from `PXAT` are
  stored as they are. A 32-bit millisecond field would be 4 bytes smaller but covers only
  49.7 days.
- Keys over 255 bytes or values over 65,535 bytes use a variant of the header with two
  32-bit lengths (8 more bytes).
- `version` is the number of the snapshot that was in progress when the item was last
  written (0 if none was). A snapshot leaves out of its walk the items that carry its own
  number: they were copied just before their first change, or did not exist when it began.
  It is a field of the item in memory, not of the snapshot file.
- The header gives the size of the item, so a log segment can be walked from its first byte
  entry by entry. A log entry has no header of its own on top of the item's.

### Log and cleaner

*Status: Implemented.*

**Liveness.** The index is the source of truth: a log entry is live if and only if the
index points at it. Deleting a key, replacing its value with one of another size, and
expiry leave the old entry behind as dead bytes. Each log segment counts the bytes of its
live entries; nothing else is kept per item. A segment whose count reaches zero is given
back to the allocator at once (one segment is kept as a spare).

**In-place updates.** A write whose encoded item has exactly the size of the one it
replaces is written over it: a counter that keeps its number of digits, a `SET` of a value
of the same length, a new deadline for a key that already has one (only the 8 bytes of the
field are written). Such a write leaves no garbage and does not touch the index, so hot
counters do not turn into a stream of dead entries. Every other write appends at the head
and leaves the old entry dead.

**The cleaner** reclaims dead bytes, one bounded step per iteration of the event loop:

| | |
|---|---|
| Starts | When the dead bytes in closed segments exceed a fifth of the memory the log holds, and at least one segment's worth. Also, whatever the amount of garbage, when the log cannot open another segment or has just refused a write. |
| Stops | When the dead bytes are back under that threshold. It always finishes the segment it has begun. |
| Picks | The closed segment with the highest `(1 - u) * age / u`, where `u` is the live fraction of the segment and `age` the number of segments opened since it was. Before any of those: a segment in which every item has expired. |
| Does | Walks the segment entry by entry. An entry the index points at is copied to the *survivor segment* and its index slot is pointed at the copy; if its deadline has passed it is removed instead. Then the segment's memory is released. |
| One step | Looks at 64 KiB of log entries (an entry counts for at least 64 bytes), so at most 1024 index lookups and 64 KiB copied, plus one item. A thread whose cleaner has work does not go to sleep. |
| On demand | A write that finds the shard full while there is garbage runs the cleaner itself, step after step, until a segment has been released, and then goes ahead. |

- *Why cost-benefit and not the emptiest segment.* The formula is RAMCloud's: the cost of
  cleaning a segment is the live bytes to copy, the benefit is the space freed weighted by
  how long it is likely to stay free, estimated by the segment's age. Taking the emptiest
  segment every time is the same when all data dies at the same rate; when some of it is
  long-lived, it keeps cleaning the segments of fresh data over and over while old segments
  sit just above the cut with their dead bytes never collected. It costs 8 bytes per
  segment and no extra pass, since the choice is one scan of the segment table either way.
- *Why a separate survivor segment.* An item that has outlived a cleaning is more likely to
  stay than one just written. Copying survivors to their own segment keeps them together,
  so that segment stays nearly full and seldom needs cleaning again, instead of diluting
  the head with them.
- *Memory while it runs.* The live entries of one segment exist twice at most, until that
  segment is released: the cleaner needs one segment more than the log held when it
  started. The log keeps the last segment it may ever hold for this, so the cleaner can
  always proceed. Only segments with at least 4096 dead bytes are candidates: a copy can
  lose up to one item's worth of space at the end of a survivor segment, and the cleaner
  must free more than it loses.
- *What it costs.* Cleaning a segment with live fraction `u` copies `u / (1 - u)` bytes
  for every byte it frees. With dead bytes spread evenly, the threshold of one fifth means
  that the segments cleaned are 80% live: 4 bytes copied per byte freed. That is the
  evenly spread case, not a worst case. A segment is a candidate as soon as it has 4096
  dead bytes, so the fullest one the cleaner may pick is a 1 MiB segment with 4 KiB to
  gain: 255 bytes copied per byte freed. That happens when the log is out of segments
  (the 512 GiB a shard can address, or the allocator refusing memory), where the cleaner
  takes whatever there is; and it can happen in normal operation, because the score
  weighs the gain by the segment's age and so can prefer a nearly full segment that is
  much older (about 255 times older, against a half-empty one) to an emptier, younger
  one. What is bounded is the amount of garbage (the cleaner runs only while dead bytes
  exceed the threshold, and every segment it cleans frees more than it loses), not the
  bytes copied per byte freed for a single segment. Workloads whose garbage is
  concentrated do better than 4 to 1, because the segments picked are emptier than the
  average.
- *What it leaves.* When the cleaner has nothing left to do, a shard's log holds its live
  bytes, dead bytes in closed segments of at most a fifth of the log or one segment
  (whichever is more), and at most three more segments: the unfilled parts and the dead
  bytes of the two segments being filled (an open segment is not cleaned) and the spare.
  With little data that is a floor of about 4 MiB per shard; with a lot of it, memory is
  at most 1.25 times the live bytes plus that floor. A test deletes or expires a random
  90% of the keys and holds the engine to this bound.
- *What is not bounded.* The step is fixed. If clients produce garbage faster than one step
  per loop iteration collects it (long pipelines of overwrites do: a thread executes up to a
  turn of every connection before it cleans again), dead bytes grow. With a memory limit
  (`--max-memory`) they grow until the shard is full; from then on every write that needs
  room cleans until it has some, which paces the writers to the cleaner, and the dead
  bytes can be nearly all of the limit that is not live data until the burst is over.
  Without a limit nothing slows the writers down and the log grows until the load drops
  (see [Limitations](limitations.md)).

**Expiry.** Each log segment keeps the latest deadline of any item written to it. Once it
has passed, everything live in the segment is expired, and the cleaner drops the segment by
walking it: one index removal per entry, nothing copied, 1 MiB back at a time, without
waiting for the index sweep to come by. In any other segment the cleaner checks the
deadline of each live entry and removes an expired one instead of copying it. Lazy expiry
and the index sweep work as before; what they remove becomes dead bytes.

**Snapshots.** Moving an entry changes neither its key, nor its value, nor its version, so
a snapshot in progress does not notice it: the walk finds the entry where it has been moved
to. Dropping an expired key is a change like any other, and the key is copied for the
snapshot first if the snapshot still needs it (it was live when the snapshot began).

**Memory limit.** `--max-memory` sets what the stored items may take up; every shard gets
an equal share, in whole segments. A shard's share covers the segments of its log, with
their dead and unused bytes, and the items too large for the log; one segment of it is
kept for the cleaner. The index (about 12 bytes per key) and the buffers of connections
are not counted. Without the option the limit is what an item reference can address.

**Out of memory.** A write that needs a new segment when there is none (the shard holds
what it may or can address, or the allocator refuses) first looks for room in the garbage:
while the cleaner has something to collect, the write runs it, a step at a time, until a
segment has been released, and tries again. The write that finds no segment for a new
head closes the full head, and the survivor segment as well if it has no room for the item
and at least 4096 bytes of it are dead or unused, so that the cleaner, which only takes
closed segments, can get at the dead entries in them; a segment that holds nothing but
expired items counts as something to reclaim. Only when there is nothing left to reclaim
does it fail, and then it changes nothing: `SET`, `INCR` and friends, and
`EXPIRE`/`PERSIST` when they have to add or drop the deadline field. The client gets
`-OOM`. Writes of the same size, deletes and reads go on working, and so does the cleaner,
whose room is reserved. Unless a policy says otherwise ([Eviction](#eviction)) nothing is
evicted: only deleting keys, or their expiry, makes room in a shard that is full of live
data. "Full" is exact up to what is not worth
cleaning: a write of an item the log stores is refused only when the shard holds all the
segments of its share but the cleaner's, and every one of them has less than 4096 bytes
(the largest item of the log, which a copy can lose at the end of a survivor segment) that
are dead or unused. Items that have expired count as live until a read or the sweep has
removed them, unless everything in their segment has expired. An item too large for the
log can also be refused while the two open segments are mostly dead or unwritten, since
its memory comes from the share next to them. A write that had to clean first takes as long
as the cleaning of one or more segments (about 1 MiB copied at most per segment); such
writes are what keeps a burst of overwrites from being refused while most of the log is
garbage.

**Loading above the limit.** A full shard has to start with its own snapshot, and what fitted
under the limit does not always fit under it when it is written again. Two things are
different. The cleaner fills the segment that is kept for it, so that more can be live than
writes alone could have stored. And a snapshot has the items in another order, which leaves
other ends of segments unused: items of 4000 and of 96 bytes that were written in turn fill
every segment to the last byte, and in the order of the index they do not. So while a snapshot
is loaded there are two rules instead of the limit:

1. The live bytes, with the items too large for the log, may be as many as the share. A shard
   within its limit never has more, since what is live is part of what is taken. So whatever a
   shard with this limit has held is accepted, with every policy and in any order, and nothing
   is evicted for it. What is larger is refused (or strings go for it, with a policy).
2. What the log takes may be more than the share by one segment and 1/255 of the share. This
   refuses nothing that the first rule accepts. While a snapshot is loaded nothing dies. A
   segment is closed when the next item does not fit, and that item has 4096 bytes at most, so
   the segment has at most 4095 bytes unused: full segments take at most 1/255 more than the
   live bytes in them (4095 / (1,048,576 − 4095)). An item too large for the log takes its
   size. What is left is the one segment that is being filled.

So a share of up to 255 MiB is exceeded by less than two segments, and a larger one by less than
one more for every 255 MiB. A number that is the same for every share would not do: with enough
segments their unused ends add up to more than any such number.

A shard above its limit is a full one. When its head is full it can open no other, and no
large item finds room, so writes are refused or evict, and reads, deletes and writes in place
go on. The
segment kept for the cleaner is in use, so the cleaner may open one beyond the limit to copy
to, one at a time, until the shard is back; that is the one segment that can come on top of the
bound above. If no segment has 4096 dead bytes, the cleaner has nothing to do and the thread
sleeps, above the limit, until something is deleted or expires. With a policy nothing is
evicted for the limit alone: that begins when something is written or removed, so a restart by
itself costs no key. Writes cannot break the first rule either, which is checked for every
append until the shard is back under its limit. So the next snapshot of such a shard loads as
well.

Shards of a node with `--peers` do not need this. They load their snapshots with the writes
that execute the log, which go beyond the limit if they have to
([Replication](#replication)), because every copy has to hold what the log says.

**Prior art.** The log follows three papers, each for a different part:

- Rumble, Kejriwal and Ousterhout, *Log-structured Memory for DRAM-based Storage*
  (FAST '14), on RAMCloud: memory as a log of fixed-size segments; liveness decided by
  whether the hash table points at the entry; a cleaner that works a few segments at a
  time and copies to survivor segments apart from the head; cost-benefit selection with
  the cost `u` (the data is in memory, so only the copy costs) and the age of the segment
  instead of the age of its objects; memory reserved so that the cleaner cannot deadlock;
  and the finding that the cost of cleaning rises steeply as utilisation approaches 100%
  (they recommend 80–90%), which is why the cleaner here tolerates a fifth of dead bytes.
  Not taken: tombstones, and two-level cleaning with seglets, both of which exist there
  for the copy of the log on disk; cleaner threads.
- Lim, Han, Andersen and Kaminsky, *MICA: A Holistic Approach to Fast In-Memory Key-Value
  Storage* (NSDI '14): one log per partition, owned by one core, and updating an item in
  place when the new one fits. MICA's circular log has no cleaner because in cache mode it
  makes room by evicting the oldest items, live or not, which a store cannot do; for its
  store mode MICA does not use a log but an allocator with segregated free lists.
- Chandramouli, Prasaad, Kossmann, Levandoski, Hunter and Barnett, *FASTER: A Concurrent
  Key-Value Store with In-Place Updates* (SIGMOD '18): the hybrid log updates records in
  place in the mutable region at its tail and copies only records of the read-only region,
  because an append-only log grows fast under update-heavy workloads. The read-only region
  exists there so that pages can be written to disk; this log is never written to disk, so
  every entry is mutable wherever it is, as long as its size stays the same.

### Eviction

*Status: Implemented.*

With `--max-memory` and a `--max-memory-policy` other than `noeviction`, a shard that is
full makes room by removing keys that are used little, instead of answering `-OOM`.
`noeviction` is the default, and with it nothing of this section runs: the only trace of it
is one predictable branch per read and write.

**In one paragraph.** Eviction is a clock over the order of the log, with a class on
probation. It is part of the cleaner: an *evicting walk* goes through a segment as a
cleaning one does, but copies only the items that have been used since a walk last saw
them, takes their mark of use off, and removes the others from the index. The mark is one
bit in the item header, so nothing is kept per key, and there is no list to maintain when a
key is read or written. Segments of new keys go first while they are 30% of the log or
more, so keys that are written once and never used pass through a part of the memory and do
not push out the rest.

**The mark of use.** It is bit 7 of the flags byte of the item. A read of the value (`GET`,
`MGET`, `INCR` and friends) sets it if it is not set, and a read of an item that has it
writes nothing: at most one byte is written between two visits of the clock, on the cache
line the read has just loaded. What counts as a use:

| Sets the mark | Does not |
|---|---|
| `GET`, `MGET`, the counters | `EXISTS`, `TTL`, `PTTL`, as in Redis |
| A write that finds the key: a new value, a new or removed deadline | A key that is new: it starts without the mark |
| `SET ... NX` on a key that exists, and so is refused | `SET ... XX` on a key that does not exist |

A write that replaces a value is a use, so the new version of a key carries the mark. The
mark is not part of a snapshot, and a cleaning walk copies it with the item.

**Which segment goes next.** Closed segments wait in two queues, in the order in which they
were closed: segments filled at the head hold new keys, survivor segments hold what a walk
has kept. While the first are at least 30% of the segments held, the oldest of them is the
victim, otherwise the oldest of the second. So what has been kept once stays for as long as
no other key is used: keys that are only written do not push it out. A segment is only taken if an eighth of it is
dead or may be evicted, or, when none has that much, 4096 bytes (with `volatile-clock` also
less, as long as the keys that may go are at least 2 MiB in all). Garbage comes before keys:
while the dead bytes are over the threshold of the cleaner (a fifth of the log), segments
are cleaned by benefit and cost as without a policy, and nothing is evicted. Below it a full
shard evicts instead of cleaning segments for the last of their garbage.

**What it is taken from, and what it is not.** A small queue for new keys in front of the
main one is the idea of S3-FIFO (Yang, Zhang, Qiu, Yue and Rashmi, *FIFO Queues are All You
Need for Cache Eviction*, SOSP 2023), and evicting while segments are merged that of
Segcache (Yang, Yue and Rashmi, NSDI 2021). S3-FIFO as published gives new keys 10% of the
memory and remembers the keys it evicted last in a third queue. That queue would cost memory
per evicted key; without it 10% was too little when the hot set moves, and 30% was the best
compromise. Segcache ranks the items of several segments by a counter of several bits.

**When, and how much at once.**

| | |
|---|---|
| Ahead, on the event loop | The cleaner step of an iteration (64 KiB of log) runs an evicting walk while the head could not open another segment. |
| Ahead, on a write | In the same state a write first walks 8 times the size of its item, at least 256 bytes and at most 32 KiB. That paces the writers to the walk. With `volatile-clock` it is twice what a walk has to look at on average to free as much as the item takes, and at most 1 MiB: with few keys that may go, every write pays its share instead of one write for thousands. |
| On demand | A write that finds no room all the same finishes the segment being walked, or walks one, sparing the items that carry the mark, and then one more of which it keeps nothing that may go. |

For an item the log stores, a write that finds no room therefore walks two segments at most
under `allkeys-clock`, plus what is held (below), which is copied. A larger item takes as many
segments, or large items, as it needs, and spares marked items in up to 17 of them. The last
step is the only one that evicts keys that carry the mark; `INFO` counts them as
`evicted_used_keys`.

**`-OOM` with a policy.** Before anything is evicted for a write, the shard works out
whether that can lead to room for it. What has to stay, which is the held keys and with
`volatile-clock` those without a time to live, is copied into as few segments as it fills.
Next to those a large item needs its own size, and a segment each for the head, for the
cleaner and for the copies. If that is more than the share, the write is refused and nothing
is evicted for it. So the largest value is 3 MiB smaller than the share; without a policy it is
2 MiB, but the next write that needs a segment would evict such a value again. An item that the
log stores is refused when everything that may go has gone; if that is less than 2 MiB, it can
go and still not be enough.

A write that replaces a large value does not need room for the old one, which may be evicted
for it, unless it goes on from it (`KEEPTTL`, `XX`). If the limit has room but the allocator
has no memory, the write is refused at once. And one write
should not look at more than 256 MiB of the log beyond its own size: a large value for which
that is not expected to be enough, going by the share of the shard that may go, is refused
with nothing evicted. That only happens with `volatile-clock`.

**`volatile-clock`** evicts only keys with a time to live, chosen the same way. Each segment
counts the live bytes of such items (4 bytes per segment). What a walk gives back is what
they take up in the segment, and the rest of it is copied. If keys with a time to live are
spread so thinly that no segment has 4096 bytes of them, and are less than 2 MiB in all, they
are left alone and a full shard answers `-OOM`: the whole log would have to be copied for the
room of a few thousand small keys. If no key has a time to live, it does so at once.

**Items over 4096 bytes** are not in a segment. The clock has a second hand over their
table, which turns as fast as the one over the log: after each segment it visits large items
worth the same share of the large bytes. A marked one loses its mark, and nothing is copied;
an unmarked one is freed. In a step of a walk a large item that goes counts with its size, as
it may have to be copied for a snapshot in progress.

**Keys that stay.** The engine keeps a table of the hashes of keys that are *held*. A walk
copies them whatever their mark. It pays one lookup by hash per item for that, however many
are held, and nothing while none is. Held are:

- the keys of which other threads have [copies](#hot-keys). The reads that the copies answer
  never reach the owner, so its most read keys would look unused to it, and a copy would
  outlive its key;
- the keys that an `MSET` or `MSETNX` has written so far, until its last pair is stored. If
  the pairs of a shard are not certain to fit into it next to what has to stay, and take
  more than the values they replace, the shard's part is answered with `-OOM` before anything
  is written or evicted for it;
- the key of the write that needs the room, so that `INCR`, `SET ... KEEPTTL` and `EXPIRE`
  do not evict what they are about to change;
- the keys that a command across shards names, from when the shard has accepted its part until
  the part has run ([Atomic across shards](#atomic-across-shards)). The room for its pairs is
  made before the shard accepts (`Engine::evict_until_free`): as many bytes as the pairs
  need on top of what is set aside already, and no more.

**Collections are not evicted.** A large [hash](#data-types) is many entries of the log, and
one of them must not go without the others, so a walk copies every entry of a collection,
small ones too, whatever the policy and however long ago it was used. Each segment counts the
bytes of such entries (4 bytes per segment), and the log their sum: a segment that holds
little else is passed over, and a write that could not fit next to the collections is refused
at once, without a walk. Writes to collections take their room from strings like any other
write. One that makes several entries asks for the room of all of them before the first, and
for no more than what the write [needs](#data-types) at most: bytes that were made free for
it beforehand are enough. What a removed one still takes up is released before a string is evicted. What is needed to
evict a hash as one key is under [Data types](#data-types).

**Snapshots.** Evicting a key is removing it: the key is serialized first if a snapshot in
progress still needs it, as for an expired key. The snapshot holds the keys that were live
when it began, evicted since or not, and its format is unchanged. A snapshot that does not
fit into the memory limit is loaded as far as it fits, by evicting while it loads (a line on
standard error says how many keys went); with `noeviction` the server does not start, as
before.

**Per shard.** Each shard has `--max-memory` divided by the number of threads, and evicts
when its own share is full, whatever room the others have. Keys are spread by hash, so their
number per shard is even, but their bytes need not be: with large values, or with hash tags
that put many keys on one shard, one shard evicts while the server as a whole is below its
limit. The nodes of a Redis Cluster behave the same way.

**With `--peers`** a policy that evicts is refused at startup, because every copy of a shard
has to hold the same keys. The store of a replicated shard also switches eviction off itself
when it begins to apply the writes of its log, so nothing evicts there whatever the options
say. `Engine::free_bytes`, the estimate by which such a node refuses writes, means what it
meant: what is free without removing a key. What eviction could free is
`Engine::evictable_bytes`.

**What it costs.** No memory per key. Per read with a policy: one test of a byte that is
already loaded and, the first time after a visit of the clock, one byte written. Per segment:
9 bytes and an entry of 16 bytes in a queue. Per write on a full shard: the walk above.

**Hit ratios, from a simulator.** `crates/storage/tests/eviction_sim.rs` replays traces
against a model of the log and of other policies. The traces are synthetic and seeded: two
million requests for 100,000 keys of one size, drawn from a Zipf distribution (in the traces
with new keys more are added). No trace of a real system has been replayed. A miss is
followed by a write of the key. *Exact LRU* is a simulated one that orders all keys by their
last use, not the sampled LRU of Redis. Hit ratio in percent, exact LRU / this policy, for a
cache of the given number of keys in a log of 64 segments:

| Trace | 1,000 keys | 3,000 keys | 10,000 keys | 30,000 keys |
|---|---|---|---|---|
| Zipf 0.6 | 5.2 / 11.6 | 11.4 / 18.9 | 25.3 / 32.3 | 49.9 / 53.4 |
| Zipf 0.8 | 20.1 / 29.3 | 30.6 / 39.3 | 46.8 / 53.5 | 67.8 / 70.6 |
| Zipf 1 | 50.2 / 57.6 | 61.2 / 67.0 | 73.7 / 77.4 | 85.8 / 87.0 |
| Zipf 1.2 | 79.2 / 82.6 | 85.9 / 88.1 | 91.7 / 92.9 | 95.9 / 96.1 |
| Zipf 1, with scans | 50.2 / 57.6 | 60.9 / 67.0 | 72.6 / 77.4 | 80.5 / 86.7 |
| Zipf 1, hot set moves in jumps | 50.1 / 55.7 | 60.8 / 63.1 | 72.8 / 73.0 | 84.6 / 84.1 |
| Zipf 1, hot set moves steadily | 49.5 / 51.0 | 60.1 / 60.9 | 72.5 / 72.6 | 84.5 / 84.0 |
| Zipf 0.8, hot set moves in jumps | 20.1 / 26.5 | 30.4 / 34.7 | 46.3 / 48.7 | 66.8 / 67.6 |
| Newest keys most popular, Zipf 1 | 43.6 / 48.2 | 54.2 / 58.0 | 66.2 / 68.6 | 77.4 / 78.3 |
| Newest keys most popular, Zipf 0.8 | 11.7 / 11.4 | 19.6 / 19.4 | 32.6 / 32.4 | 49.9 / 49.1 |
| Zipf 1, 10% writes | 50.2 / 55.4 | 61.1 / 65.0 | 73.7 / 75.7 | 85.7 / 85.3 |
| Zipf 1, 50% writes | 50.2 / 53.5 | 61.1 / 61.4 | 73.6 / 71.8 | 85.8 / 83.3 |

It is ahead of exact LRU where the popular keys stay the same, by most in small caches. It is
about level when the hot set moves or the newest keys are the popular ones, and behind in
some of those cells. With half of the requests being writes it is behind by about two points
in the larger caches: an overwrite of another size leaves garbage, which takes room from the
keys. Which of these a real workload resembles has to be measured there.

The same traces with room for 10,000 keys, against the alternatives (percentages: the share
of the log for new keys; "ghost": with a queue of the keys evicted last; "merge of 4": in the
manner of Segcache, with counters of 8 bits; S3-FIFO per item, as published):

| Trace | LRU, exact | FIFO | S3-FIFO | clock over the log | 10% | 20% | **30%** | 40% | 10%, ghost | merge of 4 |
|---|---|---|---|---|---|---|---|---|---|---|
| Zipf 0.6 | 25.3 | 22.9 | 34.5 | 25.5 | 34.4 | 33.5 | 32.3 | 31.1 | 31.9 | 25.4 |
| Zipf 0.8 | 46.8 | 42.8 | 55.6 | 47.3 | 55.6 | 54.7 | 53.5 | 52.3 | 53.5 | 47.7 |
| Zipf 1 | 73.7 | 70.1 | 78.8 | 74.1 | 78.7 | 78.2 | 77.4 | 76.6 | 77.6 | 73.8 |
| Zipf 1.2 | 91.7 | 90.0 | 93.3 | 91.9 | 93.2 | 93.1 | 92.9 | 92.6 | 93.0 | 91.5 |
| Zipf 1, with scans | 72.6 | 69.4 | 78.9 | 72.9 | 78.7 | 78.2 | 77.4 | 76.6 | 77.7 | 72.4 |
| Zipf 1, hot set moves in jumps | 72.8 | 69.7 | 73.4 | 72.9 | 68.1 | 71.4 | 73.0 | 73.5 | 74.7 | 71.8 |
| Zipf 1, hot set moves steadily | 72.5 | 69.5 | 72.9 | 72.6 | 66.6 | 70.7 | 72.6 | 73.1 | 74.4 | 70.3 |
| Zipf 0.8, hot set moves in jumps | 46.3 | 42.6 | 49.9 | 46.5 | 43.2 | 47.2 | 48.7 | 49.0 | 50.8 | 46.4 |
| Newest keys most popular, Zipf 1 | 66.2 | 64.9 | 68.5 | 67.0 | 69.4 | 69.1 | 68.6 | 68.2 | 68.9 | 66.5 |
| Newest keys most popular, Zipf 0.8 | 32.6 | 31.9 | 27.7 | 32.9 | 27.4 | 30.7 | 32.4 | 33.1 | 30.9 | 33.0 |
| Zipf 1, 10% writes | 73.7 | 70.0 | 78.7 | 72.8 | 76.5 | 76.2 | 75.7 | 75.4 | 76.0 | 73.1 |
| Zipf 1, 50% writes | 73.6 | 70.0 | 78.7 | 71.5 | 72.3 | 72.0 | 71.8 | 71.5 | 72.2 | 69.2 |

A shard with few segments has less of its share to work with, since two are being filled and
one is kept for the cleaner. The policy with room for 10,000 keys, in a log of 4 to 64
segments:

| Trace | LRU, exact | 4 segments | 8 | 16 | 32 | 64 |
|---|---|---|---|---|---|---|
| Zipf 1 | 73.7 | 68.7 | 73.1 | 76.1 | 77.0 | 77.4 |
| Zipf 1, with scans | 72.6 | 68.8 | 73.1 | 76.1 | 77.0 | 77.4 |
| Zipf 1, hot set moves in jumps | 72.8 | 64.3 | 70.3 | 71.8 | 72.6 | 73.0 |
| Zipf 1, 50% writes | 73.7 | 59.5 | 67.6 | 70.3 | 71.3 | 71.8 |

A test replays four such traces (the same popular keys, with scans, with a hot set that
moves, and with 50% writes; 0.33 and 0.66 million requests) against the engine itself, with 8
and 16 segments. Its hit ratio is within 0.1 points of the model's, and with 50% writes 0.7
and 1.2 points above it.

With 4 segments, and in some traces with 8, it is behind exact LRU. That is why a policy that
evicts needs at least 8 MiB per thread, and 32 MiB or more is better.

In all the traces above no key was evicted that carried the mark. That takes bursts of
writes of new keys with no read between them while everything in the cache is in use: in such
a trace up to 10% of the evictions were of marked keys with the steps of the event loop in
between, and up to 48% of the few evictions of a short burst without any; the hit ratio of
the keys in use stayed above 98%.

### Bytes per key

Memory per key follows from the layout:

```text
bytes per key = item size                                    (header + key + value)
              + slot size / index load factor               (9 bytes per slot)
              + amortised directory and the partly used head segment
              + dead bytes not yet cleaned                  (after a plain load, only the end
                                                             of each segment, where the next
                                                             item did not fit)
```

For a 16-byte key and a 32-byte value with a deadline the item is 64 bytes, and the total
is 76.14 bytes per key at 1M keys and 75.14 at 16M (between 74.56 and 76.14 at every 250K
in between); a test asserts that it stays under 78. An item costs its own size whatever
that is: 72 bytes for a 40-byte value, 132 for a 100-byte value.

What moves the result is the index load factor, and, under a workload that deletes or
rewrites, the dead bytes: up to a fifth of the log before the cleaner starts. Because
index segments grow in small steps and independently of each other, the cost per key does
not swing with the key count the way it does for a table that doubles.
`Engine::memory_usage` reports the bytes reserved by the log and the index, and
`Engine::log_stats` how much of the log is live and how much dead; a test loads the engine
at a range of key counts, computes bytes per key from that, and asserts the upper bound. It
measures the engine's own structures, not process memory.

### Not implemented yet

- Without a memory limit nothing slows writers down when they outrun the cleaner (Future).
- An item that shrinks or grows is appended, even by one byte (in-place updates within the
  space of the old entry: Future).
- Emptied segments shrink in place but are not merged, and the directory does not shrink
  (Planned). Freed index memory goes back to the allocator, not necessarily to the operating
  system.

### Later storage features

All Future:

- Storing very small values in the slot itself, avoiding the lookup in the log.
- Integer encoding for counters.
- A cleaner budget that follows the rate at which garbage is produced.
- Tiering cold values to SSD.

## Data types

*Status: hashes, sets, lists and sorted sets are Implemented (`crates/storage/src/collection`,
and `crates/shardcoredb/src/collections.rs` for the commands), without `--peers` only.*

A key holds a string or a collection. A collection is stored in the same log as the strings,
in one of two forms, and both forms use one encoding of their elements.

### The type of a key

The `flags` byte of an item has bits that strings never set. Three of them hold the type
(0 string, 1 hash, 2 list, 3 set, 4 sorted set; 7 marks a chunk, see below), one says that
the value is not the collection itself but the number of a split collection. A string item
is byte for byte what it was: no field is added, and a string command tests bits of a byte
it has already read. `GET` and the counters answer `WRONGTYPE` on a collection; `SET`, `DEL`,
`EXISTS`, the expiry commands, `TTL` and `PERSIST` act on the item whatever its type, as in
Redis, and `MGET` gives nil. The deadline of a collection is that of its item, so lazy
expiry, the sweep and the cleaner treat it like any key.

### Elements

Every collection is a sequence of *elements*, each a tag byte and its payload:

```text
0x00..0xDF   a byte string of that many bytes (0 to 223)
0xE0..0xE7   an integer of 1 to 8 bytes, little-endian two's complement, the shortest
             that holds it
0xE8         a score that is not such an integer, 8 bytes, a double, little-endian
0xF0, 0xF1   a byte string whose length follows in 2 or 4 bytes
```

A string that is the decimal form of a 64-bit integer exactly as `INCR` would print it is
stored as the integer, and is given back as that string. A hash is pairs of elements (field,
value), a set single elements, a list its elements in order, a sorted set pairs (member,
score). A field and a value of up to 223 bytes cost one byte each on top of their own:
2 bytes per field.

### Small collections: one packed item

A collection of up to 64 entries (fields of a hash, members of a set, elements of a list, members of a sorted set) and 1024 bytes of
elements is the value of its item:
the elements one after the other, nothing else. A read scans it. A change writes the item
anew, like a `SET` of a value of that size: in place when the size stays (a counter that
keeps its width, a value of the same length), otherwise appended, which leaves the old
version as garbage for the cleaner. That is why the form has a limit: the cost of a change
and the garbage it leaves grow with the whole collection, not with the field. At 1024 bytes
a change costs what a `SET` of a 1 KiB string costs, which the log and the cleaner are built
for; the item also stays far below the 4096 bytes over which an item leaves the log for a
heap block. Above the limit the cost would go on growing; the split form stops it there. A
collection of a single entry is packed whatever its size: there is nothing to divide.

When the elements get shorter, the item keeps its size and the end of it is marked unused, as
long as that is at most an eighth of it (or 16 bytes): a counter that loses a digit is
written in place and gets the digit back in place. If there is no memory for a shorter copy,
the item keeps the unused end whatever its length. So `HDEL`, `SREM`, `LPOP`, `RPOP` and `ZREM` never
need memory, and never fail.

### Large collections: chunks in the log

A collection over the limit is *split*: its elements are in several items of the log, the
*chunks*, each packed like a small collection. Three structures were compared for a hash of
many fields (field of 8 bytes, value of 16, bytes per field with everything counted):

| | Chunks in the log (chosen) | An item per field, an index per collection | A table of its own on the heap |
|---|---|---|---|
| Bytes per field | 27.4: the two elements, and 28 bytes per chunk of about 20 fields | 47: item header 8, collection number 4, index slot 11 | 60 to 100: one or two heap blocks per field and a slot |
| A change | One chunk written anew, about 512 bytes; in place if the size stays or changes by little | One item of about 36 bytes | Allocate and free |
| The cleaner | One comparison per chunk it meets: cheaper per byte than strings. A change that does move its chunk leaves about fifteen times the garbage of the second column | As for strings: a lookup per item of about 36 bytes | Nothing; the memory is the allocator's, outside the limit of the log and its bound on garbage |
| A snapshot | Walks the chunks; a change copies one chunk first (about 512 bytes instead of 60) | Walks the collection's index; a change copies one field | Needs versions of its own, or copies the collection at its first change |
| Deleting a million fields | The item goes at once; about 51,000 chunks are released in steps | A million items released in steps, each read first | A million blocks freed in steps |
| A read | The chunk follows from the hash; half of it is scanned (about 10 fields, one after the other in memory) | One probe and one item | One probe and one or two blocks |

The first is chosen for the memory: a large hash costs per field what a small one does,
where the others pay 20 to 70 bytes more. Its price is the write:
a change to a field of a large hash handles a chunk of about 512 bytes where the second
column handles one item, and when the chunk moves it leaves that much garbage, so that a
pipeline of such writes can reach the limit described under
[Log and cleaner](#log-and-cleaner) (garbage faster than the cleaner's step) sooner than
a pipeline of small `SET`s does. A field also shares its chunk with others: a small field
next to a value of many kilobytes pays for copying that value when it changes (values over
a size could get an item of their own later; the layout in memory can change without a new
snapshot format).

*Measured.* The bytes of a whole key, name included, for fields of 8 bytes, values of 16 and
keys of 16: the items, the slots of the index and what is outside the log, divided by the
number of hashes. Dead bytes and unused parts of segments are not in it, as for
[strings](#bytes-per-key).

| Fields | Bytes per hash | per field |
|---|---|---|
| 5 | 165 | 33.0 |
| 100 | 2,973 | 29.7 |
| 1,000 | 27,538 | 27.5 |
| 100,000 | 2,723,308 | 27.2 |

A hash is split from 65 fields on and then pays for the record and the table of its chunks,
about 280 bytes, which shows at 100 fields. Changes leave a chunk with up to an eighth
of unused space, which the table does not show: after five million changes of random fields to
values of 8 to 24 bytes, the log held 27.9 bytes per field. A set is stored the same way
without the values; its bytes per member have not been measured.

*The size of a chunk* was chosen by measurement: the storage engine alone, one thread, two
million fields in hashes of 1,000 or 100,000 fields, a cleaner's step after every 16
commands, each figure the median of five runs of a million commands on random fields (one
session on an Apple M1 Pro laptop, in the development container, with the other containers
paused). Time per command, and in brackets the bytes of garbage it leaves:

| Command | 1,000 fields: 512 | 1024 | 2048 | 100,000 fields: 512 | 1024 | 2048 |
|---|---|---|---|---|---|---|
| `HSET`, value of the same length | 443 ns (0) | 481 ns (0) | 524 ns (0) | 411 ns (0) | 453 ns (0) | 522 ns (0) |
| `HSET`, value of 8 to 24 bytes | 788 ns (54) | 991 ns (46) | 1,190 ns (67) | 747 ns (42) | 957 ns (47) | 1,271 ns (274) |
| `HSET` of a new field, then `HDEL` | 740 ns (295) | 1,166 ns (362) | 1,545 ns (438) | 1,006 ns (428) | 1,366 ns (492) | 1,866 ns (387) |
| `HINCRBY` by 1 | 709 ns (0) | 807 ns (0) | 815 ns (0) | 686 ns (0) | 831 ns (0) | 827 ns (0) |
| `HINCRBY` by up to 10^6 | 717 ns (3) | 818 ns (5) | 826 ns (5) | 694 ns (6) | 859 ns (24) | 848 ns (9) |
| `HGET` | 404 ns | 450 ns | 493 ns | 364 ns | 419 ns | 459 ns |

The garbage hardly depends on the size: most changes fit into the unused end of a chunk, and
a larger chunk has a larger one. The time does. Chunks of 1024 bytes would save 0.6 bytes per
field (26.6 instead of 27.2) and make these commands 9 to 58% slower, so a chunk aims at 512
bytes.

**A chunk** is an item whose type is 7 and whose key is 8 bytes: the number of its
collection and its number within it. Chunks are not in the index of keys, so `DBSIZE` and
the sweep do not see them. Each split collection has, outside the log, a small record
(type, number of elements, their bytes) and a *chunk table*: one reference per chunk number,
8 bytes. The item of the key holds only the number of the collection, so it does not change
when elements do.

**Liveness and the cleaner.** A chunk is live if and only if its collection's chunk table
points at it. The cleaner reads the two numbers from the entry, compares, copies a live
chunk to the survivor segment and sets the one reference. No key is hashed and no index
probed.

**Which chunk.** For hashes, sets and sorted sets the chunk is chosen by linear hashing (Litwin, *Linear
Hashing: A New Tool for File and Table Addressing*, VLDB '80): with `n` chunks and
`2^l <= n < 2^(l+1)`, an element with hash `h` is in chunk `h mod 2^(l+1)` if that is below
`n`, else in `h mod 2^l`. The chunk table is the directory; there is nothing to double.
When the elements exceed 512 bytes or 64 per chunk on average (an element counts for at
most 512 bytes, so that large values spread over chunks instead of forcing splits no one
gains from), chunk `n - 2^l` is divided between itself and a new chunk `n`: one chunk read,
two written, whatever the size of the collection. Below 192 bytes and 24 elements per chunk
the last chunk is merged back the same way. The small form is the case `n = 1` with the one
chunk kept in the item of the key; the conversion in either direction is one such step. A
command does at most two of these steps per element it adds or removes. A chunk without
elements keeps an item (of 16 bytes), so that every entry of the chunk table points at one,
and a split hash has at least two chunks.

**What bounds a chunk of a hash or a set.** The average is bounded by the rule above; a single chunk is bounded
by how evenly the hash spreads the fields. Linear hashing adds an unevenness of its own:
chunks that are not divided yet in the current round hold twice what the divided ones do. The
hash is SipHash with a random key, one for each collection, drawn when it is split, which no
command reveals, so a client cannot choose fields that fall into one chunk, however it chooses them,
and chance alone does not put more than a few times the average there. If fields do collide,
in all the bits that count, no number of chunks separates them, and nothing splits their
chunk: it grows with them. The hash stays correct then; a read of such a field scans, and a
change copies, all the fields that collide, and a chunk of more than 4096 bytes is a block of
the heap instead of an entry in the log. One test chooses fields that a hash without a secret
would put into one chunk and finds them spread; another gives all fields the same hash and
checks every operation on the one chunk they share. Large values are the other way a chunk
gets long: a chunk is never shorter than the longest pair in it. The elements of one chunk are
limited to 3 GiB; a write beyond that (several values of hundreds of megabytes that meet in
one chunk) is refused like one that finds no memory.

**Nothing takes long.**

| Event | Work |
|---|---|
| Growing, shrinking | One chunk divided or two merged per step, a bounded number of steps per element changed. A list: a chunk added or taken away at an end |
| Small to split and back | One step of the above. A list: its at most 1024 bytes and what is pushed are written as chunks, or its at most 512 bytes as one item |
| `DEL`, `SET` over it, expiry of a split collection | The item of the key is removed and the collection is marked as dying, at once. Its chunks are released by the cleaner's regular call, a bounded number per iteration; until then they count as live bytes. The cleaner drops a dying chunk it meets instead of copying it |
| Snapshot | Bounded steps over the chunk tables; see below |

**One command, all or nothing.** An `HSET` of several fields, an `SADD` or `ZADD` of several members, or a
push of several elements works out what it will append (the new packed item, or every chunk it changes, once each) and
asks the log for the room for all of it before it writes the first. What is there already
counts as such: an `SADD` of members the set has changes nothing, and makes no room for them.
If the room is not there it has changed nothing, and the answer is `-OOM`; a shard that has
garbage to clean first makes room for all of it, and tries again then. So many fields that the
chunks there are would get long (more than eight new ones for each) are written together with
the chunks they need, the whole collection anew. Otherwise the division of
chunks comes after the fields are stored; one that finds no room is left for a later change.

**Memory.** Chunks are items of the log, so they are under `--max-memory` like strings and
counted in `used_memory`, `log_live_bytes` and the rest without a change. The records and
chunk tables outside the log (about 2% of the chunks' bytes) are counted in `used_memory`
and, like the index, not in the limit.

**What eviction would need.** [Eviction](#eviction) leaves collections alone today. To evict
them it would treat a collection as one key, of any size, and need three things from the
store:

1. *The bytes of the whole collection, without a walk.* For a packed one they are the size of
   the item. For a split one they are the size of the item of the key plus the bytes of its
   chunks, a sum kept in the collection's record and brought up to date with every chunk
   written.
2. *One mark of use for the key.* It is in the flags of the item of the key, where a string
   has it, also for a split collection: every command finds that item first, whichever chunk
   it goes to then. Chunks carry no mark. A walk over the log passes over chunks, as it does
   today: their key is a number, not a name, and what decides about them is the item of their
   collection.
3. *Freeing in bounded steps.* Removing the key removes its item at once and lets the
   collection die, which is one step whatever its size; the chunks go a bounded number at a
   time, in the same call that runs the cleaner. Their bytes are reported as *dying*: memory
   that is on its way back. A policy counts them as freed already when it decides whether to
   evict another key, or it would evict many keys for the room that one large hash is about
   to give; and a write that waits for room goes on releasing them before it asks for another
   victim.

**In a transaction** every command on a collection can take part. Three things are there for it:

1. *Which keys a command writes.* Every command on a collection has one key, its first argument,
   and is found by it like `SET`; `HSET`, `HSETNX`, `HDEL`, `HINCRBY`, `SADD`, `SREM`, `LPUSH`,
   `RPUSH`, `LPOP`, `RPOP`, `ZADD`, `ZINCRBY` and `ZREM` say that they are writes (`CollectionCommand::is_read`).
2. *A bound on the memory of a write before it runs.* `Engine::hash_set_need`,
   `Engine::set_add_need`, `Engine::list_push_need` and `Engine::sorted_add_need` give it, in the unit of
   `Engine::set_need`: the new item of a packed collection, or the chunks it is split into;
   for a split hash or set the chunks its fields belong to, and
   what is added by divisions; for a split list the chunks the new elements fill; for a split
   sorted set the same as for a hash, and the leaves (see below) in which its members are and will
   be. The score an `INCR` arrives at is not known before it runs, so any leaf can be the one. Writes
   accepted together within what is free are stored, which a test checks against random
   collections in a nearly full log. That bound is for the collection as it is.
   For a transaction that writes to one collection several times,
   `Engine::hash_changes_need`, `Engine::set_changes_need`, `Engine::list_changes_need` and
   `Engine::sorted_changes_need` count all of its fields, members or elements once: what one write replaces is free for the
   next, so the collection takes what it grows by, and once more the part that is there twice
   while it is written. `HDEL`, `SREM`, `LPOP`, `RPOP` and `ZREM` need nothing.
3. *One place to notice a change*, for [`WATCH`](#watch). Every change of a key goes through
   one of four functions of the engine: `mark` (an item of a key was written, in place or
   anew, or its deadline changed), `remove` (the key is gone, also because it has expired),
   `sweep` (which removes expired keys by itself) and `begin_change` (a chunk of a split
   collection is about to change). Moving items, by the cleaner, goes through none of them.

**Lists** use the same chunks, in a sequence instead of by a hash. Only the two ends of a list
change, so its directory is an array that grows and shrinks at both ends, in pages of 16
slots: for each chunk the reference to its item and the running number of its first element,
16 bytes together. The running numbers of a list go on counting where elements were taken
away or added in front, so a push or a pop changes the slot of one chunk and no other. The
element at an index is found by a binary search over the slots and a scan of one chunk, and
`LRANGE` goes on from there, chunk after chunk. A tree with counts, which would allow changes
in the middle too, is not needed for the commands there are.

A chunk of a list holds up to 512 bytes of elements, whatever their number, or one element that
is longer. The chunk at an end is created with room for as many elements as fit if they are as
long as the last one pushed. A push writes into that room, a pop marks what it takes as unused
and the room can be used again: both change the item in place, and leave nothing for the
cleaner. When an element does not fit any more, it begins the next chunk, and the full one
is copied to its exact size if more than an eighth of it (and more than 16 bytes) is unused. A
pop that takes the last element of a chunk releases it. So a queue, pushed at one end and
popped at the other, leaves as garbage each chunk once, when it is empty. The bad case is a
list whose end lies exactly between two chunks, where a push and a pop take turns: each pair
writes and releases a chunk of about 512 bytes.

A split list is packed again when it has come down to 32 elements and 512 bytes, half of the
limits of the packed form, so that a list of about 64 elements does not change its form with
every push and pop. The packed form writes the item anew with every push, like an `HSET` of a new
field. The bytes per element and the speed of lists have not been measured.

**Sorted sets.** A packed one holds its members with their scores in no order; a command that asks
for the order sorts them, and there are 64 at most. A split one holds every member with its score
twice. Once in chunks chosen by the hash of the member, exactly as a hash holds fields with values:
there `ZSCORE` finds the score, and a write the old one. And once in the *leaves*, chunks of up to
512 bytes, or of one entry that is longer, which hold the entries in the order of the scores and,
where these are equal, of the members' bytes.

Which leaf has which entries says a B+ tree outside the log. It has up to 32 children below a
node, and for each of them the number of entries in it and its first score; on the level above the
leaves also the number of the leaf's chunk, 16 bytes together. A rank is found by adding up the
counts on the way down, and the entry with a given rank by subtracting them, so `ZRANK` and `ZRANGE`
by rank read one path through the tree and one leaf, and a range goes on from leaf to leaf. By score
the way down compares scores. The tree does not hold members: where leaves begin with the same
score, which one a member belongs to is found by looking at the first entry of some of them, by a
binary search.

A member that gets a score changes its chunk of the hash and one leaf, or two if it moves. Most
changes of a leaf write it anew, about 512 bytes, as for a hash. A leaf that would get too long is
divided; members that are added in the order of their scores fill one leaf after the other instead
of leaving each half empty. A leaf that has come down to a quarter is joined with its neighbour if
both fit into one. Long members do not make their neighbours expensive: an entry that does not fit
next to the others is a leaf of its own, and is not copied when something beside it changes. All
chunks a write needs, of both kinds, are had before the first is changed, so a `ZADD` is all or
nothing as well.

A skip list is not used because it is a node of several pointers per element, 30 bytes and more,
and its nodes would point at each other inside a log whose cleaner moves entries; a leaf is
referenced from one place, its slot in a chunk table.

A sorted set is packed again when a hash would be. The bytes per member
and the speed of sorted sets have not been measured.

### Snapshots of collections

A snapshot is still a stream of records, and a string record is unchanged, so a file of
the present format is a file of the new one and loads as before. A collection adds two
kinds of record, told apart by bits of the record's flags that were required to be zero:

- a *key record* of a collection: type, key, deadline, and the elements if the collection is
  small;
- a *part*: type, key and the elements of one chunk, to be added to that key.

The file keeps format number 1: the reading of string records and of everything around the
records does not change. A server from before this work refuses a file that holds a
collection ("a record has unknown flags"), and reads every file without one.

The key record of a split collection holds no elements but how many there are, how many parts
they come in, and the key of the hash that says which chunk a field is in (zeros for a list).
Each part begins with the number of its chunk, and a chunk without elements has a part as
well. So the loader writes every chunk once, as it was: loading stores no more bytes than the
collection had, and what fitted under a limit is loaded under it again
([Loading above the limit](#log-and-cleaner)). Hashing the fields anew instead would change
nearly every chunk with every part, for which there would have to be room twice.

The chunks of a list are numbered from the one at its front when the key record was written.
Parts can come in any order, also those of a list, since chunks at its ends are written out
early when they change. Room that a chunk of a list had for more elements is not part of the
file.

A sorted set has parts for the chunks of its hash and for its leaves, which are numbered from 2^31
on. The tree is not in the file: it follows from the leaves. When all parts are there the loader
sorts the leaves by their first entry and checks that all entries together are in order, and that
each is in the hash with the same score; as both hold the same number, neither has one the other
lacks.

The file decides about the layout then, so the loader takes nothing in it on trust. A chunk is
made when its part has been read, not when the key record claims it. Every field is hashed and
has to belong to the chunk it is in, and to be there once; every part has to come once, and
at the end the parts and the elements have to be as many as the key record says. Anything else
is refused.

The walk goes through the index of keys as before and then through the chunk tables, a
bounded number of chunks per step. The rule for changes is the one for keys: a chunk that
the walk has not reached and that was not written since the snapshot began is serialised
before it is changed, divided, merged or released, and every chunk written meanwhile carries
the snapshot's number and is left out. The key record of a collection is always written
before its first part. If the key record's deadline has passed, the parts are skipped with it.
Parts carry the key, so a snapshot loads with another number of threads as before.

A server with `--peers` stores no collections (the commands are refused there) and refuses
a file that holds one.

### Replies of large collections

`HGETALL`, `HKEYS`, `HVALS` and `SMEMBERS` build their reply in one piece, on the thread of the
shard: a hash of a million fields is a reply of tens of megabytes and a stall of that thread in
proportion, as in Redis. The size is known before (the number and bytes of the elements are
kept), so the buffer is reserved once, and a reply that would exceed
`--output-buffer-hard-limit` is answered with an error instead of being built and then costing
the client its connection. With the limit off there is no check. `HMGET` learns the size of its
reply only while it builds it, and stops at the limit; so do `LRANGE` of a part of a list and `ZRANGE` of a part of a sorted set.
`LPOP` and `RPOP` with a count cannot give back what they have taken, so if the reply may be
too long they measure it first, and take nothing if it is. A cursor over the chunk table is what
`HSCAN`, `SSCAN` and `ZSCAN` will use.

## TTL and expiry

*Status: Implemented.*

- **Coarse clock.** The event loop reads the clock once per iteration; every command in that
  iteration sees the same time.
- **Lazy expiry.** Every operation that finds an expired key frees it and behaves as if the
  key had not been there.
- **Sweep.** Keys that expire and are never asked for again are found by an incremental
  sweep on the event loop: at most once per millisecond a thread looks at 1024 slots of its
  shard's index, continuing where the previous step stopped, and frees the expired keys
  among them. A thread whose shard holds keys with a deadline gives its wait for completions
  a timeout, so the sweep also advances while the server is idle; a shard without such keys
  is not swept at all.
- **No extra structure per key.** No expiry dictionary, no timing wheel and no timer per
  key: the deadline lives in the item header, and only for keys that have one. The sweep
  just walks the index round and round.
- **Memory comes back.** Expired items become dead bytes in the log. A log segment whose
  last live item is gone goes back to the allocator at once, and the
  [cleaner](#log-and-cleaner) empties the segments that are left partly dead, starting with
  those in which everything has expired. On glibc the server sets the allocator's mmap
  threshold below the segment size, so a freed segment is unmapped and returned to the
  operating system instead of staying in the heap.

Cost to watch: the sweep has to read each item header to learn its deadline, which is a
cache miss per item. A possible mitigation is a per-segment "earliest deadline", so segments
with nothing due are skipped.

## Snapshot without fork

*Status: Implemented.*

```mermaid
sequenceDiagram
  participant W as Writes (commands)
  participant S as Shard segments
  participant SN as Snapshot walk
  participant F as Shard file (io_uring)
  Note over S,SN: Snapshot N starts, every segment counts as "not yet walked"
  loop Event-loop iterations, bounded work, paced
    SN->>S: next segment not yet walked
    S->>F: serialise its keys that do not carry N, mark walked
  end
  W->>S: change to a key in a segment not yet walked
  S->>F: serialise that key first, unless it carries N
  S-->>W: then apply the change, the item now carries N
  Note over F: blocks queued behind the write in flight
  Note over F: end marker with counts, fsync, rename
  Note over F: all shards done: manifest written, fsync, rename (the commit)
```

- **Per shard, a point-in-time image without `fork()`.** Every index segment carries the
  number of the last snapshot that walked it, in two bytes that used to be padding, and
  every item the number of the snapshot during which it was last written, in its reserved
  `version` field; nothing is added per key. The walk serialises a bounded number of index
  slots per event-loop iteration and leaves out the items that carry the snapshot's number.
  Before a set, a delete, an expiry change, the sweep or the cleaner changes or removes a key
  in a segment the walk has not reached, that key alone is serialised first. Moving entries
  (growth, splits, the cleaner) changes no key and needs nothing.
- **Across shards, not one instant.** The thread that receives `BGSAVE` or `SAVE` starts its
  own shard at once and sends the request to the other threads in the same ordered batches
  as its commands. So for commands received by that thread the snapshot holds exactly those
  that came before, on every shard; a command another thread received at about the same
  time may be in or out.
- **The disk stays out of the event loop.** A full buffer (1 MiB) is queued behind the write
  in flight instead of being waited for. The walk only goes on when no block is queued, so
  it advances at the speed of the disk, and in an iteration that served clients it may take
  no more than a fortieth of the time since the snapshot began; an idle thread walks as
  fast as the disk allows. A step is timed by the wall clock and charged with 5 ms at most,
  so that a thread that loses its processor in the middle of one is not made to wait forty
  times as long; and a thread whose walk is not due looks after 10 ms whether it is idle.
- **Bounded extra memory.** What a snapshot holds is the records waiting for the disk: the
  keys writes copied meanwhile, some 60 bytes per write for small keys, plus about two
  buffers. If a burst of writes makes the queued blocks exceed a 32nd of the store's
  memory (at least 8 MiB per thread), no thread takes another write from a client until the
  disk has caught up, so that such a burst is slowed down to the speed of the disk instead
  of memory growing. A connection is stopped in front of the write like one that does not
  read its replies: what it was owed is sent, the rest of its input waits in order, and
  reads and other connections go on. The threads learn of it from one counter they share,
  which is only read while a snapshot is being taken. What was already on its way between
  threads, or one command that changes megabytes of keys, can still add to the queue: a
  thread takes nothing from the others when it is at one and a half times the limit, and at
  twice the limit it waits in place for the disk, serving nothing meanwhile. Those two
  leave out the blocks of the walk, at most two at a time: each holds a whole index
  segment, which with large values is more than the limit, and reads must not wait for it.
- **No blocking file calls on the event loop.** Creating, writing, syncing, renaming and
  removing files are all io_uring requests on the shard's own ring. Every 8 MiB written, a
  `sync_file_range` request starts the writeback of the file, so that the final fsync does
  not have the whole file to write back at once (Redis's incremental fsync does the same).
- **Files.** One file per shard and a manifest. A shard file has a header (magic, format
  version, shard, shard count, hash seed, generation, checksum), blocks of whole records
  (key, value, optional deadline) with an XXH3 checksum each, and an end marker with the
  block and record counts. Files are written under a temporary name, synced and renamed;
  the rename of the manifest is the commit, after which the previous generation is removed.
  A server killed at any point leaves the previous snapshot loadable.
- **Startup.** Each thread loads its own shard's file. If the snapshot was written with a
  different number of threads, every file is read and every key is routed again. Keys whose
  deadline has passed are skipped. A truncated or damaged file, an unknown version or a
  missing file is a startup error; nothing is loaded partially.

Known costs: a walk step serialises up to one index segment (about 3,500 keys) in one
iteration, which delays the requests of that iteration; under load a snapshot takes about
forty times the CPU time of its walk; and a burst of writes beyond the backlog limit waits
for the disk. Earlier versions let the thread wait in place at that limit, in the middle of
an iteration that could hold 16 MiB of requests, so that no client of the thread got a reply
until the disk had taken what they copied: 10 to 20 seconds on a disk that takes 1 MiB per
second. Before that they serialised a whole index segment ahead of the first change to it,
and a thread whose 1 MiB buffer was full waited for the disk: on a laptop VM at 10 million
keys that stopped the server for most of a second or two.

## Replication

*Status: Implemented, behind the cargo feature `replication` (off by default). The members
are changed one node at a time, with the `MEMBER` commands.*

A server started with `--peers` is one node of a cluster, and the shared-nothing layout
carries over to it: **every shard is replicated on its own**, by a Raft group with one
member per node, and the thread that owns shard `i` is the only one that touches the
shard's member, its log files and its connections to thread `i` of the other nodes. How
to run a cluster and what it guarantees is in [Replication](replication.md).

```mermaid
flowchart LR
  C([Client]) -->|"commands"| L
  subgraph N1["Node 1 (leader node)"]
    direction TB
    L["Thread 0<br/>dispatcher"] --> M0["Member of shard 0"]
    M0 --> W0[("wal + snapshot<br/>shard-0/")]
    M0 --> S0[("Shard 0")]
    L1["Thread 1"] --> M1["Member of shard 1"]
    M1 --> W1[("shard-1/")]
  end
  subgraph N2["Node 2"]
    direction TB
    F0["Thread 0<br/>member of shard 0"]
    F1["Thread 1<br/>member of shard 1"]
  end
  subgraph N3["Node 3"]
    direction TB
    G0["Thread 0<br/>member of shard 0"]
    G1["Thread 1<br/>member of shard 1"]
  end
  M0 <-->|"peer port + 0"| F0
  M0 <-->|"peer port + 0"| G0
  M1 <-->|"peer port + 1"| F1
  M1 <-->|"peer port + 1"| G1
```

- **A member that does no I/O.** The consensus protocol is the `raft` crate of TiKV
  (raft-rs), wrapped per shard by `crates/replication` (`shard.rs`): a state machine that
  is told what happened (a request arrived, bytes of another node arrived, the log file
  was written or synced, a tick passed) and says what follows (bytes for the log, frames
  for other nodes, writes to execute, reads that may run, refusals). It reads no clock and
  opens no file, which is what lets a [simulation](testing.md#simulation-of-a-replicated-shard)
  run a whole group in one thread on simulated disks and networks.
- **The loop drives it.** Each iteration of a replicated thread's event loop reports the
  completions of the log file to the member, ticks it from a monotonic clock, feeds it
  what arrived from other nodes and from clients, and then asks it once what follows. The
  bytes for the log go out as one write and at most one sync per iteration, on the
  thread's own io_uring; what further iterations want written while that write is in the
  kernel goes out together when it completes, which is all the group commit there is. A
  write is therefore answered at the earliest in the iteration after the one that took it.
  A thread that is late gives at most one tick per iteration and none before it has looked
  at what arrived, so the time a thread was kept from running is not taken for silence of
  the other nodes: a leader does not give up its place, and a follower does not ask for
  votes, because of a pause of its own.
- **Commands wait in reply slots.** A command on a key is not executed when it arrives:
  its reply slot stays open, exactly as for a command another thread executes, until the
  member says it may run. A write is logged as the request the client sent (the part of a
  multi-key command for one shard is turned back into a request of its own), and every
  node executes those bytes. A read is never logged: it is parked until the member has
  confirmed with a majority that it still leads (the read index of Raft) and the writes
  taken before it have been executed.
- **One leader node.** Every group elects on its own, which would leave the leaders of the
  shards on different nodes and a client looking for the right node per key. A policy
  brings them together: the group of shard 0 is the anchor, a member that leads another
  shard hands it to the node that leads the anchor, and the anchor's node asks for the
  shards that have no leader. The other shards wait longer before they elect (25 to 49
  ticks against 10 to 19), so that after a failure the anchor's new leader has taken them
  before their own timers split them at random. The policy only asks for what any member
  may ask for, so a wrong picture costs time, not correctness. The threads of a node see
  each other's shards through one small structure of atomics, the only state they share.
- **The same on every node.** The copies of a shard must end up identical, so nothing that
  changes a store depends on the node: a write runs at the time its log entry carries,
  the expiry sweep and the log cleaner go by the time the log has been executed up to (a
  leader moves it with an entry of its own on an idle shard), and reads remove nothing.
  The memory limit is enforced before a write is logged, on the leader, with a
  reservation for the writes on their way; what is in the log is stored by every node
  whatever its limit says.
- **Log files and snapshots.** The log of a shard is a sequence of files with chained
  checksums and sync marks, which tell the torn end of an interrupted write from damage
  in a part that had been synced ([testing](testing.md#flipped-bits-in-a-log-file)). Each
  shard writes a snapshot of its own with the [fork-less snapshot](#snapshot-without-fork)
  when its log file is full, and then cuts the log. A replicated thread never waits for
  the disk during a snapshot; it stops executing its log instead. A node that is too far
  behind for the leader's log is sent the snapshot file in pieces over the peer
  connection.
- **One process per data directory, and no write of a dead one.** A node holds a `flock`
  on the file `LOCK` of its data directory, taken with an ordinary call outside the
  ring, and the kernel releases it when the last thread of the process has gone. The
  files of a shard are written through the ring of its thread, and the kernel takes a
  ring apart only after its process is gone, so the question is whether a write that a
  killed server had submitted can reach a file after the next server has opened it. It
  cannot, because the writes are **buffered**: a buffered write or sync that the ring
  could not finish at once is carried out by a thread of the process (io-wq), and a
  process that ends waits for those threads, finishing what runs and cancelling what
  has not begun, before it closes its descriptors and before it can be waited for. The
  lock is held until then. What outlives the process in the ring are requests that wait
  for an event, such as the accept on a listening socket, which is why a port can still
  be in use for a moment after its server has ended.
  This was read in the source of Linux 6.4 and tried there: a server killed under
  writes, its directory compared with itself a second later, 900 times, with and
  without replication, never differed. **A write with `O_DIRECT` is another matter**: it
  is under way below the file system when the process ends and can complete afterwards.
  Whoever brings in direct I/O for these files has to answer the question again.
- **Peer transport.** Thread `i` listens on the node's peer port plus `i`; of two nodes
  the one with the lower id connects. A connection starts with a handshake (cluster id,
  number of threads, shard layout, snapshot format) and then carries length-prefixed,
  checksummed frames. A frame for a node that is not connected is dropped, and the
  protocol sends again what matters. A connection takes 8 MiB of output that is not sent
  yet, and drops what would go beyond it, so a leader has at most 6 MiB of entries of a
  shard, and one message more, on their way to a follower. A message has up to 1 MiB, or
  one entry that is longer, and is always sent when nothing else is on its way. What is on
  its way is the part of the log between what the follower has acknowledged and what it
  was sent; the log is not read for more until an acknowledgement makes room. Entries that
  were dropped, or whose connection was lost, no longer count and are sent again.
  Heartbeats, votes and the pieces of a snapshot, of which one at a time is sent, are
  outside the limit.

Where the code is: `crates/replication` (the member, the log format, the policy, the
simulation), and in the server `worker/replicated.rs` (the loop), `dispatch/replicated.rs`
(commands, time and memory rules), `walfile.rs` (log files through io_uring), `peer.rs`
(connections), `persist/replicated.rs` and `worker/replicated/transfer.rs` (snapshots and
their transfer), `cluster.rs` (options, `node.meta`, `INFO replication`),
`dispatch/replicated/members.rs` (the `MEMBER` commands).

Not there: reads served by followers, hot keys on a replicated node,
`--wal-sync interval`, and any run on more than one machine.

## Observability and operations

*Status: Planned and Future.*

Today the server takes its options from the command line (see
[Server options](configuration.md)). `INFO` reports totals over all shards. `DEBUG CORE` and
`DEBUG SHARD key` report which thread serves a connection and which shard owns a key.

| Feature | Detail | Status |
|---|---|---|
| `INFO`, `DBSIZE` | Totals over all shards: server description and uptime, connected clients, clients paused for output, connections closed for output overflow, memory by the engine's own accounting and the memory limit, live and dead bytes and segments of the item log (the dead bytes also by where they are: in closed segments, at the unused ends of closed segments, in open segments), what the log cleaner has done (segments cleaned, items and bytes copied, expired keys dropped), snapshot state (in progress, last result and duration, keys in the last snapshot, writes held back and waits for the disk), number of keys and of keys with a time limit | Implemented |
| `INFO`, per core | Operations, connections, share of requests that hop cores, ring depth and ring-full events, log utilisation and cleaner activity, index load factor, expired and swept keys | Planned |
| Configuration | Threads, port, bind address, snapshot path and schedule, maximum clients; a configuration file; `CONFIG GET` (threads, port, bind address, snapshot directory and output buffer limits are command-line flags today) | Planned |
| Prometheus endpoint | The same counters over HTTP on a separate port | Future |
| `SLOWLOG`, latency histograms | Per-core histograms merged on read | Future |
| Security | `AUTH` and ACLs, TLS | Future |
| Packaging | Static Linux binaries (x86_64, aarch64), container image, systemd unit | Future |

## Design notes and open questions

| Topic | Question or risk | Current thinking |
|---|---|---|
| Cross-core hop cost | With N cores, about (N−1)/N of requests hop to another core; the cost per hop could cancel the gain from more cores | Batching per loop iteration; `docker/dev/hop-cost.sh` measures local against remote requests (see [`docker/dev/`](../docker/dev/README.md)) |
| Reply ordering | Out-of-order or lost replies under pipelining and disconnects | Model-based ordering test over many seeds and thread counts |
| Bytes per key | The index load factor varies as segments grow and split, so memory per key varies with the number of keys | Segments grow in small steps; the test checks a range of key counts, not a single figure |
| Sweeper CPU | Reading item headers to find expired keys costs cache misses | Per-segment earliest-deadline summary; budget per tick |
| Snapshot tail latency | Copy-on-write of a whole segment stalled the write that triggered it, and a thread that filled its snapshot buffer waited for the disk | Measured on a laptop VM at 10M keys under a mixed load ([benchmarks](benchmarks.md#the-cost-of-a-snapshot-under-load)): the snapshot took about 2 s and the server answered 86% to 94% fewer requests in its worst second, with 89 to 458 waits for the disk; memory rose by 0.7%. **Changed since:** a change copies one key, blocks are queued instead of waited for, and the walk is paced to a fortieth of a busy thread ([Snapshot without fork](#snapshot-without-fork)); to be measured again. A write burst beyond the backlog limit holds back writes, no longer the thread |
| Snapshot consistency | A snapshot is exact per shard but not one instant across shards | Accepted for now, in exchange for never pausing all threads |
| Wake-up policy | **Open.** Threads block by default and can poll first (`--spin-us`). Polling burns CPU while results are outstanding; blocking adds latency | Default for `--spin-us` to be decided with measurements on real hardware |
| Output backpressure | The hard limit closes a connection at once, even one whose client is reading, when a single reply or a burst of large results from other threads exceeds it | **Open.** Alternatives: no hard limit by default, or closing only after a grace period over the limit |
| io_uring in containers | Ring setup has been seen to fail with `ENOMEM` in a Docker Desktop VM (cause not established); recent Docker releases block io_uring in the default seccomp profile | Fallback to smaller queues with a warning; `--exact-queue-size` makes it an error; `docker/dev` runs with seccomp unconfined |
| Differences from Redis | Stricter parsing, missing options | The differential test covers the supported commands; document every intentional difference |
| Log cleaning | The cleaner's step per loop iteration is fixed, so writers can outrun it; and a step, like a sweep step, reads items that are probably not in the cache | **Open.** Under a memory limit a write that finds the shard full cleans on demand, so a burst is paced instead of refused; a soak test holds the server to that. Without a limit the log still grows during a burst. A budget that follows the garbage produced is the next step if it shows up in measurements |
| Durability expectations | Users may expect no data loss, or `SAVE` to block as in Redis | Snapshots on request only, stated clearly; automatic snapshots are planned. A write-ahead log exists only as part of [replication](#replication), behind its feature |
