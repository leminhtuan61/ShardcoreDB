# OverkillDB

OverkillDB is an in-memory key-value store written in Rust. It uses a shared-nothing,
thread-per-core architecture and speaks a subset of the Redis protocol (RESP), so existing
Redis clients can talk to it.

Preliminary benchmark numbers from a laptop VM, with their caveats, are under
[Benchmarks](#preliminary-results-2026-12-21).

- [Status](#status)
- [Running the server](#running-the-server)
- [Supported commands](#supported-commands)
- [Snapshots](#snapshots)
- [Usage patterns](#usage-patterns)
- [Limitations](#limitations)
- [Architecture](#architecture)
- [Roadmap](#roadmap)
- [Design notes and open questions](#design-notes-and-open-questions)
- [Building and testing](#building-and-testing)
- [Benchmarks](#benchmarks)

## Status

**Early development — not ready for production.** There is no released version; interfaces,
the on-disk format and the command set can all change.

What works today:

- A multi-threaded server: one thread per core, each with its own io_uring event loop,
  listening socket and shard of the keys. It answers the commands listed
  [below](#supported-commands).
- [Snapshots](#snapshots) to disk, taken without `fork` while the server keeps serving, and
  loaded again at startup. Without a snapshot directory the data lives in memory only and is
  lost when the server stops; with one, writes made after the last snapshot are.
- The storage engine described under [Architecture](#architecture); every shard of the
  server is one instance of it.
- The benchmark harness in [`bench/`](bench/README.md), which measures Redis, Valkey and
  Dragonfly under identical conditions.

Not there yet: automatic snapshots, a write-ahead log, and every command not listed.

Status labels used throughout this document:

| Label | Meaning |
|---|---|
| **Implemented** | In the code on `main` |
| **In progress** | Being built; not on `main` yet, or only partly |
| **Planned** | Designed for the first release; not started |
| **Future** | A direction after the first release; no commitment |

| Component | Status | Where |
|---|---|---|
| RESP2 request parser, reply encoder, fuzz targets | Implemented | [`crates/resp`](crates/resp/README.md) |
| io_uring server: `PING`, `GET`, `MGET`, `SET` with options, `DEL`, handshake commands | Implemented | [`crates/overkilldb`](crates/overkilldb) |
| Multi-core: thread pinning, `SO_REUSEPORT`, cross-core rings, reply slots, `MGET` and `DEL` across shards | Implemented | [`crates/overkilldb`](crates/overkilldb), [`crates/spsc`](crates/spsc) |
| Per-shard storage interface (`ShardStore`) and the hash-map reference implementation (`HashMapStore`) | Implemented | [`crates/storage`](crates/storage) |
| Storage engine (`Engine`): slab allocator and segmented Swiss-table index, lazy expiry | Implemented | [`crates/storage`](crates/storage) |
| Expiry and counter commands; incremental expiry sweep on the event loop; empty slab pages returned to the operating system | Implemented | [`crates/overkilldb`](crates/overkilldb), [`crates/storage`](crates/storage) |
| Differential test against Redis | Implemented | [`docker/dev/redis-diff.sh`](docker/dev/README.md) |
| Benchmark harness for Redis-compatible servers | Implemented | [`bench/`](bench/README.md) |
| Linux development container | Implemented | [`docker/dev/`](docker/dev/README.md) |
| Slab compaction, merging emptied index segments | Planned | — |
| Snapshots without `fork` (`BGSAVE`, `SAVE`, `LASTSAVE`) and loading at startup; `DBSIZE`, `INFO` | Implemented | [`crates/overkilldb`](crates/overkilldb), [`crates/storage`](crates/storage) |
| Output buffer limits per connection: pausing clients that do not read, closing them at a hard limit | Implemented | [`crates/overkilldb`](crates/overkilldb) |
| Automatic snapshots, configuration file, graceful shutdown | Planned | — |
| Write-ahead log, replication, cluster mode, eviction, more data types, transactions, RESP3, TLS and ACLs, tiering | Future | — |

## Running the server

The server needs Linux with kernel 6.0 or later.

```sh
cargo run --release -p overkilldb -- --port 6379
redis-cli -p 6379 set greeting hello
redis-cli -p 6379 get greeting
```

The server listens on `127.0.0.1` unless `--bind` says otherwise; there is no
authentication, so do not expose it to an untrusted network.

By default the server starts one thread per available core and pins each to a core.
`--threads N` sets the number of threads, which is also the number of shards; `--no-pin`
leaves the threads unpinned. `SIGINT` or `SIGTERM` stops the server.

| Option | Meaning |
|---|---|
| `--bind ADDR`, `--port PORT` | Address and port to listen on (default `127.0.0.1`, `6379`; port `0` picks a free port) |
| `--threads N` | Number of threads, each owning one shard (default: one per available core) |
| `--no-pin` | Do not pin threads to cores |
| `--snapshot-dir DIR` | Directory for [snapshots](#snapshots): `BGSAVE` and `SAVE` write there, and the server loads from there when it starts (default: none, no snapshots) |
| `--recv-buffers N`, `--recv-buffer-size BYTES` | Receive buffers per thread (default 1024 × 16 KiB) |
| `--ring-capacity N` | Capacity, in batches, of the ring between each pair of threads (default 64) |
| `--spin-us MICROS` | How long a thread waiting for results from other threads polls before it sleeps (default 0) |
| `--output-buffer-limit BYTES` | Replies a connection may have waiting to be read by its client before the server stops taking requests from it; it resumes at half of this (default 1048576; 0 disables) |
| `--output-buffer-hard-limit BYTES` | Replies waiting to be read above which a connection is closed (default 67108864; 0 disables; must not be below `--output-buffer-limit`). A single reply larger than this cannot be delivered |
| `--exact-queue-size` | Fail to start instead of running with smaller io_uring queues when the kernel cannot allocate the preferred size; use it when measuring |

`overkilldb --help` prints the same list.

On macOS, or any host without a recent Linux kernel, run it in the development container
(Docker required; see [`docker/dev/`](docker/dev/README.md)):

```sh
PUBLISH=6379 docker/dev/run.sh cargo run --release -p overkilldb -- --bind 0.0.0.0
redis-cli -p 6379 ping        # from the host
```

## Supported commands

The server speaks RESP2. Requests can be pipelined; replies come back in request order.

| Command | Notes |
|---|---|
| `PING [message]` | |
| `GET key` | |
| `MGET key [key ...]` | Keys on several shards are read by their owning threads and gathered into one reply. |
| `SET key value [NX \| XX] [EX seconds \| PX milliseconds \| EXAT unix-seconds \| PXAT unix-milliseconds \| KEEPTTL]` | `GET` and the `IFEQ` family are not supported and are answered with a syntax error. |
| `SETEX key seconds value`, `PSETEX key milliseconds value` | |
| `DEL key [key ...]` | Keys on several shards are deleted by their owning threads; the reply is the total. |
| `EXISTS key [key ...]` | Split per key across shards like `MGET`; a key mentioned twice is counted twice. |
| `EXPIRE key seconds`, `PEXPIRE key milliseconds`, `EXPIREAT key unix-seconds`, `PEXPIREAT key unix-milliseconds`, each with `[NX \| XX \| GT \| LT]` | |
| `TTL key`, `PTTL key` | |
| `PERSIST key` | |
| `INCR key`, `INCRBY key increment`, `DECR key`, `DECRBY key decrement` | 64-bit signed integers. The key keeps its time limit. |
| `DBSIZE` | Keys on all shards, added up. Can include expired keys that have not been removed yet. |
| `INFO [section ...]` | Sections `Server`, `Clients`, `Memory`, `Persistence`, `Stats` and `Keyspace`, added up over all shards. `redis_version` is reported for clients that choose their commands by it. |
| `BGSAVE`, `SAVE`, `LASTSAVE` | See [Snapshots](#snapshots). They need `--snapshot-dir`; without it `BGSAVE` and `SAVE` are answered with an error. |

Replies, error messages and corner cases follow Redis; a
[differential test](#building-and-testing) compares them reply by reply.

An expired key is treated as missing and is removed when it is next touched; keys that
nobody touches again are removed by a background sweep on each thread. The server reads its
clock once per event-loop iteration, so expiry is accurate to about a millisecond under load.

A few commands exist only so that clients can connect without errors:

| Command | Behaviour |
|---|---|
| `HELLO [2]` | Returns the server description. `HELLO 3` is refused with `NOPROTO`: RESP3 is not implemented, and clients fall back to RESP2. `AUTH` is not supported. |
| `COMMAND`, `COMMAND DOCS`, `COMMAND INFO`, `COMMAND COUNT` | Return an empty list (or `0`): no command metadata is published. |
| `CLIENT SETINFO`, `CLIENT SETNAME` | Accepted and ignored. |

Diagnostics:

| Command | Behaviour |
|---|---|
| `DEBUG CORE`, `DEBUG SHARD key` | The number of the thread serving the connection, and of the shard (thread) that owns `key`. |

Everything else is answered with an `unknown command` error.

## Snapshots

Start the server with `--snapshot-dir <DIR>` to keep the data set on disk. `BGSAVE` starts a
snapshot and answers at once; `SAVE` answers when the snapshot is complete. `LASTSAVE` gives
the Unix time at which the last successful snapshot was started (the start of the server if
there has been none). At startup the server loads the snapshot it finds in the directory.
There is no automatic save: run `BGSAVE` when you want one. Only one snapshot runs at a time.

```sh
cargo run --release -p overkilldb -- --snapshot-dir /var/lib/overkilldb
redis-cli bgsave
redis-cli info persistence
```

A snapshot is taken without `fork`. Each thread writes its own shard through io_uring while
it keeps serving commands, and writes a part of its index out ahead of its turn only when a
command is about to change it. The extra memory is a few buffers, not a copy of the data.

**What a snapshot contains.** Each shard is saved exactly as it was when its thread started
the snapshot. Shards do not start at one common instant: commands sent on the connection
that issued `BGSAVE` are in the snapshot if and only if they came before it; commands from
other connections at about the same time may or may not be, and a multi-key command from
another connection can be in for one shard and out for another. Keys that had already
expired when the snapshot started are not written.

**Files.** A snapshot is one file per thread plus `snapshot.manifest`. A new snapshot
replaces the old one atomically, so a crash while saving leaves the previous snapshot in
place. Files carry checksums; the server refuses to start on a damaged or incomplete
snapshot rather than load part of it, and names the file in the error. A snapshot can be
loaded by a server with a different `--threads`. The format is OverkillDB's own, not RDB.

Differences from Redis and other limits are listed under [Limitations](#limitations); the
design is under [Architecture](#architecture).

## Usage patterns

Three common ways to use a store like this, and what each needs.

**Idempotency key** — remember that a request was already handled:

```text
SET idem:{request_id} {response_ref} NX PX 86400000
-> OK        first time: process the request
-> (nil)     duplicate: GET idem:{request_id}
```

Needs `SET NX PX` and `GET` (both Implemented).

**Fixed-window rate limit** — count events per window:

```text
INCR rl:{user}:{window}
PEXPIRE rl:{user}:{window} 1000 NX
-> count > limit: reject
```

Needs `INCR` and `PEXPIRE ... NX` (both Implemented).

**Short lock** — hold something for a bounded time:

```text
SET lock:{resource} {token} NX PX 250
... work ...
DEL lock:{resource}
```

`SET NX PX` and `DEL` are Implemented. Releasing a lock safely (delete only if the token still
matches) needs a compare-and-delete command, which is Future.

Data is durable only up to the last [snapshot](#snapshots), and snapshots are taken only on
request. Do not use OverkillDB as a system of record.

## Limitations

Out of scope for the first release:

- `MULTI`/`EXEC`, Lua scripting, replication, cluster mode, eviction.
- Atomic multi-key operations across shards: `MGET`, multi-key `DEL` and multi-key `EXISTS`
  are split per shard and are **not atomic across shards**. Another client can see some keys of a `DEL` gone and
  others still present, and an `MGET` can return values from different moments.
- Data types other than strings.
- RESP3.
- Durability beyond point-in-time snapshots (no append-only file or write-ahead log).
- Authentication and TLS.

Current limitations of the code on `main`:

- Replies on one connection are always in request order, and the commands one connection
  sends for one key take effect in the order it sent them. There is no ordering between
  shards.
- The key-to-shard hash is seeded, so a client cannot compute a key's shard with plain xxh3;
  `DEBUG SHARD key` reports it.
- Without `--snapshot-dir` nothing is written to disk. With it, writes made after the last
  snapshot are lost when the server stops: there is no automatic save, no append-only log
  and no replication.
- `SAVE` does not block other clients, unlike in Redis: it only delays its own reply until
  the snapshot is complete.
- A snapshot is not one instant across shards (see [Snapshots](#snapshots)).
- Under heavy writes during a snapshot a thread waits for the disk once its snapshot
  buffer is full, and serves nothing from its shard or its connections while it waits.
  `INFO` counts these waits.
- `DBSIZE` can count expired keys that have not been removed yet.
- `SET ... GET` and the `IFEQ` family of `SET` options are not supported.
- A slab page is returned to the operating system only when it is completely empty; nothing
  is compacted, so a page with one live item stays allocated until items of the same size
  class fill it again.
- A single reply larger than `--output-buffer-hard-limit` (64 MiB by default) closes the
  connection; raise the limit to read values or `MGET` results of that size.
- The size of a result produced by another thread is only known when it arrives, so a
  connection that switches from small to large values within one pipeline can exceed the
  output buffer limit by the results then outstanding (at most 1024).
- There are no idle timeouts: a paused connection whose client never reads stays open,
  holding at most its pending output.
- Shutdown is not graceful: on `SIGINT`/`SIGTERM` requests in progress are abandoned and
  connections are closed.
- If the kernel cannot allocate io_uring queues of the preferred size, the server starts with
  smaller ones and prints a warning. This changes batching, so use `--exact-queue-size` for
  measurements.
- At most 256 threads.

## Architecture

This section describes the **target design**. Parts of it are not built yet; every component
carries a status label, and designs that are still proposals are marked as planned designs.

### Overview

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
    D0 --> S0[("Shard 0<br/>slab + segmented index")]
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
  locks or atomics.
- **Thread-per-core.** No async runtime: one hand-written event loop per core over the
  `io-uring` crate.
- **Message passing.** Cross-shard work moves as batched messages over lock-free SPSC rings
  (N×(N−1) rings for N cores).
- **Linux only.** io_uring, kernel 6.0 or later. On other systems the workspace still builds
  and the portable tests run; the binary only reports that it needs Linux.

Everything in the diagram is on `main`.

### Request lifecycle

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

### Components

<details>
<summary><b>Network I/O (io_uring)</b> — Implemented; graceful shutdown Planned</summary>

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
| `IORING_SETUP_SINGLE_ISSUER` (with cooperative task running) | Kernel fast path for a single submitting thread | Implemented |
| Smaller queues when ring setup fails with `ENOMEM` | The server starts with halved queue sizes instead of failing and prints a warning naming the size it got; `--exact-queue-size` makes it a startup error | Implemented |
| Thread pinning and one `SO_REUSEPORT` listener per core | The kernel spreads connections over cores. For a non-zero port the server first binds a probe socket without `SO_REUSEPORT`, so a second server cannot start on a port already in use and split its connections | Implemented |
| Wake-up through an eventfd read queued in each thread's io_uring | A thread blocked in the kernel sees a batch from another thread as an ordinary completion (see Sharding and cross-core dispatch) | Implemented |
| Stop on `SIGINT` / `SIGTERM`; a thread that fails stops the others | Clean exit | Implemented |
| Output buffer limits: pausing a connection by cancelling its multishot receive, closing it at a hard limit | Bound memory per connection (see below) | Implemented |
| Graceful shutdown: draining in-flight requests and replies before closing | Operability | Planned |
| Registered files, fixed buffers, zero-copy send for large values | Fewer copies and less per-operation overhead | Future |

**Clients that do not read.** Replies wait in memory until the client's socket takes them. A
connection whose pending output reaches `--output-buffer-limit` (1 MiB by default) is
paused: the server parses no more of its requests and stops reading its socket, so TCP flow
control holds the client back. Requests already parsed are answered as usual, and when the
output has drained to half the limit the connection continues where it stopped; nothing is
dropped or reordered. Pending output counts the replies not yet sent, the replies waiting in
reply slots, and an estimate for results still outstanding on other threads; a connection
also has at most 1024 such results outstanding. The limits are checked between requests, so
pending output can exceed the limit by the replies to one request and by the error of that
estimate. A connection that nevertheless holds more than `--output-buffer-hard-limit`
(64 MiB by default) of replies is closed and one line is logged. `INFO` reports
`connected_clients`, `clients_paused_for_output` and
`client_output_buffer_limit_disconnections`.

`unsafe` is confined to the buffer-ring memory (tested under Miri), the event loop, the
system-call wrappers and the SPSC ring (tested under Miri).

</details>

<details>
<summary><b>Protocol (RESP)</b> — Implemented</summary>

[`overkilldb-resp`](crates/resp/README.md) is an incremental, stateless, zero-copy RESP2
request parser plus a reply encoder.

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

</details>

<details>
<summary><b>Command layer</b> — string, expiry and counter commands Implemented; command table Planned</summary>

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
| Multi-key across shards | `MGET`, `DEL k1 k2 ...` | Implemented |
| Diagnostics | `DEBUG CORE`, `DEBUG SHARD key` | Implemented |
| Expiry | `SETEX`, `PSETEX`, `SET ... KEEPTTL`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT` with `NX` `XX` `GT` `LT`, `TTL`, `PTTL`, `PERSIST`, `EXISTS` | Implemented |
| Counters | `INCR`, `INCRBY`, `DECR`, `DECRBY` | Implemented |
| Server | `INFO`, `DBSIZE`, `SAVE`, `BGSAVE`, `LASTSAVE` | Implemented |
| Server | `FLUSHALL`, `CONFIG GET` | Planned |
| More string commands | `SET ... GET`, `GETDEL`, `GETEX`, `MSET`, `APPEND`, `STRLEN` | Future |
| Other types | Hash, List, Set, Sorted Set, Stream | Future |
| Transactions and scripting | `MULTI` / `EXEC`, `WATCH`, Lua and functions | Future |

</details>

<details>
<summary><b>Sharding and cross-core dispatch</b> — Implemented</summary>

- **Routing.** `shard = xxh3(key) % N`, where N is the number of threads. The hash is seeded:
  the storage engine indexes the keys of a shard by unseeded xxh3, and sharding by the same
  hash would make all keys of a shard agree in some bits of the index hash. A fixed seed
  makes the two hashes independent.
- **Rings.** One bounded SPSC ring per ordered pair of threads (i→j), so N×(N−1) rings, each
  with exactly one writer and one reader ([`crates/spsc`](crates/spsc)).
- **Batching.** The ring item is a whole batch, not a single request: the operations to
  execute for the other thread plus the results of operations it sent earlier, with their
  bytes in one buffer. A thread hands over at most one batch per destination per loop
  iteration. Emptied batches are pooled, so steady traffic does not allocate.
- **Full ring.** If the ring to a destination is full, the batch stays open and keeps
  growing. A full ring never blocks a thread and never reorders work.
- **What crosses.** A single-key command crosses as its raw request bytes and is parsed again
  by the owning thread; the keys of `MGET` and `DEL` cross as single-key operations.
- **Wake-up.** Each thread keeps a read on its own eventfd queued in its io_uring, so a
  wake-up is an ordinary completion and the thread blocks in the same `io_uring_enter` it
  uses for I/O. A thread that hands over a batch writes to the eventfd only if the
  destination has set its "sleeping" flag; the destination sets the flag and then checks its
  rings again before blocking, so a wake-up cannot be lost. Busy threads exchange batches
  with no system call. `--spin-us` adds an optional bounded poll while a thread waits for
  results from other threads; its default is an
  [open question](#design-notes-and-open-questions).

</details>

<details>
<summary><b>Reply ordering</b> — Implemented</summary>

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

- A multi-key command takes one slot that gathers one part per key.
- While no slot is open, replies go straight to the output buffer, and consecutive replies
  that are known immediately share one slot.
- A connection's entry in the server is not released while results for it are outstanding on
  other threads, so a late result can never reach a reused connection.

</details>

<details>
<summary><b>Multi-key commands</b> — Implemented</summary>

```mermaid
flowchart LR
  Req["MGET k1 k2 k3 k4"] --> Split{"group by shard"}
  Split -->|"k1, k3"| SA["Shard 0 (local)"]
  Split -->|"k2"| SB["Shard 2 (ring)"]
  Split -->|"k4"| SC["Shard 5 (ring)"]
  SA --> G["Gather into the slot<br/>by original index"]
  SB --> G
  SC --> G
  G --> Out["Array reply in<br/>original key order"]
```

Multi-key commands are **not atomic across shards**: a concurrent `SET` can be observed
between the parts. An atomic mode would need cross-shard coordination and is Future.

</details>

<details>
<summary><b>Storage engine</b> — Implemented as a library; not yet used by the server</summary>

**Interface.** One shard's storage is a pure library behind the `ShardStore` trait: no I/O,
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

Rules of the interface (Implemented):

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

**Layout** (Implemented).

```mermaid
flowchart LR
  H["xxh3(key)<br/>64 bits"] --> Dir["Directory<br/>top bits select a segment"]
  Dir --> Seg1["Segment<br/>Swiss table, up to 4096 slots"]
  Dir --> Seg2["Segment"]
  Dir --> SegN["..."]
  Seg1 --> Ctl["Control byte per slot<br/>7-bit hash tag"]
  Seg1 --> Off["8-byte word per slot<br/>40-bit item reference<br/>+ 24 more hash bits"]
  Off --> Slab["Slab arena (per shard)"]
  Slab --> CA["1 MiB pages,<br/>one size class each"]
  Slab --> Cx["... more size classes ..."]
  Slab --> Big["items over 4096 bytes:<br/>own heap block"]
```

- **Segmented Swiss table.** A directory, indexed by the top bits of the key's hash, points
  to segments; each segment is a small Swiss table of at most 4096 slots. A full segment
  first grows in place in steps of 1/8, then splits in two. Neither touches any other
  segment, so there is no whole-table rehash and no doubling of memory during growth.
- **Slot.** One control byte (a 7-bit hash tag) plus one 8-byte word holding a 40-bit item
  reference and 24 more hash bits. Growing and splitting work from the hash bits stored in
  the slots, without reading the keys.
- **Slab.** Items live in chunks of fixed size classes: every multiple of 8 bytes from 16 to
  64, then four classes per power of two up to 4096 (80, 96, 112, 128, 160, ...). Pages are
  1 MiB and belong to one class. Freed chunks are reused through a per-class free list
  threaded through the chunks themselves, so a chunk has no header of its own. An item over
  4096 bytes gets its own heap block. When the last chunk of a page is freed, the page is
  given back to the allocator (one page is kept as a spare).
- **No `unsafe` code** in the crate, and no locks: one arena and one index per shard.

**Item format** (Implemented).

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
- `version` is reserved and currently always zero. The snapshot does not use it: it keeps
  track of what it has written per index segment, not per item.

**Bytes per key.** Memory per key follows from the layout:

```text
bytes per key = item size rounded up to its size class      (header + key + value)
              + slot size / index load factor               (9 bytes per slot)
              + amortised directory and partly used pages
```

Two things move the result: where the item size falls relative to a size-class boundary, and
the index load factor. Because segments grow in small steps and independently of each other,
the cost per key does not swing with the key count the way it does for a table that doubles.
`Engine::memory_usage` reports the bytes reserved by the slab and the index; a test loads the
engine at a range of key counts, computes bytes per key from that, and asserts an upper
bound. It measures the engine's own structures, not process memory.

**Not implemented yet.**

- Items are never moved between slab pages. A page is given back only once its last item is
  gone, so after deleting a random subset of the keys the pages stay, partly used, until new
  items of the same size class fill them again (compaction: Planned; moving pages between
  size classes: Future).
- Emptied segments shrink in place but are not merged, and the directory does not shrink
  (Planned). Freed index memory goes back to the allocator, not necessarily to the operating
  system.

**Later storage features** (all Future):

- Storing very small values in the slot itself, avoiding the slab lookup.
- Integer encoding for counters.
- Rebalancing slab pages between size classes.
- Eviction under a memory limit: sampled LRU/LFU per segment, using spare flag bits.
- Tiering cold values to SSD.

</details>

<details>
<summary><b>TTL and expiry</b> — Implemented</summary>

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
- **Memory comes back.** When the last item of a slab page is freed, the page goes back to
  the allocator. On glibc the server sets the allocator's mmap threshold below the page
  size, so a freed page is unmapped and returned to the operating system instead of staying
  in the heap. Pages are freed only when completely empty; see the storage engine's list of
  what is not implemented.

Cost to watch: the sweep has to read each item header to learn its deadline, which is a
cache miss per item. A possible mitigation is a per-segment "earliest deadline", so segments
with nothing due are skipped.

</details>

<details>
<summary><b>Snapshot without fork</b> — Implemented</summary>

```mermaid
sequenceDiagram
  participant W as Writes (commands)
  participant S as Shard segments
  participant SN as Snapshot walk
  participant F as Shard file (io_uring)
  Note over S,SN: Snapshot starts, every segment counts as "not yet written"
  loop Each event-loop iteration, bounded work
    SN->>S: next segments not yet written
    S->>F: serialise their live records, mark written
  end
  W->>S: change to a segment not yet written
  S->>F: serialise that segment first (copy-on-write per segment)
  S-->>W: then apply the change
  Note over F: end marker with counts, fsync, rename
  Note over F: all shards done: manifest written, fsync, rename (the commit)
```

- **Per shard, a point-in-time image without `fork()`.** Every index segment carries the
  number of the last snapshot that wrote it, in two bytes that used to be padding, so the
  segment descriptor keeps its size and nothing is added per key. The walk serialises a
  bounded number of index slots per event-loop iteration. Before a set, a delete, an expiry
  change, the sweep, growth or a split touches a segment the walk has not reached, that
  segment is serialised first.
- **Across shards, not one instant.** The thread that receives `BGSAVE` or `SAVE` starts its
  own shard at once and sends the request to the other threads in the same ordered batches
  as its commands. So for commands received by that thread the snapshot holds exactly those
  that came before, on every shard; a command another thread received at about the same
  time may be in or out.
- **Bounded extra memory.** Serialised records wait in a buffer until the write in flight
  completes. When the buffer exceeds its limit, the thread waits in place for that write
  before it goes on, so writers are slowed to the speed of the disk instead of memory
  growing. Nothing else is served by that thread during the wait.
- **No blocking file calls on the event loop.** Creating, writing, syncing, renaming and
  removing files are all io_uring requests on the shard's own ring.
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

Known costs, not measured yet: the first change to a segment the walk has not reached waits
for that whole segment to be serialised, and a thread that outruns the disk stalls its shard
and its connections while it waits. Both can show up in tail latency.

</details>

<details>
<summary><b>Observability and operations</b> — Planned and Future</summary>

Today the server takes its options from the command line (see
[Running the server](#running-the-server)). `INFO` reports totals over all shards. `DEBUG CORE` and
`DEBUG SHARD key` report which thread serves a connection and which shard owns a key.

| Feature | Detail | Status |
|---|---|---|
| `INFO`, `DBSIZE` | Totals over all shards: server description and uptime, connected clients, clients paused for output, connections closed for output overflow, memory by the engine's own accounting, snapshot state (in progress, last result and duration, keys in the last snapshot, waits for the disk), number of keys and of keys with a time limit | Implemented |
| `INFO`, per core | Operations, connections, share of requests that hop cores, ring depth and ring-full events, slab fill by class, index load factor, expired and swept keys | Planned |
| Configuration | Threads, port, bind address, snapshot path and schedule, maximum clients; a configuration file; `CONFIG GET` (threads, port, bind address, snapshot directory and output buffer limits are command-line flags today) | Planned |
| Prometheus endpoint | The same counters over HTTP on a separate port | Future |
| `SLOWLOG`, latency histograms | Per-core histograms merged on read | Future |
| Security | `AUTH` and ACLs, TLS | Future |
| Packaging | Static Linux binaries (x86_64, aarch64), container image, systemd unit | Future |

</details>

<details>
<summary><b>Correctness strategy</b> — partly Implemented</summary>

| Layer | Technique | Status |
|---|---|---|
| Protocol | Unit tests at every split point, round-trip property tests, `cargo-fuzz` targets built and run in CI | Implemented |
| Server I/O | Integration tests against the real binary: pipelining, partial reads, tiny receive buffers, large values with a slow reader, disconnects; clients that never read or read late, with the server's memory checked against a bound; the hard limit; Miri on the buffer ring; `redis-cli` and go-redis client checks | Implemented |
| Storage interface | Behavioural conformance tests written against the trait and instantiated per implementation | Implemented |
| Storage engine | The same conformance tests; property tests of random set/get/del/expiry/time-advance sequences against `HashMapStore`; the test suite under Miri; a bytes-per-key test with an upper bound | Implemented |
| Multi-core | A deterministic simulation of several dispatchers with a seeded scheduler, and tests against the real server: random pipelines mixing local, cross-shard and multi-key commands from concurrent connections, compared reply by reply with a model, over many seeds and thread counts (including more threads than cores); clients disconnecting with results pending; signals; the SPSC ring under Miri with several schedules | Implemented |
| Semantics | Differential test: the same seeded random command stream on a pinned Redis and on OverkillDB with 4 threads, every reply compared; run in CI with a fresh seed each time | Implemented |
| Snapshot | Engine: random writes, deletes, expiry changes, sweeps and snapshot steps interleaved over many seeds, the loaded snapshot compared with the model as it was when the snapshot began; a bound on the engine's extra memory during a snapshot. Server: connections writing during `BGSAVE` on several thread counts, restart (also with a different thread count), comparison with a model per connection; the server killed in the middle of a snapshot; heavy writes during a snapshot. Files: truncation at every length and a flipped bit at every position are detected; wrong version and missing files are startup errors | Implemented |
| Mass expiry | An engine test expires a large number of keys that nobody reads and checks that the engine's accounted memory comes back down; a server test checks that expired keys are swept while the server is idle | Implemented |
| Soak | Long mixed workload with mass expiry on a running server; process memory must come back down | Planned |

</details>

## Roadmap

Directions after the first release. These are planned designs, not commitments, and none of
them is started.

```mermaid
flowchart TB
  REL["First release<br/>strings, TTL, counters<br/>multi-core, snapshot"] --> D["Durability<br/>per-core write-ahead log via io_uring<br/>group commit, snapshot + log replay"]
  REL --> E["Memory control<br/>memory limit, sampled LRU/LFU eviction<br/>slab rebalancing"]
  D --> R["Replication<br/>snapshot streaming + log tailing<br/>asynchronous replicas, per-shard streams"]
  R --> CL["Cluster<br/>Redis Cluster slot compatibility<br/>MOVED/ASK, resharding by segment"]
  REL --> T["More types<br/>Hash, Set, Sorted Set, List"]
  T --> TX["Transactions<br/>MULTI/EXEC, single-shard first<br/>cross-shard via ordered locking"]
  REL --> P["Protocol<br/>RESP3, client tracking<br/>AUTH/ACL, TLS"]
  E --> TI["Tiering<br/>cold values on NVMe<br/>keys and metadata stay in RAM"]
```

| Capability | Design direction |
|---|---|
| Durability | Each core appends to its own log through io_uring, with a group commit per loop iteration and fsync policies (always, every second, never). Recovery is the latest snapshot plus a replay of log entries after its epoch. |
| Replication | A replica bootstraps from a streamed fork-less snapshot, then tails each shard's log. Shared-nothing makes per-shard streams natural; ordering is per shard. |
| Cluster | Map Redis Cluster's 16,384 slots onto cores and nodes (hashing by slot instead of by shard); migrate whole segments rather than single keys. |
| Eviction | Use spare flag bits for an approximate access clock; evict by sampling within a segment, so there is no global LRU list and no extra bytes per key. |
| Transactions | A single-shard `MULTI`/`EXEC` executes as one message on the owning core. Cross-shard: lock keys in a global order, then execute. |
| Data types | Compact encodings stored as slab items first; segment-backed structures for large collections. |

## Design notes and open questions

| Topic | Question or risk | Current thinking |
|---|---|---|
| Cross-core hop cost | With N cores, about (N−1)/N of requests hop to another core; the cost per hop could cancel the gain from more cores | Batching per loop iteration; `docker/dev/hop-cost.sh` measures local against remote requests (see [`docker/dev/`](docker/dev/README.md)) |
| Reply ordering | Out-of-order or lost replies under pipelining and disconnects | Model-based ordering test over many seeds and thread counts |
| Bytes per key | The index load factor varies as segments grow and split, so memory per key varies with the number of keys | Segments grow in small steps; the test checks a range of key counts, not a single figure |
| Sweeper CPU | Reading item headers to find expired keys costs cache misses | Per-segment earliest-deadline summary; budget per tick |
| Snapshot tail latency | Copy-on-write of a whole segment stalls the write that triggers it, and a thread that fills its snapshot buffer waits for the disk | **Open.** Not measured yet. Smaller copy-on-write unit, or a different response to a slow disk, if it shows up in measurements |
| Snapshot consistency | A snapshot is exact per shard but not one instant across shards | Accepted for now, in exchange for never pausing all threads |
| Wake-up policy | **Open.** Threads block by default and can poll first (`--spin-us`). Polling burns CPU and a polling thread does not look at its own I/O; blocking adds latency | Default for `--spin-us` to be decided with measurements on real hardware |
| Output backpressure | The hard limit closes a connection at once, even one whose client is reading, when a single reply or a burst of large results from other threads exceeds it | **Open.** Alternatives: no hard limit by default, or closing only after a grace period over the limit |
| io_uring in containers | Ring setup has been seen to fail with `ENOMEM` in a Docker Desktop VM (cause not established); recent Docker releases block io_uring in the default seccomp profile | Fallback to smaller queues with a warning; `--exact-queue-size` makes it an error; `docker/dev` runs with seccomp unconfined |
| Differences from Redis | Stricter parsing, missing options | The differential test covers the supported commands; document every intentional difference |
| Slab fragmentation | Pages are freed only when completely empty, so a few live items can pin many pages after random deletes | Compaction, or moving items out of sparse pages |
| Durability expectations | Users may expect no data loss, or `SAVE` to block as in Redis | Snapshots on request only, stated clearly; automatic snapshots are planned and a write-ahead log is on the roadmap |

## Building and testing

Requires a recent stable Rust toolchain.

```sh
cargo build --workspace
make check         # cargo fmt --check, cargo clippy -D warnings, cargo test
```

The workspace builds everywhere, but the server and its integration tests need Linux. On
other hosts `make check` covers only the portable parts; run the full set in the development
container (see [`docker/dev/`](docker/dev/README.md)):

```sh
make check-linux   # make check, plus redis-cli and go-redis against the server, in the container
```

### Differential test against Redis

`docker/dev/redis-diff.sh` runs one seeded random command stream on Redis (a pinned version,
in a container of its own) and on OverkillDB with 4 threads, and compares every reply:
values, integers and error messages, byte for byte. It needs Docker.

```sh
docker/dev/redis-diff.sh                             # 100000 commands, random seed
COMMANDS=10000000 SEED=1 docker/dev/redis-diff.sh    # a long run with a chosen seed
```

The stream covers every supported data command, well-formed and malformed, on a small set of
keys, and follows from the seed alone; the seed is printed, so a failure can be replayed.
Time limits are tracked as intervals: `TTL`/`PTTL` replies are checked against the bounds
the key's deadline allows, short time limits are left to run out during the test, and a
reply for a key that could expire in the middle of a pipeline is counted as a race instead
of compared. CI runs it with a fresh seed on every run. Details are in
[`docker/dev/`](docker/dev/README.md).

The crates:

| Crate | Contents |
|---|---|
| [`crates/overkilldb`](crates/overkilldb) | The server: io_uring event loop and command execution |
| [`crates/resp`](crates/resp/README.md) | RESP2 request parser and reply encoder, with fuzz targets |
| [`crates/storage`](crates/storage) | Per-shard storage interface and implementations |
| [`crates/spsc`](crates/spsc) | Bounded single-producer/single-consumer ring that connects each pair of server threads |

## Benchmarks

[`bench/`](bench/README.md) contains a reproducible benchmark harness for Redis-compatible
servers. One command runs every target with the same payload, connection count and core
pinning, and prints a table with throughput, latency percentiles and memory:

```sh
make baseline
```

Published results, with the raw CSV behind every number, are in
[`bench/baselines/`](bench/baselines/).

### Preliminary results, 2026-12-21

**What this is:** a preliminary run inside the Docker Desktop Linux VM on an Apple M1 Pro
laptop. Each server had 2 cores of the VM; memtier ran in the same VM on 6 other cores and
talked to the server over loopback (Docker Desktop 24.0.6, kernel 6.4.16-linuxkit, 8 vCPUs,
7.7 GB). **It is not a result on real Linux hardware and will be replaced by one.** The harness has more targets than the three shown; only these three are
published here.

| Server | Version | Threads on its 2 cores |
|---|---|---|
| `overkilldb` | `main` at `eb651a2`, release build | `--threads 2` |
| `valkey` | 9.2.2 | `io-threads 2` |
| `dragonfly` | v2.2.1 | `--proactor_threads=2` |

Workload: 1,000,000 keys loaded first (16-byte keys, 32-byte values, every key with a TTL),
then 150 connections from memtier 2.6.2. `get`, `set` and `mixed` (SET:GET 1:10) use random
keys from the loaded set, `incr` is `INCR` on 1,000 counters, and `setnx` is
`SET key value NX PX 60000` on new keys. Every number is the median over the runs.

**Pipeline 1** — ops/s, 3 runs of 30 s per test:

| | get | set | mixed | incr | setnx |
|---|---|---|---|---|---|
| `overkilldb` | 369,099 | 363,862 | 367,959 | 361,742 | 326,105 |
| `valkey` | 154,834 | 150,421 | 152,190 | 155,750 | 150,803 |
| `dragonfly` | 245,441 | 232,937 | 239,085 | 247,713 | 207,053 |
| `overkilldb` / `valkey` | 2.38 | 2.42 | 2.42 | 2.32 | 2.16 |
| `overkilldb` / `dragonfly` | 1.50 | 1.56 | 1.54 | 1.46 | 1.57 |

**Pipeline 16** — ops/s, 2 runs of 15 s per test:

| | get | set | mixed | incr | setnx |
|---|---|---|---|---|---|
| `overkilldb` | 2,364,989 | 2,205,749 | 2,321,392 | 2,373,025 | 1,640,942 |
| `valkey` | 1,795,818 | 1,470,876 | 1,693,830 | 1,777,146 | 932,201 |
| `dragonfly` | 1,448,329 | 1,145,853 | 1,358,895 | 1,505,686 | 917,696 |
| `overkilldb` / `valkey` | 1.32 | 1.50 | 1.37 | 1.34 | 1.76 |
| `overkilldb` / `dragonfly` | 1.63 | 1.92 | 1.71 | 1.58 | 1.79 |

**Memory** — bytes per key: RSS of the server after loading the 1,000,000 keys minus its RSS
when empty, divided by the number of keys:

| | loaded at pipeline 1 | loaded at pipeline 16 |
|---|---|---|
| `overkilldb` | 87 | 91–93 |
| `valkey` | 124 | 125 |
| `dragonfly` | 132 | 133 |

**p99.9 latency of `get`**, in ms, with the run-to-run spread, (max − min) / mean:

| | pipeline 1 | spread | pipeline 16 | spread |
|---|---|---|---|---|
| `overkilldb` | 1.567 | 23% | 3.207 | 16% |
| `valkey` | 1.967 | 139% | 3.343 | 24% |
| `dragonfly` | 1.983 | 11% | 4.655 | 9% |

The spread is too large to rank the servers on tail latency: one of the three Valkey runs at
pipeline 1 had a p99.9 of 6.751 ms, the other two 1.855 and 1.967 ms, and the three
OverkillDB runs range from 1.527 to 1.903 ms.

#### How to read this

- **It is a laptop VM.** The VM's cores are host threads that macOS schedules, client and
  server share one kernel and the loopback path, and other processes compete for the same
  cores. Earlier rounds on this machine had run-to-run ranges of up to 19% for ops/s; see
  [How noisy this is](bench/README.md#how-noisy-this-is).
- **The `overkilldb` rows may be limited by the client.** On those rows memtier used 73–80%
  of its CPU at pipeline 1 and 55–73% at pipeline 16 (medians per test), close to the 85% at
  which the harness warns that the client is the bottleneck. On the other two servers it used
  20–55%. If the client was the limit, those rows measure memtier as much as the server, and
  the ratios are not a clean comparison of the servers.
- **Only 2 server cores were measured.** There is no 4-core or larger configuration, so
  nothing here says how any of the three scales.
- **The key pattern is cache-friendly for every server.** memtier gives every connection the
  same random key sequence, so in `get`, `set`, `mixed` and `incr` all 150 connections ask
  for the same keys at nearly the same time. It is the same for each server, and it raises
  the absolute numbers.
- **Memory: 87 B/key measured against 76 computed.** The engine's own data structures come to
  76 B/key at 1,000,000 keys (see "Bytes per key" under [Components](#components)); the RSS
  figure is 87, and
  91–93 when the same keys are loaded at pipeline 16. The difference is not explained yet.
  This is one key count only, right after a load, with no deletes or expirations.
- **The key count of `overkilldb` after the load was verified only indirectly.** The build
  measured had no `DBSIZE` and no `INFO`, so the harness could not check that all 1,000,000
  keys were there, as it does for the other two; the only evidence is that `get` had zero
  misses in every run.
- **One `overkilldb` run started on a busier machine.** Its first pipeline-1 run started at a
  1-minute load average of 3.40; its other two pipeline-1 runs started at 1.74 and 1.75. All
  three are in the medians, and every run's value is in `env.txt`.
- **`setnx` at pipeline 16 is weaker evidence than at pipeline 1.** In 15 s each server
  completed more commands than the 10,000,000 keys the test writes into, so part of the
  commands hit a key that already existed: by calculation about 59% for `overkilldb`, 28%
  for `valkey` and 27% for `dragonfly`. The mix therefore differs between the rows.
- **Pipeline 16 has two runs of 15 s**, so its spread figures mean little.
- **Configuration.** Every server ran with persistence off. Thread settings are those in
  [`bench/docker-compose.yml`](bench/docker-compose.yml) and are explained in
  [`bench/README.md`](bench/README.md#targets-and-their-thread-configuration). No better
  Valkey setting was found for 2 cores in this VM, and why its I/O thread adds so little
  there was not determined; see [the tuning notes](bench/README.md#tuning-the-incumbents).
- **The build measured is older than `main`.** It predates snapshots, `DBSIZE`, `INFO` and
  the output buffer limits; `main` has not been measured again.

#### Reproducing

The harness was invoked once per run and server, waiting for an idle machine before each
run. From the repository root, with `docker` and `python3`:

```sh
servers="overkilldb valkey dragonfly"

# Pipeline 1: 3 runs of 30 s per test.
for run in 1 2 3; do for s in $servers; do
  TARGETS=$s RUNS=1 RUN_ID=p1c2-r$run-$s ./bench/run.sh
done; done

# Pipeline 16: 2 runs of 15 s per test.
for run in 1 2; do for s in $servers; do
  TARGETS=$s RUNS=1 RUN_ID=p16c2-r$run-$s PIPELINE=16 DURATION=15 ./bench/run.sh
done; done

# One table per pipeline depth, from all of its runs.
python3 bench/report.py bench/results/p1c2-r*
python3 bench/report.py bench/results/p16c2-r*
```

`setnx` was recorded in separate invocations with the same settings plus `TESTS=setnx`
(`RUN_ID=p1c2x-…` and `p16c2x-…`), after a correction to that test in the harness; the
`setnx` rows above come from those. `run.sh` builds OverkillDB from the checkout it is run
in, so a rerun measures the current code, not `eb651a2`.

Data behind every number above:
[`bench/baselines/2026-12-21-docker-desktop-2c/`](bench/baselines/2026-12-21-docker-desktop-2c/)
(`results.csv`, `summary.md` and `env.txt` per pipeline depth). How the harness measures:
[`bench/README.md`](bench/README.md).
