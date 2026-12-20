# OverkillDB

OverkillDB is an in-memory key-value store written in Rust. It uses a shared-nothing,
thread-per-core architecture and speaks a subset of the Redis protocol (RESP), so existing
Redis clients can talk to it.

- [Status](#status)
- [Running the server](#running-the-server)
- [Supported commands](#supported-commands)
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

- A single-threaded server on an io_uring event loop that answers the commands listed
  [below](#supported-commands). Data lives in memory only and is lost when the server stops.
- The benchmark harness in [`bench/`](bench/README.md), which measures Redis, Valkey and
  Dragonfly under identical conditions.

- The storage engine described under [Architecture](#architecture), as a library. The server
  does not use it yet: it still keeps its data in a plain hash map.

Not there yet: multiple cores, persistence, and every command not listed.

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
| Single-threaded io_uring server: `PING`, `GET`, `SET` with options, `DEL`, handshake commands | Implemented | [`crates/overkilldb`](crates/overkilldb) |
| Per-shard storage interface (`ShardStore`) and the hash-map reference implementation (`HashMapStore`) | Implemented | [`crates/storage`](crates/storage) |
| Storage engine (`Engine`): slab allocator and segmented Swiss-table index, lazy expiry | Implemented | [`crates/storage`](crates/storage) |
| Benchmark harness for Redis-compatible servers | Implemented | [`bench/`](bench/README.md) |
| Linux development container | Implemented | [`docker/dev/`](docker/dev/README.md) |
| Server running on the storage engine instead of the hash map | In progress | `crates/overkilldb` |
| Multi-core: thread pinning, `SO_REUSEPORT`, cross-core rings, reply slots, `MGET` and cross-shard `DEL` | In progress | `crates/overkilldb` |
| Expiry commands, counters, background expiry sweeper | Planned | — |
| Returning slab pages to the operating system, merging emptied index segments | Planned | — |
| Differential testing against Redis | Planned | — |
| Fork-less snapshot and load at startup | Planned | — |
| `INFO`, configuration file, graceful shutdown, output buffer limits | Planned | — |
| Write-ahead log, replication, cluster mode, eviction, more data types, transactions, RESP3, TLS and ACLs, tiering | Future | — |

## Running the server

The server needs Linux with kernel 6.0 or later.

```sh
cargo run --release -p overkilldb -- --port 6379
redis-cli -p 6379 set greeting hello
redis-cli -p 6379 get greeting
```

`overkilldb --help` lists the options. The server listens on `127.0.0.1` unless `--bind` says
otherwise; there is no authentication, so do not expose it to an untrusted network.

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
| `SET key value [NX \| XX] [EX seconds \| PX milliseconds \| EXAT unix-seconds \| PXAT unix-milliseconds]` | `KEEPTTL`, `GET` and the `IFEQ` family are not supported. |
| `DEL key [key ...]` | |

Keys with a time limit expire lazily: an expired key is treated as missing and is removed
when it is next touched. The server reads its clock once per event-loop iteration, so expiry
is accurate to about a millisecond under load.

A few commands exist only so that clients can connect without errors:

| Command | Behaviour |
|---|---|
| `HELLO [2]` | Returns the server description. `HELLO 3` is refused with `NOPROTO`: RESP3 is not implemented, and clients fall back to RESP2. `AUTH` is not supported. |
| `COMMAND`, `COMMAND DOCS`, `COMMAND INFO`, `COMMAND COUNT` | Return an empty list (or `0`): no command metadata is published. |
| `CLIENT SETINFO`, `CLIENT SETNAME` | Accepted and ignored. |

Everything else is answered with an `unknown command` error.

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

Needs `INCR` and `PEXPIRE ... NX` (both Planned).

**Short lock** — hold something for a bounded time:

```text
SET lock:{resource} {token} NX PX 250
... work ...
DEL lock:{resource}
```

`SET NX PX` and `DEL` are Implemented. Releasing a lock safely (delete only if the token still
matches) needs a compare-and-delete command, which is Future.

Data is not durable: nothing is written to disk today, and the first release is designed
around point-in-time snapshots only. Do not use OverkillDB as a system of record.

## Limitations

Out of scope for the first release:

- `MULTI`/`EXEC`, Lua scripting, replication, cluster mode, eviction.
- Atomic multi-key operations across shards: `MGET` and multi-key `DEL` are fanned out per
  shard and are **not atomic across shards**.
- Data types other than strings.
- RESP3.
- Durability beyond point-in-time snapshots (no append-only file or write-ahead log).
- Authentication and TLS.

Current limitations of the code on `main`:

- One thread and one listener.
- No persistence of any kind.
- Expired keys are removed only when they are touched; there is no background sweep.
- A connection's output buffer is unbounded: a client that sends requests and never reads
  makes the server queue its replies.
- No signal handling: the process simply ends on `SIGINT`/`SIGTERM`.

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
  SN0 -.->|"io_uring writes"| F[("Snapshot file")]
```

- **Shared-nothing.** Each shard is touched by exactly one thread, so the data path needs no
  locks or atomics.
- **Thread-per-core.** No async runtime: one hand-written event loop per core over the
  `io-uring` crate.
- **Message passing.** Cross-shard work moves as batched messages over lock-free SPSC rings
  (N×(N−1) rings for N cores).
- **Linux only.** io_uring, kernel 6.0 or later. On other systems the workspace still builds
  and the portable tests run; the binary only reports that it needs Linux.

Today the code implements the left-hand column of one core — event loop, parser, command
execution, reply — on a single thread, with a hash map in place of the shard engine.

### Request lifecycle

A pipelined client connected to core 0 sends three requests in one TCP read. Key `a` lives on
shard 0 (local); key `b` lives on shard 1 (remote). Replies leave in request order even though
the remote one finishes last. (Target design; cross-core dispatch is In progress.)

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
<summary><b>Network I/O (io_uring)</b> — single-threaded loop Implemented; multi-core In progress</summary>

One event loop per core. Planned shape of the loop once all parts exist:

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

The loop on `main` today reads the clock, handles completions, queues replies and submits
once per iteration; the ring and background steps do not exist yet.

| Mechanism | Why | Status |
|---|---|---|
| Multishot accept | One submission yields a completion per new connection | Implemented |
| Multishot receive with a provided buffer ring | The kernel picks a buffer per chunk; no buffers posted per connection. Requests are parsed in place and only an incomplete tail is copied | Implemented |
| Batched send, one `io_uring_enter` per iteration | Amortises system calls across connections; pipelined requests share a send | Implemented |
| `IORING_SETUP_SINGLE_ISSUER` (with cooperative task running) | Kernel fast path for a single submitting thread | Implemented |
| Smaller queues when ring setup fails with `ENOMEM` | The server starts with halved queue sizes instead of failing. The fallback is currently silent; reporting it, and an option to make it a hard error, are Planned | Implemented |
| Thread pinning and one `SO_REUSEPORT` listener per core | The kernel spreads connections over cores | In progress |
| Wake-up of a core blocked in the kernel when another core publishes to its ring (eventfd) | Without it a sleeping core would not see new messages | In progress |
| Output buffer limits, disconnecting slow clients | Bound memory per connection | Planned |
| Graceful shutdown on `SIGTERM`, draining in-flight replies | Operability | Planned |
| Registered files, fixed buffers, zero-copy send for large values | Fewer copies and less per-operation overhead | Future |

Planned design of the per-connection state (a sketch, not the current struct):

```rust
struct Conn {
    fd: RawFd,
    rbuf: Vec<u8>,        // unparsed bytes carried across receive completions
    parse_hint: usize,    // do not parse again until this many bytes have arrived
    next_seq: u64,        // sequence number of the next request
    slots: ReplyRing,     // see "Reply ordering"
    wbuf: Vec<u8>,        // encoded replies being sent
    send_in_flight: bool,
}
```

The current code already keeps the unparsed tail, the parse hint and the output buffer per
connection; sequence numbers and reply slots arrive with multi-core.

`unsafe` is confined to the buffer-ring memory (tested under Miri) and the event loop.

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
<summary><b>Command layer</b> — basic commands Implemented; command table Planned</summary>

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
| Multi-key across shards | `MGET`, `DEL k1 k2 ...` | In progress (`DEL` with several keys works on the single-threaded server) |
| Expiry | `SETEX`, `EXPIRE`, `PEXPIRE`, `TTL`, `PTTL`, `PERSIST`, `EXISTS` | Planned |
| Counters | `INCR`, `INCRBY`, `DECR`, `DECRBY` | Planned |
| Server | `INFO`, `DBSIZE`, `SAVE` / `BGSAVE`, `FLUSHALL`, `CONFIG GET` | Planned |
| More string commands | `SET ... GET`, `KEEPTTL`, `GETDEL`, `GETEX`, `MSET`, `APPEND`, `STRLEN` | Future |
| Other types | Hash, List, Set, Sorted Set, Stream | Future |
| Transactions and scripting | `MULTI` / `EXEC`, `WATCH`, Lua and functions | Future |

</details>

<details>
<summary><b>Sharding and cross-core dispatch</b> — In progress</summary>

- **Routing.** `shard = hash(key) % N`, where N is the number of worker threads and the hash
  is a 64-bit non-cryptographic hash. The storage engine already hashes keys with xxh3
  (64-bit); routing is planned to use the same function.
- **Rings.** One bounded SPSC ring per ordered pair of cores (i→j), so N×(N−1) rings. Each has
  exactly one writer and one reader, so only acquire/release ordering on head and tail is
  needed.
- **Batching.** Messages for core j accumulate during a loop iteration and are published with
  one tail update; the reader drains everything visible in one pass.
- **Wake-up.** After publishing to a core that may be sleeping in the kernel, the sender
  signals that core. Whether a core spins briefly before blocking is an
  [open question](#design-notes-and-open-questions).
- **Backpressure.** When a ring is full, the sender stops reading from the clients that
  generated the work until space frees up. It never drops a message and never blocks.

Planned design of the message format (a proposal; details may change):

```rust
enum Msg {
    Request { origin: CoreId, conn: ConnId, seq: u64, cmd: OwnedCommand }, // arguments copied once
    Reply   { conn: ConnId, seq: u64, reply: EncodedReply },               // RESP-encoded bytes
    Part    { conn: ConnId, seq: u64, part: u16, reply: EncodedReply },    // one shard's piece of a fan-out
}
```

</details>

<details>
<summary><b>Reply ordering</b> — In progress</summary>

Every connection owns a ring of reply slots indexed by request sequence number. A reply may
arrive in any order; only the contiguous completed prefix is sent.

```mermaid
flowchart LR
  subgraph slots["Connection reply slots (head = next to send)"]
    direction LR
    s1["seq 41<br/>ready"] --> s2["seq 42<br/>ready"] --> s3["seq 43<br/>waiting on core 3"] --> s4["seq 44<br/>ready"] --> s5["seq 45<br/>fan-out, 2 of 3 parts"]
  end
  s1 -.->|"send 41, 42"| W["send buffer"]
  s3 -.->|"blocks 44, 45"| X["held"]
```

- Slot states: `Empty → Pending(parts_left) → Ready(bytes)`. A fan-out command starts with
  `parts_left` equal to the number of shards it touches.
- Bounded window: when the window is full, the connection stops parsing new requests until
  the head advances, which is natural backpressure for long pipelines.
- A connection that closes while replies are pending on other cores is marked closed; late
  replies for it are discarded by connection id and generation.

On the single-threaded server replies are already in request order, because every request is
executed as it is parsed.

</details>

<details>
<summary><b>Multi-key commands</b> — In progress</summary>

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
        -> Result<SetOutcome, StoreError>;   // NX / XX; absolute deadline in ms, or none
    fn del(&mut self, key: &[u8], now_ms: u64) -> bool;
    fn expiry(&mut self, key: &[u8], now_ms: u64) -> KeyExpiry;   // TTL / PTTL / EXISTS
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool;
}
```

Rules of the interface (Implemented):

- The store never reads a clock; the current time is a parameter of every operation.
- Deadlines are absolute milliseconds on the caller's timeline.
- An expired key behaves exactly like a missing one.
- Expiry is lazy, on access.
- A successful `set` replaces the expiry as well as the value.

There are two implementations:

- `Engine`: the storage engine described below.
- `HashMapStore`: the trait over a standard hash map. It is the reference model the engine is
  property-tested against, and it is still what the server uses; switching the server to
  `Engine` is In progress.

Planned additions to the interface: changing the expiry without rewriting the value
(`EXPIRE`, `PERSIST`, `KEEPTTL`), counters, get-and-set, a scan cursor, snapshot hooks and a
budgeted sweep step.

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
  4096 bytes gets its own heap block.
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
- `version` is reserved for the snapshot and is currently always zero.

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

- No background sweep: a key that expires and is never touched again keeps its memory
  (Planned; see TTL and expiry).
- Slab pages are never returned to the operating system and never move between size classes
  (returning pages: Planned; rebalancing: Future).
- Emptied segments shrink in place but are not merged, and the directory does not shrink
  (Planned).
- Changing the expiry without rewriting the value: `EXPIRE`, `PERSIST`, `KEEPTTL` (Planned).

**Later storage features** (all Future):

- Storing very small values in the slot itself, avoiding the slab lookup.
- Integer encoding for counters.
- Rebalancing slab pages between size classes.
- Eviction under a memory limit: sampled LRU/LFU per segment, using spare flag bits.
- Tiering cold values to SSD.

</details>

<details>
<summary><b>TTL and expiry</b> — clock and lazy expiry Implemented; sweeper Planned</summary>

- **Coarse clock** (Implemented). The event loop reads the clock once per iteration; every
  command in that iteration sees the same time.
- **Lazy expiry** (Implemented, in both `HashMapStore` and `Engine`). Every access
  checks the deadline; an expired item is treated as missing and freed.
- **Sweeper** (Planned). Walks segments round-robin with a budget per tick, freeing expired
  items so that memory comes back after a mass expiry even for keys nobody reads.
- **No extra structure per key** (Implemented). No expiry dictionary and no timing wheel:
  the deadline lives in the item header, and only for keys that have one.

Cost to watch: the sweeper has to read each item header to learn its deadline, which is a
cache miss per item. A possible mitigation is a per-segment "earliest deadline", so segments
with nothing due are skipped.

</details>

<details>
<summary><b>Fork-less snapshot</b> — Planned</summary>

Planned design; nothing of it is implemented, and the file format is a proposal.

```mermaid
sequenceDiagram
  participant W as Writes (commands)
  participant S as Shard segments
  participant SN as Snapshot cursor
  participant F as File (io_uring)
  Note over S,SN: Snapshot starts at epoch E, every segment marked "not yet saved"
  loop Background, budgeted per tick
    SN->>S: next unsaved segment
    S->>F: serialise items with version up to E, mark saved
  end
  W->>S: write to an unsaved segment
  S->>F: serialise that segment first (copy-on-write per segment)
  S-->>W: then apply the write
  Note over F: footer with per-shard counts and checksum, fsync, rename
```

- A consistent point-in-time image per shard at epoch E without `fork()`. The extra memory
  is a few segments, not a copy of the dataset.
- Each core writes its own shard's section through its own io_uring; a manifest ties the
  sections together.
- Proposed file format: a header (magic, format version, shard count, epoch), per-shard
  sections of length-prefixed records (key, value, deadline), a checksum per block, and a
  footer with counts.
- Startup: load sections in parallel, one per core, re-hashing records if the number of
  shards changed.

Known risk: the first write to an unsaved segment waits for that whole segment to be
serialised, which can show up in tail latency. If it does, the copy-on-write unit can be made
smaller than a segment.

</details>

<details>
<summary><b>Observability and operations</b> — Planned and Future</summary>

Today the server takes its options from the command line (`--bind`, `--port`,
`--recv-buffers`, `--recv-buffer-size`) and has no metrics.

| Feature | Detail | Status |
|---|---|---|
| `INFO` | Per core: operations, connections, share of requests that hop cores, ring depth and ring-full events, slab fill by class, index load factor, expired and swept keys, snapshot progress | Planned |
| Configuration | Threads, port, bind address, snapshot path and schedule, maximum clients, output buffer limits; command-line flags and a configuration file; `CONFIG GET` | Planned |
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
| Server I/O | Integration tests against the real binary: pipelining, partial reads, tiny receive buffers, large values with a slow reader, disconnects; Miri on the buffer ring; `redis-cli` and go-redis client checks | Implemented |
| Storage interface | Behavioural conformance tests written against the trait and instantiated per implementation | Implemented |
| Storage engine | The same conformance tests; property tests of random set/get/del/expiry/time-advance sequences against `HashMapStore`; the test suite under Miri; a bytes-per-key test with an upper bound | Implemented |
| Multi-core | Reply-ordering test: random pipelines mixing local, remote and fan-out commands from many connections, compared reply by reply with a single-threaded model, over many seeds and thread counts; the SPSC ring under Miri | In progress |
| Semantics | Differential testing: the same random command stream against Redis and OverkillDB, compared reply by reply | Planned |
| Snapshot | Write, kill, load, compare with the model; corruption tests (truncated file, bad checksum) | Planned |
| Soak | Long mixed workload with mass expiry; memory must come back down | Planned |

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
| Cross-core hop cost | With N cores, about (N−1)/N of requests hop to another core; the cost per hop could cancel the gain from more cores | Batching per loop iteration; measure local against remote request cost early |
| Reply ordering | Out-of-order or lost replies under pipelining and disconnects | Model-based ordering test over many seeds and thread counts |
| Bytes per key | The index load factor varies as segments grow and split, so memory per key varies with the number of keys | Segments grow in small steps; the test checks a range of key counts, not a single figure |
| Sweeper CPU | Reading item headers to find expired keys costs cache misses | Per-segment earliest-deadline summary; budget per tick |
| Snapshot tail latency | Copy-on-write of a whole segment stalls the write that triggers it | Smaller copy-on-write unit if it shows up in measurements |
| Wake-up policy | **Open.** Spinning burns CPU; blocking adds latency | To be decided with measurements |
| io_uring in containers | Ring setup has been seen to fail with `ENOMEM` in a Docker Desktop VM (cause not established); recent Docker releases block io_uring in the default seccomp profile | Fallback to smaller queues; report the fallback and allow a hard error; `docker/dev` runs with seccomp unconfined |
| Differences from Redis | Stricter parsing, missing options | Differential testing; document every intentional difference |
| Durability expectations | Users may expect no data loss | Snapshots only in the first release, stated clearly; a write-ahead log is on the roadmap |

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

The crates:

| Crate | Contents |
|---|---|
| [`crates/overkilldb`](crates/overkilldb) | The server: io_uring event loop and command execution |
| [`crates/resp`](crates/resp/README.md) | RESP2 request parser and reply encoder, with fuzz targets |
| [`crates/storage`](crates/storage) | Per-shard storage interface and implementations |

## Benchmarks

[`bench/`](bench/README.md) contains a reproducible benchmark harness for Redis-compatible
servers. One command runs every target with the same payload, connection count and core
pinning, and prints a table with throughput, latency percentiles and memory:

```sh
make baseline
```

Published results, with the raw CSV behind every number, are in
[`bench/baselines/`](bench/baselines/).
