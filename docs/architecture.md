# Architecture

This document describes the **target design** of OverkillDB, component by component. Parts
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
- [Storage engine](#storage-engine)
- [TTL and expiry](#ttl-and-expiry)
- [Snapshot without fork](#snapshot-without-fork)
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
| `IORING_SETUP_SINGLE_ISSUER` (with cooperative task running) | Kernel fast path for a single submitting thread | Implemented |
| Smaller queues when ring setup fails with `ENOMEM` | The server starts with halved queue sizes instead of failing and prints a warning naming the size it got; `--exact-queue-size` makes it a startup error | Implemented |
| Thread pinning and one `SO_REUSEPORT` listener per core | The kernel spreads connections over cores. For a non-zero port the server first binds a probe socket without `SO_REUSEPORT`, so a second server cannot start on a port already in use and split its connections | Implemented |
| Wake-up through an eventfd read queued in each thread's io_uring | A thread blocked in the kernel sees a batch from another thread as an ordinary completion (see [Sharding and cross-core dispatch](#sharding-and-cross-core-dispatch)) | Implemented |
| Stop on `SIGINT` / `SIGTERM`; a thread that fails stops the others | Clean exit | Implemented |
| Output buffer limits: pausing a connection by cancelling its multishot receive, closing it at a hard limit | Bound memory per connection (see [Clients that do not read](#clients-that-do-not-read)) | Implemented |
| Graceful shutdown: draining in-flight requests and replies before closing | Operability | Planned |
| Registered files, fixed buffers, zero-copy send for large values | Fewer copies and less per-operation overhead | Future |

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
estimate. A connection that nevertheless holds more than `--output-buffer-hard-limit`
(64 MiB by default) of replies is closed and one line is logged. `INFO` reports
`connected_clients`, `clients_paused_for_output` and
`client_output_buffer_limit_disconnections`.

`unsafe` is confined to the buffer-ring memory (tested under Miri), the event loop, the
system-call wrappers and the SPSC ring (tested under Miri).

## Protocol (RESP)

*Status: Implemented.*

[`overkilldb-resp`](../crates/resp/README.md) is an incremental, stateless, zero-copy RESP2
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
| Multi-key across shards | `MGET`, `DEL k1 k2 ...` | Implemented |
| Diagnostics | `DEBUG CORE`, `DEBUG SHARD key` | Implemented |
| Expiry | `SETEX`, `PSETEX`, `SET ... KEEPTTL`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT` with `NX` `XX` `GT` `LT`, `TTL`, `PTTL`, `PERSIST`, `EXISTS` | Implemented |
| Counters | `INCR`, `INCRBY`, `DECR`, `DECRBY` | Implemented |
| Server | `INFO`, `DBSIZE`, `SAVE`, `BGSAVE`, `LASTSAVE` | Implemented |
| Server | `FLUSHALL`, `CONFIG GET` | Planned |
| More string commands | `SET ... GET`, `GETDEL`, `GETEX`, `MSET`, `APPEND`, `STRLEN` | Future |
| Other types | Hash, List, Set, Sorted Set, Stream | Future |
| Transactions and scripting | `MULTI` / `EXEC`, `WATCH`, Lua and functions | Future |

## Sharding and cross-core dispatch

*Status: Implemented.*

- **Routing.** `shard = xxh3(key) % N`, where N is the number of threads. The hash is seeded:
  the storage engine indexes the keys of a shard by unseeded xxh3, and sharding by the same
  hash would make all keys of a shard agree in some bits of the index hash. A fixed seed
  makes the two hashes independent.
- **Rings.** One bounded SPSC ring per ordered pair of threads (i→j), so N×(N−1) rings, each
  with exactly one writer and one reader ([`crates/spsc`](../crates/spsc)).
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

- A multi-key command takes one slot that gathers one part per key.
- While no slot is open, replies go straight to the output buffer, and consecutive replies
  that are known immediately share one slot.
- A connection's entry in the server is not released while results for it are outstanding on
  other threads, so a late result can never reach a reused connection.

## Multi-key commands

*Status: Implemented.*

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
- `version` is reserved and currently always zero. The snapshot does not use it: it keeps
  track of what it has written per index segment, not per item.

### Bytes per key

Memory per key follows from the layout:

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

### Not implemented yet

- Items are never moved between slab pages. A page is given back only once its last item is
  gone, so after deleting a random subset of the keys the pages stay, partly used, until new
  items of the same size class fill them again (compaction: Planned; moving pages between
  size classes: Future).
- Emptied segments shrink in place but are not merged, and the directory does not shrink
  (Planned). Freed index memory goes back to the allocator, not necessarily to the operating
  system.

### Later storage features

All Future:

- Storing very small values in the slot itself, avoiding the slab lookup.
- Integer encoding for counters.
- Rebalancing slab pages between size classes.
- Eviction under a memory limit: sampled LRU/LFU per segment, using spare flag bits.
- Tiering cold values to SSD.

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
- **Memory comes back.** When the last item of a slab page is freed, the page goes back to
  the allocator. On glibc the server sets the allocator's mmap threshold below the page
  size, so a freed page is unmapped and returned to the operating system instead of staying
  in the heap. Pages are freed only when completely empty; see
  [Not implemented yet](#not-implemented-yet).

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

## Observability and operations

*Status: Planned and Future.*

Today the server takes its options from the command line (see
[Server options](configuration.md)). `INFO` reports totals over all shards. `DEBUG CORE` and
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

## Design notes and open questions

| Topic | Question or risk | Current thinking |
|---|---|---|
| Cross-core hop cost | With N cores, about (N−1)/N of requests hop to another core; the cost per hop could cancel the gain from more cores | Batching per loop iteration; `docker/dev/hop-cost.sh` measures local against remote requests (see [`docker/dev/`](../docker/dev/README.md)) |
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
