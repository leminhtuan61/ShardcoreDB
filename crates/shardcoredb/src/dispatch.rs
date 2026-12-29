//! Routing requests to the shard that owns their key.
//!
//! The keyspace is split into as many shards as there are threads:
//! `shard = xxh3(key) % threads` (see [`shard_of`]), and shard `i` is only
//! ever touched by thread `i`. A key that contains a *hash tag*, a non-empty
//! part between the first `{` and the next `}`, goes by that part alone, as
//! in Redis Cluster: `{user:1}:name` and `{user:1}:mail` are on one shard.
//!
//! A [`Dispatcher`] is the part of one thread that owns its shard and
//! decides, for every request, where it is executed:
//!
//! - A request without a key, or whose key belongs to this thread's shard, is
//!   executed at once.
//! - A request whose key belongs to another shard is appended to the
//!   [`Batch`] bound for that thread, and a slot is reserved for its reply in
//!   the connection's [`ReplyQueue`]. The owning thread executes it and sends
//!   the reply back in a batch of its own.
//! - `MGET`, `MSET`, multi-key `DEL` and multi-key `EXISTS` are split by
//!   shard. Keys of this shard are handled at once; each other shard gets
//!   one operation that carries all of its keys, executes them in one go
//!   and sends back one result. The connection's reply slot gathers one
//!   part per shard.
//! - `MSETNX` is executed as a whole by the shard that owns its keys, which
//!   must all be on one shard (see [`Dispatcher::dispatch`]).
//! - `DBSIZE` and `INFO` ask every shard for its figures and add them up.
//! - `BGSAVE` and `SAVE` start a snapshot on every shard (see below).
//!
//! # Batches
//!
//! Each thread keeps one open [`Batch`] per other thread. Everything bound
//! for that thread during one event-loop iteration (operations to execute,
//! and replies to operations it sent earlier) is appended to the batch, and
//! the batch is handed over as a whole at the end of the iteration. If the
//! transport is full, the batch stays open and keeps growing.
//!
//! Operations carry their arguments as bytes copied into the batch, because
//! the buffer a request was received in is reused as soon as the request has
//! been dispatched. A whole command is carried as the request bytes exactly
//! as the client sent them and parsed again by the executing thread.
//!
//! # Ordering
//!
//! Operations from one thread to another are executed in the order they were
//! dispatched: batches are handed over in order and executed front to back.
//! All operations on one key go to the same shard, so the commands a
//! connection sends for one key take effect in the order it sent them, and
//! each connection gets its replies in request order (see [`ReplyQueue`]).
//!
//! There is no ordering between shards, so **a multi-key command is not
//! atomic across shards**: each shard handles its keys when the operation
//! reaches it, each at its own time. Other connections can observe an
//! `MGET`, `MSET`, `DEL` or `EXISTS` half done (some keys deleted and others
//! not yet, or values read at different moments), and a key that expires
//! while the command is under way may count for one shard's part and not for
//! another's. **Within one shard a command is atomic**: the keys of that
//! shard travel in one operation, which its thread executes from start to
//! end without anything in between. Keys that share a hash tag are on one
//! shard, so a command on such keys alone is atomic as a whole.
//!
//! # Snapshots
//!
//! `BGSAVE` (or `SAVE`) is handled by the thread that receives it, which
//! becomes the *coordinator* of that snapshot. It claims the right to take
//! one (there is only ever one at a time, see
//! [`ServerState::begin_save`]), starts the snapshot of its own shard on the
//! spot, and appends an operation "start a snapshot" to the batch for every
//! other thread. Each thread writes the file of its shard and then reports
//! back to the coordinator, in a batch again; when all have reported, the
//! coordinator writes the manifest that makes the snapshot the current one.
//!
//! **What a snapshot shows.** Each shard's part is an exact image of that
//! shard at one instant: the instant its thread started the snapshot. Those
//! instants are not the same for all shards, because the request travels to
//! the other threads like any other operation. So a snapshot is consistent
//! per shard, not across shards: of two writes to keys of different shards
//! that were made while the snapshot was starting, it can contain the later
//! one and not the earlier one. One guarantee does hold across shards,
//! because the request to start is queued behind the operations dispatched
//! before it and ahead of those dispatched after it: **of the commands
//! received by the coordinating thread (those of the connection that sent
//! `BGSAVE`, and of the other connections of that thread), the snapshot
//! contains the effects of exactly those dispatched before the `BGSAVE`**,
//! whatever shard their keys are on. Writes received by other threads at
//! about that time may or may not be included, shard by shard.
//!
//! This module does no I/O and knows nothing about threads or rings: a batch
//! is plain data, and the caller moves it. That keeps the routing testable on
//! any host, with any interleaving. Writing the files is the caller's
//! business as well: the store is told to begin
//! ([`ServerStore::begin_snapshot`]) and the caller reports the outcome
//! ([`Dispatcher::shard_saved`], [`Dispatcher::save_committed`]).

use std::ops::Range;
use std::sync::Arc;

use shardcoredb_resp::{Parsed, Parser, Request, encode};
use shardcoredb_storage::{CleanerStats, HashMapStore, LogStats, ShardStore, Sweep};
use xxhash_rust::xxh3::xxh3_64_with_seed;

use crate::command::{self, Command, Engine, Routing};
use crate::info::{ServerState, ShardStats, StatsReply};
use crate::replies::{Body, Elements, ReplyQueue};
use crate::snapshot::ShardFile;

/// Seed of the hash that assigns keys to shards.
///
/// The storage engine indexes the keys of a shard by their unseeded xxh3
/// hash. If shards were chosen by that same hash, all keys of a shard would
/// agree in some of its bits (with a power-of-two number of shards, the low
/// ones) and the index would have that much less to tell keys apart with. A
/// seed makes the two hashes independent.
pub const SHARD_SEED: u64 = 0x6f76_6572_6b69_6c6c;

/// Identifies how keys are assigned to shards, for the snapshot manifest:
/// the hash, its seed and the hash-tag rule. A snapshot taken with another
/// assignment is loaded by reading every file and placing every key anew
/// (see [`crate::snapshot::load_shard`]).
///
/// Snapshots written before hash tags were introduced carry [`SHARD_SEED`]
/// here; this value differs from it, so such a snapshot is placed key by key,
/// and a key with a hash tag lands on the shard that owns it now.
pub const SHARD_LAYOUT: u64 = SHARD_SEED ^ (1 << 63);

/// The part of `key` that decides its shard: the hash tag if it has one,
/// else the whole key.
///
/// The rule is that of Redis Cluster: if the key contains a `{`, and a `}`
/// follows it with at least one byte in between, the bytes between the
/// first `{` and the first `}` after it are the tag. `{a}x` and `{a}y` have
/// the tag `a`; `{}a`, `a{` and `a}b{` have none; in `{a}{b}` it is `a`, in
/// `{{a}}` it is `{a`.
pub fn hash_tag(key: &[u8]) -> &[u8] {
    if let Some(open) = key.iter().position(|&byte| byte == b'{') {
        let rest = &key[open + 1..];
        if let Some(close) = rest.iter().position(|&byte| byte == b'}')
            && close > 0
        {
            return &rest[..close];
        }
    }
    key
}

/// Requests whose keys are prefetched together (see
/// [`Dispatcher::prefetch`]): a pipeline of 16, as in the benchmark harness.
/// More would gain little, as a core keeps only so many cache misses in
/// flight, and would load lines that may be evicted again before use.
pub const PREFETCH_BATCH: usize = 16;

/// The shard that owns `key` when there are `shards` shards:
/// `xxh3(hash_tag(key)) % shards` (see [`hash_tag`]).
pub fn shard_of(key: &[u8], shards: usize) -> usize {
    if shards <= 1 {
        return 0;
    }
    (xxh3_64_with_seed(hash_tag(key), SHARD_SEED) % shards as u64) as usize
}

/// What the server needs from the store of a shard on top of the data
/// operations.
pub trait ServerStore: ShardStore {
    /// Bytes of memory the store uses, by its own accounting.
    fn used_memory(&self) -> usize {
        0
    }

    /// Keys that snapshots have serialized just before a change to them,
    /// rather than in their walk, since the store was created.
    fn snapshot_copied(&self) -> u64 {
        0
    }

    /// How often an operation had to wait for snapshot writes to complete
    /// before it could go on, since the store was created.
    fn snapshot_waits(&self) -> u64 {
        0
    }

    /// Live and dead bytes of the store's log and the segments it holds;
    /// all zero for a store without a log.
    fn log_stats(&self) -> LogStats {
        LogStats::default()
    }

    /// What the store's log cleaner has done since the store was created;
    /// all zero for a store without a log.
    fn cleaner_stats(&self) -> CleanerStats {
        CleanerStats::default()
    }

    /// One step of the store's log cleaner, which looks at about `budget`
    /// bytes of the log at the time `now_ms`. Returns `true` if the cleaner
    /// has more to do right away.
    fn clean(&mut self, budget: usize, now_ms: u64) -> bool {
        let _ = (budget, now_ms);
        false
    }

    /// Starts a snapshot of the store as it is at this moment, `now_ms`, as
    /// part of the snapshot of this generation. The store goes on serving
    /// operations; whoever drives it writes the image out and reports the
    /// outcome with [`Dispatcher::shard_saved`].
    ///
    /// Only called on a server whose [`ServerState`] has snapshots enabled.
    fn begin_snapshot(&mut self, generation: u64, now_ms: u64) {
        let _ = (generation, now_ms);
    }
}

impl ServerStore for HashMapStore {}

impl ServerStore for shardcoredb_storage::Engine {
    fn used_memory(&self) -> usize {
        self.memory_usage().total()
    }

    fn log_stats(&self) -> LogStats {
        shardcoredb_storage::Engine::log_stats(self)
    }

    fn cleaner_stats(&self) -> CleanerStats {
        shardcoredb_storage::Engine::cleaner_stats(self)
    }

    fn clean(&mut self, budget: usize, now_ms: u64) -> bool {
        shardcoredb_storage::Engine::clean(self, budget, now_ms).pending
    }
}

/// How writing the snapshot file of one shard ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardOutcome {
    pub generation: u64,
    /// The file, or `None` if it could not be written.
    pub file: Option<ShardFile>,
}

/// A snapshot whose shard files have all been dealt with; see
/// [`Dispatcher::take_finished_save`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinishedSave {
    pub generation: u64,
    /// When the snapshot was started, Unix time in milliseconds.
    pub started_ms: u64,
    /// The files, in shard order, or `None` if one of them failed.
    pub files: Option<Vec<ShardFile>>,
}

/// The snapshot a thread is coordinating.
#[derive(Debug)]
struct Saving {
    generation: u64,
    started_ms: u64,
    /// What each shard reported; `None` until it has.
    outcomes: Vec<Option<ShardOutcome>>,
    /// All shards have reported and the caller has been told.
    handed_over: bool,
    /// The `SAVE` commands waiting for the snapshot to be complete.
    waiters: Vec<Ticket>,
}

/// The reply to an `MSETNX` whose keys are on more than one shard.
const CROSS_SHARD: &str = "CROSSSLOT Keys in request don't hash to the same shard; give them \
     the same hash tag, as in {user1}:a and {user1}:b";

/// The commands that are about the server as a whole, not about a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServerCommand {
    Debug,
    Dbsize,
    Info,
    Bgsave,
    Save,
    Lastsave,
}

impl ServerCommand {
    fn parse(name: &[u8]) -> Option<Self> {
        let is = |command: &str| name.eq_ignore_ascii_case(command.as_bytes());
        Some(if is("DEBUG") {
            Self::Debug
        } else if is("DBSIZE") {
            Self::Dbsize
        } else if is("INFO") {
            Self::Info
        } else if is("BGSAVE") {
            Self::Bgsave
        } else if is("SAVE") {
            Self::Save
        } else if is("LASTSAVE") {
            Self::Lastsave
        } else {
            return None;
        })
    }
}

/// The figures of one shard.
fn stats_of(store: &impl ServerStore) -> ShardStats {
    let log = store.log_stats();
    let cleaner = store.cleaner_stats();
    ShardStats {
        keys: store.len() as u64,
        expiring: store.expiring() as u64,
        memory: store.used_memory() as u64,
        log_live: log.live_bytes as u64,
        log_dead: log.dead_bytes as u64,
        log_dead_closed: log.dead_closed_bytes as u64,
        log_dead_tail: log.dead_tail_bytes as u64,
        log_dead_open: log.dead_open_bytes as u64,
        log_segments: log.segments as u64,
        snapshot_copied: store.snapshot_copied(),
        snapshot_waits: store.snapshot_waits(),
        cleaner_segments: cleaner.segments,
        cleaner_copied_items: cleaner.copied_items,
        cleaner_copied_bytes: cleaner.copied_bytes,
        cleaner_expired_keys: cleaner.expired_keys,
    }
}

/// Where the result of a remote operation goes: a part of a reply slot of a
/// connection of the thread that sent the operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ticket {
    /// The connection, as numbered by the thread that owns it.
    pub conn: u32,
    /// Slot number in the connection's [`ReplyQueue`].
    pub slot: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OpKind {
    /// A complete command, as the request bytes received from the client.
    /// The result is its encoded reply.
    Command,
    /// The keys of one shard of a multi-key command, as a [`KeyList`]. The
    /// result is one part of the reply, see [`Multi`].
    Keys(Multi),
    /// The figures of the shard, for a `DBSIZE` or `INFO`.
    Stats,
    /// Start a snapshot; the bytes are its generation. There is no result:
    /// the outcome is reported much later, as a [`ShardOutcome`].
    Snapshot,
}

/// A command whose keys are split by shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Multi {
    /// The result is the elements of the keys, see [`Elements`].
    Mget,
    /// The result is the number of keys removed.
    Del,
    /// The result is the number of keys found.
    Exists,
    /// The list holds a value after each key. The result is empty if every
    /// pair was stored, or the error reply for the first that was not.
    Mset,
}

impl Multi {
    fn of(command: Command) -> Option<Self> {
        match command {
            Command::Mget => Some(Self::Mget),
            Command::Del => Some(Self::Del),
            Command::Exists => Some(Self::Exists),
            Command::Mset => Some(Self::Mset),
            _ => None,
        }
    }
}

/// The keys (and for `MSET` the values) one shard is sent of a multi-key
/// command: each preceded by its length (4 bytes, little-endian), and for
/// `MGET` each key also by its position in the command (4 bytes,
/// little-endian), before the length.
struct KeyList<'a> {
    rest: &'a [u8],
}

impl<'a> KeyList<'a> {
    fn push(out: &mut Vec<u8>, bytes: &[u8]) {
        let len = u32::try_from(bytes.len()).expect("an argument of 4 GiB or more");
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(bytes);
    }

    fn u32(&mut self) -> u32 {
        let Some((head, rest)) = self.rest.split_first_chunk::<4>() else {
            debug_assert!(false, "a key list ends early");
            self.rest = &[];
            return 0;
        };
        self.rest = rest;
        u32::from_le_bytes(*head)
    }

    fn bytes(&mut self) -> &'a [u8] {
        let len = (self.u32() as usize).min(self.rest.len());
        let (bytes, rest) = self.rest.split_at(len);
        self.rest = rest;
        bytes
    }

    fn is_empty(&self) -> bool {
        self.rest.is_empty()
    }
}

#[derive(Debug)]
struct Op {
    ticket: Ticket,
    kind: OpKind,
    /// The command or the key, in the batch's `data`.
    bytes: Range<usize>,
}

#[derive(Debug)]
enum Outcome {
    /// Encoded reply bytes, in the batch's `data`.
    Bytes(Range<usize>),
    /// Elements of an `MGET`, in the batch's `data`.
    Elements(Range<usize>),
    /// How many of the `keys` keys of a `DEL` or `EXISTS` count towards its
    /// reply.
    Count { found: u32, keys: u32 },
    /// Whether the `keys` pairs of an `MSET` were stored: an empty range if
    /// they were, else the error reply, in the batch's `data`.
    Status { error: Range<usize>, keys: u32 },
    /// The figures of the shard. Boxed: they are rare and much larger
    /// than the other outcomes, which every reply in a batch pays for.
    Stats(Box<ShardStats>),
}

#[derive(Debug)]
struct Reply {
    ticket: Ticket,
    outcome: Outcome,
}

/// What one thread hands to another in one go: operations to execute and
/// results of operations the other thread sent earlier.
#[derive(Debug, Default)]
pub struct Batch {
    /// Arguments of `ops` and reply bytes of `replies`.
    data: Vec<u8>,
    ops: Vec<Op>,
    replies: Vec<Reply>,
    /// Snapshot files the sending thread has finished, for the thread that
    /// coordinates the snapshot.
    saved: Vec<ShardOutcome>,
}

impl Batch {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.ops.is_empty() && self.replies.is_empty() && self.saved.is_empty()
    }

    /// Number of operations and results in the batch.
    pub fn len(&self) -> usize {
        self.ops.len() + self.replies.len() + self.saved.len()
    }

    /// Bytes of heap memory the batch holds on to, used or not.
    pub fn allocated_bytes(&self) -> usize {
        self.data.capacity()
            + self.ops.capacity() * size_of::<Op>()
            + self.replies.capacity() * size_of::<Reply>()
            + self.saved.capacity() * size_of::<ShardOutcome>()
    }

    /// Empties the batch, keeping its memory for reuse.
    pub fn clear(&mut self) {
        self.data.clear();
        self.ops.clear();
        self.replies.clear();
        self.saved.clear();
    }

    fn push_op(&mut self, kind: OpKind, ticket: Ticket, bytes: &[u8]) {
        let start = self.data.len();
        self.data.extend_from_slice(bytes);
        self.ops.push(Op {
            ticket,
            kind,
            bytes: start..self.data.len(),
        });
    }
}

/// One thread's shard, and the routing of that thread's requests.
#[derive(Debug)]
pub struct Dispatcher<S> {
    id: usize,
    shards: usize,
    engine: Engine<S>,
    /// Parses commands received from other threads.
    parser: Parser,
    /// The open batch for each thread (the entry for this thread stays
    /// empty).
    outgoing: Vec<Batch>,
    /// Operations sent to other threads whose results have not come back.
    awaiting: usize,
    /// Scratch space for the elements of the keys of this shard of an
    /// `MGET`, or the error of this shard's part of an `MSET`.
    element: Vec<u8>,
    /// Scratch space for a multi-key command: the shard of each key.
    owners: Vec<u32>,
    /// Scratch space for a multi-key command: for each shard, where its
    /// operation starts in the shard's batch, if it has keys.
    starts: Vec<Option<usize>>,
    /// What all threads of the server share.
    state: Arc<ServerState>,
    /// The snapshot this thread coordinates, if any.
    saving: Option<Saving>,
    /// The thread that coordinates the snapshot this thread's shard is part
    /// of.
    coordinator: usize,
}

impl<S: ServerStore> Dispatcher<S> {
    /// The dispatcher of thread `id` out of `shards`, owning `store` as
    /// shard `id`, of a server that takes no snapshots.
    ///
    /// # Panics
    ///
    /// If `id` is not below `shards`.
    pub fn new(id: usize, shards: usize, store: S) -> Self {
        let state = Arc::new(ServerState::new(0, false, None));
        Self::with_state(id, shards, store, state)
    }

    /// Like [`new`](Self::new), for a thread of a server whose threads share
    /// `state`.
    pub fn with_state(id: usize, shards: usize, store: S, state: Arc<ServerState>) -> Self {
        assert!(id < shards, "thread {id} out of {shards}");
        Self {
            id,
            shards,
            engine: Engine::new(store),
            parser: Parser::new(),
            outgoing: (0..shards).map(|_| Batch::new()).collect(),
            awaiting: 0,
            element: Vec::new(),
            owners: Vec::new(),
            starts: vec![None; shards],
            state,
            saving: None,
            coordinator: id,
        }
    }

    pub fn id(&self) -> usize {
        self.id
    }

    pub fn shards(&self) -> usize {
        self.shards
    }

    /// Sets the current time; see [`Engine::set_now_ms`].
    pub fn set_now_ms(&mut self, now_ms: u64) {
        self.engine.set_now_ms(now_ms);
    }

    pub fn store(&self) -> &S {
        self.engine.store()
    }

    pub fn store_mut(&mut self) -> &mut S {
        self.engine.store_mut()
    }

    /// What all threads of the server share.
    pub fn state(&self) -> &ServerState {
        &self.state
    }

    /// One step of the expiry sweep of this thread's shard; see
    /// [`Engine::sweep`].
    pub fn sweep(&mut self, budget: usize) -> Sweep {
        self.engine.sweep(budget)
    }

    /// One step of the log cleaner of this thread's shard; see
    /// [`ServerStore::clean`].
    pub fn clean(&mut self, budget: usize) -> bool {
        let now_ms = self.engine.now_ms();
        self.engine.store_mut().clean(budget, now_ms)
    }

    /// Number of operations sent to other threads and not yet answered.
    pub fn awaiting(&self) -> usize {
        self.awaiting
    }

    /// The open batch bound for thread `to`. The caller hands it over by
    /// swapping in an empty one.
    pub fn outgoing_mut(&mut self, to: usize) -> &mut Batch {
        &mut self.outgoing[to]
    }

    /// Handles one request of connection `conn`, whose replies are ordered by
    /// `queue`. `raw` is the request as received.
    ///
    /// The reply is either appended to the queue right away or announced to
    /// it as outstanding; in that case the operation is in an outgoing batch
    /// and its result must be passed to the queue when it comes back (see
    /// [`receive`](Self::receive)).
    pub fn dispatch(
        &mut self,
        conn: u32,
        queue: &mut ReplyQueue,
        request: Request<'_, '_>,
        raw: &[u8],
    ) {
        let Some(name) = request.name() else {
            return;
        };
        let (command, routing) = match Command::parse(name) {
            Some(command) => (command, command.routing(request.len())),
            None => match ServerCommand::parse(name) {
                Some(command) => return self.server_command(command, conn, queue, request),
                None => (Command::Ping, Routing::Anywhere),
            },
        };
        match routing {
            // Includes arity errors and unknown commands.
            Routing::Anywhere => self.engine.execute(request, queue.local()),
            Routing::Key => {
                let shard = shard_of(request.get(1).unwrap_or_default(), self.shards);
                self.execute_on(shard, conn, queue, request, raw);
            }
            Routing::OneShard => {
                let mut keys = request.args().skip(1).step_by(2);
                let shard = shard_of(keys.next().unwrap_or_default(), self.shards);
                if keys.all(|key| shard_of(key, self.shards) == shard) {
                    self.execute_on(shard, conn, queue, request, raw);
                } else {
                    encode::error(queue.local(), CROSS_SHARD);
                }
            }
            Routing::EachKey => match Multi::of(command) {
                Some(multi) => self.each_key(conn, queue, request, multi),
                None => {
                    debug_assert!(false, "{command:?} is not split by key");
                    self.engine.execute(request, queue.local());
                }
            },
        }
    }

    /// Executes a whole command on `shard`: at once if that is this
    /// thread's, else by sending it there.
    fn execute_on(
        &mut self,
        shard: usize,
        conn: u32,
        queue: &mut ReplyQueue,
        request: Request<'_, '_>,
        raw: &[u8],
    ) {
        if shard == self.id {
            self.engine.execute(request, queue.local());
        } else {
            let ticket = Ticket {
                conn,
                slot: queue.pending(),
            };
            self.send(shard, OpKind::Command, ticket, raw);
        }
    }

    /// Starts loading, for the keys among `keys` that belong to this
    /// thread's shard, the parts of the store that requests on them will
    /// read: first the index for all of them, then the items. Requests
    /// handled together, as a pipeline or a batch from another thread, then
    /// wait for memory once or twice in all instead of up to three times
    /// each. Changes nothing; see [`ShardStore::prefetch_index`].
    pub fn prefetch(&self, keys: &[&[u8]]) {
        let store = self.engine.store();
        let mut local = 0u64;
        for (i, key) in keys.iter().take(64).enumerate() {
            if self.shards == 1 || shard_of(key, self.shards) == self.id {
                store.prefetch_index(key);
                local |= 1 << i;
            }
        }
        for (i, key) in keys.iter().take(64).enumerate() {
            if local >> i & 1 != 0 {
                store.prefetch_item(key);
            }
        }
    }

    fn send(&mut self, shard: usize, kind: OpKind, ticket: Ticket, bytes: &[u8]) {
        self.outgoing[shard].push_op(kind, ticket, bytes);
        self.awaiting += 1;
    }

    /// `MGET`, `MSET`, `DEL` or `EXISTS` with several keys, split by shard:
    /// the keys of this thread's shard are handled at once, and every other
    /// shard that owns some of the keys gets one operation with all of them.
    /// The reply is put together from one part per shard.
    ///
    /// The command is **not atomic across shards**: each shard handles its
    /// keys at its own time, in between whatever else it is doing. Other
    /// connections can see some keys of a `DEL` gone and others still there,
    /// and an `MGET` or `EXISTS` can combine states of different moments.
    /// It is atomic within each shard, and when all keys belong to this
    /// thread's shard the command is executed in one go.
    fn each_key(
        &mut self,
        conn: u32,
        queue: &mut ReplyQueue,
        request: Request<'_, '_>,
        multi: Multi,
    ) {
        // `MSET` names a key in every other argument.
        let step = if multi == Multi::Mset { 2 } else { 1 };
        self.owners.clear();
        let mut all_local = true;
        for key in request.args().skip(1).step_by(step) {
            let shard = shard_of(key, self.shards);
            all_local &= shard == self.id;
            self.owners.push(shard as u32);
        }
        if all_local {
            return self.engine.execute(request, queue.local());
        }

        // One pass over the keys appends each to the operation of its
        // shard. Every shard has a batch of its own, so the operations can
        // all be open at the same time.
        // The keys of this shard, and how many of them count.
        let (mut local, mut found) = (0u32, 0u32);
        self.element.clear();
        let mut args = request.args().skip(1);
        for (position, &shard) in self.owners.iter().enumerate() {
            let key = args.next().unwrap_or_default();
            let value = if multi == Multi::Mset {
                args.next().unwrap_or_default()
            } else {
                &[]
            };
            let shard = shard as usize;
            if shard == self.id {
                local += 1;
                match multi {
                    Multi::Mget => {
                        let start = Elements::begin(&mut self.element, position as u32);
                        self.engine.mget_element(key, &mut self.element);
                        Elements::end(&mut self.element, start);
                    }
                    Multi::Del => found += u32::from(self.engine.del_key(key)),
                    Multi::Exists => found += u32::from(self.engine.exists_key(key)),
                    Multi::Mset => {
                        // A shard that fails to store a pair stores none of
                        // the pairs after it.
                        if self.element.is_empty()
                            && let Err(error) = self.engine.mset_pair(key, value)
                        {
                            command::store_error(&mut self.element, error);
                        }
                    }
                }
                continue;
            }
            let data = &mut self.outgoing[shard].data;
            if self.starts[shard].is_none() {
                self.starts[shard] = Some(data.len());
            }
            if multi == Multi::Mget {
                data.extend_from_slice(&(position as u32).to_le_bytes());
            }
            KeyList::push(data, key);
            if multi == Multi::Mset {
                KeyList::push(data, value);
            }
        }

        let keys = self.owners.len();
        let slot = match multi {
            Multi::Mget => queue.mget(keys),
            Multi::Del | Multi::Exists => queue.count(keys),
            Multi::Mset => queue.status(keys),
        };
        let ticket = Ticket { conn, slot };
        for (shard, start) in self.starts.iter_mut().enumerate() {
            let Some(start) = start.take() else {
                continue;
            };
            let batch = &mut self.outgoing[shard];
            batch.ops.push(Op {
                ticket,
                kind: OpKind::Keys(multi),
                bytes: start..batch.data.len(),
            });
            self.awaiting += 1;
        }
        if local > 0 {
            let body = match multi {
                Multi::Mget => Body::Elements(&self.element),
                Multi::Del | Multi::Exists => Body::Count { found, keys: local },
                Multi::Mset => Body::Status {
                    error: &self.element,
                    keys: local,
                },
            };
            queue.complete(slot, body);
        }
    }

    /// Executes the keys of one shard of a multi-key command, listed in
    /// `keys`, and appends the result to `out`.
    fn execute_keys(
        engine: &mut Engine<S>,
        multi: Multi,
        keys: &[u8],
        out: &mut Vec<u8>,
    ) -> Outcome {
        let mut keys = KeyList { rest: keys };
        let start = out.len();
        let (mut handled, mut found) = (0u32, 0u32);
        while !keys.is_empty() {
            handled += 1;
            match multi {
                Multi::Mget => {
                    let position = keys.u32();
                    let key = keys.bytes();
                    let element = Elements::begin(out, position);
                    engine.mget_element(key, out);
                    Elements::end(out, element);
                }
                Multi::Del => found += u32::from(engine.del_key(keys.bytes())),
                Multi::Exists => found += u32::from(engine.exists_key(keys.bytes())),
                Multi::Mset => {
                    let (key, value) = (keys.bytes(), keys.bytes());
                    // A shard that fails to store a pair stores none of the
                    // pairs after it.
                    if out.len() == start
                        && let Err(error) = engine.mset_pair(key, value)
                    {
                        command::store_error(out, error);
                    }
                }
            }
        }
        match multi {
            Multi::Mget => Outcome::Elements(start..out.len()),
            Multi::Del | Multi::Exists => Outcome::Count {
                found,
                keys: handled,
            },
            Multi::Mset => Outcome::Status {
                error: start..out.len(),
                keys: handled,
            },
        }
    }

    /// A command about the server as a whole.
    fn server_command(
        &mut self,
        command: ServerCommand,
        conn: u32,
        queue: &mut ReplyQueue,
        request: Request<'_, '_>,
    ) {
        let args = request.len();
        match command {
            ServerCommand::Debug => self.debug(queue.local(), request),
            ServerCommand::Dbsize if args == 1 => self.gather(conn, queue, StatsReply::Dbsize),
            ServerCommand::Dbsize => command::wrong_arity(queue.local(), "dbsize"),
            ServerCommand::Info => {
                let now_ms = self.engine.now_ms();
                let sections = request.args().skip(1);
                let reply = StatsReply::info(&self.state, self.shards, now_ms, sections);
                self.gather(conn, queue, reply);
            }
            ServerCommand::Lastsave if args == 1 => {
                encode::integer(queue.local(), self.state.last_save_s() as i64);
            }
            ServerCommand::Lastsave => command::wrong_arity(queue.local(), "lastsave"),
            ServerCommand::Bgsave => match (request.get(1), args) {
                (None, _) => self.save(conn, queue, false),
                // `SCHEDULE` asks Redis to wait for a rewrite of its
                // append-only file, which does not exist here.
                (Some(option), 2) if option.eq_ignore_ascii_case(b"SCHEDULE") => {
                    self.save(conn, queue, false);
                }
                (Some(_), 2) => encode::error(queue.local(), "ERR syntax error"),
                _ => command::wrong_arity(queue.local(), "bgsave"),
            },
            ServerCommand::Save if args == 1 => self.save(conn, queue, true),
            ServerCommand::Save => command::wrong_arity(queue.local(), "save"),
        }
    }

    /// `DBSIZE` and `INFO`: asks every shard for its figures; `reply` turns
    /// their sum into the reply. Like a multi-key command, this is not one
    /// instant across shards: each shard answers when the question reaches
    /// it.
    fn gather(&mut self, conn: u32, queue: &mut ReplyQueue, reply: StatsReply) {
        let own = stats_of(self.engine.store());
        if self.shards == 1 {
            return reply.render(&own, queue.local());
        }
        let slot = queue.stats(self.shards, reply);
        for shard in 0..self.shards {
            if shard == self.id {
                queue.complete(slot, Body::Stats(own));
            } else {
                self.send(shard, OpKind::Stats, Ticket { conn, slot }, &[]);
            }
        }
    }

    /// `BGSAVE`, and `SAVE` if `wait`: starts a snapshot of every shard,
    /// with this thread as its coordinator. `BGSAVE` is answered at once,
    /// `SAVE` when the snapshot is complete (or has failed); unlike in
    /// Redis, other commands are served in the meantime.
    ///
    /// See the module documentation for what the snapshot contains.
    fn save(&mut self, conn: u32, queue: &mut ReplyQueue, wait: bool) {
        if !self.state.snapshots_enabled() {
            return encode::error(
                queue.local(),
                "ERR snapshots are disabled: the server was started without --snapshot-dir",
            );
        }
        let now_ms = self.engine.now_ms();
        let Some(generation) = self.state.begin_save(now_ms) else {
            return encode::error(queue.local(), "ERR Background save already in progress");
        };
        let mut saving = Saving {
            generation,
            started_ms: now_ms,
            outcomes: vec![None; self.shards],
            handed_over: false,
            waiters: Vec::new(),
        };
        if wait {
            let ticket = Ticket {
                conn,
                slot: queue.pending(),
            };
            saving.waiters.push(ticket);
        } else {
            encode::simple_string(queue.local(), "Background saving started");
        }
        self.saving = Some(saving);

        // The other shards start when this reaches them: behind everything
        // this thread has sent them so far, ahead of everything it sends
        // from now on.
        let ticket = Ticket { conn: 0, slot: 0 };
        for shard in (0..self.shards).filter(|&shard| shard != self.id) {
            self.outgoing[shard].push_op(OpKind::Snapshot, ticket, &generation.to_le_bytes());
        }
        self.coordinator = self.id;
        self.engine.store_mut().begin_snapshot(generation, now_ms);
    }

    /// Reports that the snapshot file of this thread's shard has been
    /// written, or could not be. The report goes to the thread that
    /// coordinates the snapshot.
    pub fn shard_saved(&mut self, outcome: ShardOutcome) {
        if self.coordinator == self.id {
            self.record(self.id, outcome);
        } else {
            self.outgoing[self.coordinator].saved.push(outcome);
        }
    }

    fn record(&mut self, shard: usize, outcome: ShardOutcome) {
        match &mut self.saving {
            Some(saving) if saving.generation == outcome.generation => {
                saving.outcomes[shard] = Some(outcome);
            }
            _ => debug_assert!(false, "{outcome:?} for a snapshot this thread does not run"),
        }
    }

    /// On the coordinating thread: the snapshot whose shards have all
    /// reported, once. The caller commits it (or cleans up after it, if a
    /// shard failed) and then calls [`save_committed`](Self::save_committed).
    pub fn take_finished_save(&mut self) -> Option<FinishedSave> {
        let saving = self.saving.as_mut()?;
        if saving.handed_over || saving.outcomes.iter().any(Option::is_none) {
            return None;
        }
        saving.handed_over = true;
        let files = saving
            .outcomes
            .iter()
            .map(|outcome| outcome.and_then(|outcome| outcome.file))
            .collect();
        Some(FinishedSave {
            generation: saving.generation,
            started_ms: saving.started_ms,
            files,
        })
    }

    /// Ends the snapshot this thread coordinates: `keys` is the number of
    /// keys in it if it is now the current one, `None` if it failed.
    /// Another snapshot can be started from here on.
    ///
    /// Returns the reply to the `SAVE` commands that waited for it and
    /// where it goes; the caller completes those slots
    /// ([`ReplyQueue::complete`]).
    pub fn save_committed(&mut self, keys: Option<u64>) -> (&'static [u8], Vec<Ticket>) {
        let Some(saving) = self.saving.take() else {
            debug_assert!(false, "no snapshot to end");
            return (b"", Vec::new());
        };
        let committed = keys.map(|keys| (saving.generation, self.shards, keys));
        self.state.end_save(committed, crate::info::unix_time_ms());
        let reply: &[u8] = if keys.is_some() {
            b"+OK\r\n"
        } else {
            b"-ERR the snapshot could not be written; see the server's error output\r\n"
        };
        (reply, saving.waiters)
    }

    /// `DEBUG CORE`: the number of the thread serving this connection.
    /// `DEBUG SHARD key`: the number of the shard (and thread) that owns
    /// `key`. Tools use the two to choose keys that are, or are not, local to
    /// a connection.
    /// `DEBUG KEYS`: the number of keys stored in the shard of the thread
    /// serving this connection, including expired keys that have not been
    /// removed yet. Tests use it to watch the expiry sweep.
    fn debug(&self, out: &mut Vec<u8>, request: Request<'_, '_>) {
        match (request.get(1), request.len()) {
            (None, _) => command::wrong_arity(out, "debug"),
            (Some(sub), 2) if sub.eq_ignore_ascii_case(b"CORE") => {
                encode::integer(out, self.id as i64);
            }
            (Some(sub), 2) if sub.eq_ignore_ascii_case(b"KEYS") => {
                encode::integer(out, self.engine.store().len() as i64);
            }
            (Some(sub), 3) if sub.eq_ignore_ascii_case(b"SHARD") => {
                let key = request.get(2).unwrap_or_default();
                encode::integer(out, shard_of(key, self.shards) as i64);
            }
            (Some(sub), _) => command::unknown_subcommand(out, "DEBUG", sub),
        }
    }

    /// Handles a batch received from thread `from`, then empties it.
    ///
    /// Each result in the batch is passed to `deliver`, which must give it to
    /// the [`ReplyQueue`] of the connection named by the ticket
    /// ([`ReplyQueue::complete`]). Each operation in the batch is executed on
    /// this thread's shard, and its result is appended to the batch bound for
    /// `from`.
    pub fn receive(
        &mut self,
        from: usize,
        batch: &mut Batch,
        mut deliver: impl FnMut(Ticket, Body<'_>),
    ) {
        for reply in &batch.replies {
            let body = match &reply.outcome {
                Outcome::Bytes(bytes) => Body::Bytes(&batch.data[bytes.clone()]),
                Outcome::Elements(bytes) => Body::Elements(&batch.data[bytes.clone()]),
                &Outcome::Count { found, keys } => Body::Count { found, keys },
                Outcome::Status { error, keys } => Body::Status {
                    error: &batch.data[error.clone()],
                    keys: *keys,
                },
                Outcome::Stats(stats) => Body::Stats(**stats),
            };
            deliver(reply.ticket, body);
        }
        self.awaiting = self.awaiting.saturating_sub(batch.replies.len());
        for outcome in batch.saved.drain(..) {
            self.record(from, outcome);
        }

        for chunk in batch.ops.chunks(PREFETCH_BATCH) {
            self.receive_ops(from, chunk, &batch.data);
        }
        batch.clear();
    }

    /// Executes operations received from thread `from`, after starting to
    /// load what they will read (see [`prefetch`](Self::prefetch)).
    fn receive_ops(&mut self, from: usize, ops: &[Op], data: &[u8]) {
        if ops.len() > 1 {
            let mut keys: [&[u8]; PREFETCH_BATCH] = [&[]; PREFETCH_BATCH];
            let mut n = 0;
            for op in ops {
                let bytes = &data[op.bytes.clone()];
                let key = match op.kind {
                    OpKind::Command => match self.parser.parse(bytes) {
                        Ok(Parsed::Request(request)) => request.get(1),
                        _ => None,
                    },
                    // A list of keys, often more than one batch holds;
                    // its keys are read one after another anyway.
                    OpKind::Keys(_) | OpKind::Stats | OpKind::Snapshot => None,
                };
                if let Some(key) = key {
                    keys[n] = key;
                    n += 1;
                }
            }
            self.prefetch(&keys[..n]);
        }
        let back = &mut self.outgoing[from];
        for op in ops {
            let bytes = &data[op.bytes.clone()];
            let start = back.data.len();
            let outcome = match op.kind {
                OpKind::Command => {
                    match self.parser.parse(bytes) {
                        Ok(Parsed::Request(request)) => {
                            self.engine.execute(request, &mut back.data);
                        }
                        // The sending thread parsed these very bytes.
                        _ => encode::error(&mut back.data, "ERR internal error: bad request"),
                    }
                    Outcome::Bytes(start..back.data.len())
                }
                OpKind::Keys(multi) => {
                    Self::execute_keys(&mut self.engine, multi, bytes, &mut back.data)
                }
                OpKind::Stats => Outcome::Stats(Box::new(stats_of(self.engine.store()))),
                OpKind::Snapshot => {
                    let generation = <[u8; 8]>::try_from(bytes).map(u64::from_le_bytes);
                    debug_assert!(generation.is_ok(), "malformed snapshot request");
                    if let Ok(generation) = generation {
                        self.coordinator = from;
                        let now_ms = self.engine.now_ms();
                        self.engine.store_mut().begin_snapshot(generation, now_ms);
                    }
                    continue;
                }
            };
            back.replies.push(Reply {
                ticket: op.ticket,
                outcome,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use shardcoredb_storage::HashMapStore;

    use super::*;

    /// Two keys per shard for `shards` shards: `keys[shard]`.
    fn keys_by_shard(shards: usize) -> Vec<[String; 2]> {
        let mut found: Vec<Vec<String>> = vec![Vec::new(); shards];
        for i in 0.. {
            let key = format!("key:{i}");
            let shard = shard_of(key.as_bytes(), shards);
            if found[shard].len() < 2 {
                found[shard].push(key);
            }
            if found.iter().all(|keys| keys.len() == 2) {
                break;
            }
        }
        found
            .into_iter()
            .map(|keys| <[String; 2]>::try_from(keys).unwrap())
            .collect()
    }

    fn dispatch<S: ServerStore>(
        dispatcher: &mut Dispatcher<S>,
        queue: &mut ReplyQueue,
        argv: &[&[u8]],
    ) {
        let mut raw = Vec::new();
        encode::command(&mut raw, argv);
        let mut parser = Parser::new();
        let Parsed::Request(request) = parser.parse(&raw).unwrap() else {
            panic!("incomplete request");
        };
        dispatcher.dispatch(7, queue, request, &raw);
    }

    /// Moves the open batch from `from` to `to` and lets `to` handle it,
    /// delivering results to `queue` (the only connection in these tests).
    fn hand_over<S: ServerStore>(
        from: &mut Dispatcher<S>,
        to: &mut Dispatcher<S>,
        queue: &mut ReplyQueue,
    ) {
        let mut batch = std::mem::take(from.outgoing_mut(to.id()));
        to.receive(from.id(), &mut batch, |ticket, body| {
            assert_eq!(ticket.conn, 7);
            queue.complete(ticket.slot, body);
        });
        assert!(batch.is_empty());
    }

    fn ready(queue: &mut ReplyQueue) -> String {
        String::from_utf8(std::mem::take(queue.ready_mut())).unwrap()
    }

    #[test]
    fn shards_are_stable_and_in_range() {
        assert_eq!(shard_of(b"anything", 1), 0);
        assert_eq!(shard_of(b"anything", 0), 0);
        for shards in [2, 3, 7, 64] {
            let mut used = vec![false; shards];
            for i in 0..2000 {
                let key = format!("k{i}");
                let shard = shard_of(key.as_bytes(), shards);
                assert_eq!(shard, shard_of(key.as_bytes(), shards));
                used[shard] = true;
            }
            assert!(used.iter().all(|&used| used), "{shards} shards");
        }
        // The assignment must never change: it decides where existing keys
        // are looked for.
        let pinned: Vec<usize> = [&b""[..], b"a", b"key:1", b"user:1000:session"]
            .iter()
            .flat_map(|key| [2, 3, 8, 13].map(|shards| shard_of(key, shards)))
            .collect();
        assert_eq!(pinned, [1, 2, 3, 12, 0, 1, 4, 4, 0, 2, 2, 4, 1, 2, 5, 0]);
    }

    #[test]
    fn local_keys_are_answered_at_once() {
        let keys = keys_by_shard(2);
        let mut d0 = Dispatcher::new(0, 2, HashMapStore::new());
        let mut queue = ReplyQueue::new();
        let key = keys[0][0].as_bytes();
        dispatch(&mut d0, &mut queue, &[b"SET", key, b"v"]);
        dispatch(&mut d0, &mut queue, &[b"GET", key]);
        dispatch(&mut d0, &mut queue, &[b"PING"]);
        assert!(queue.is_settled());
        assert_eq!(d0.awaiting(), 0);
        assert!(d0.outgoing_mut(1).is_empty());
        assert_eq!(ready(&mut queue), "+OK\r\n$1\r\nv\r\n+PONG\r\n");
    }

    #[test]
    fn remote_keys_take_a_round_trip_and_replies_stay_in_order() {
        let keys = keys_by_shard(2);
        let mut d0 = Dispatcher::new(0, 2, HashMapStore::new());
        let mut d1 = Dispatcher::new(1, 2, HashMapStore::new());
        let mut queue = ReplyQueue::new();
        let remote = keys[1][0].as_bytes();
        let local = keys[0][0].as_bytes();

        dispatch(&mut d0, &mut queue, &[b"SET", remote, b"far"]);
        dispatch(&mut d0, &mut queue, &[b"SET", local, b"near"]);
        dispatch(&mut d0, &mut queue, &[b"GET", remote]);
        dispatch(&mut d0, &mut queue, &[b"GET", local]);
        dispatch(&mut d0, &mut queue, &[b"DEL", remote]);
        assert_eq!(ready(&mut queue), "");
        assert_eq!(d0.awaiting(), 3);
        assert_eq!(d0.outgoing_mut(1).len(), 3);

        hand_over(&mut d0, &mut d1, &mut queue);
        // Executed on the other shard; nothing has come back yet.
        assert_eq!(ready(&mut queue), "");
        assert_eq!((d0.store().len(), d1.store().len()), (1, 0));

        hand_over(&mut d1, &mut d0, &mut queue);
        assert_eq!(
            ready(&mut queue),
            "+OK\r\n+OK\r\n$3\r\nfar\r\n$4\r\nnear\r\n:1\r\n"
        );
        assert!(queue.is_settled());
        assert_eq!(d0.awaiting(), 0);
    }

    #[test]
    fn mget_and_del_are_split_per_key_and_gathered() {
        let keys = keys_by_shard(3);
        let mut d: Vec<_> = (0..3)
            .map(|id| Dispatcher::new(id, 3, HashMapStore::new()))
            .collect();
        let mut queue = ReplyQueue::new();
        let [a, b, c] = [&keys[0][0], &keys[1][0], &keys[2][0]].map(|key| key.as_bytes());
        let missing = keys[2][1].as_bytes();

        let (d0, rest) = d.split_first_mut().unwrap();
        let (d1, rest) = rest.split_first_mut().unwrap();
        let d2 = &mut rest[0];

        for (key, value) in [(a, &b"1"[..]), (b, b"2"), (c, b"3")] {
            dispatch(d0, &mut queue, &[b"SET", key, value]);
        }
        dispatch(d0, &mut queue, &[b"MGET", c, a, missing, b, c]);
        dispatch(d0, &mut queue, &[b"DEL", b, missing, a, c, b]);
        dispatch(d0, &mut queue, &[b"MGET", a, b, c]);

        // The two other shards answer in the "wrong" order.
        hand_over(d0, d2, &mut queue);
        hand_over(d2, d0, &mut queue);
        assert_eq!(ready(&mut queue), "+OK\r\n");
        hand_over(d0, d1, &mut queue);
        hand_over(d1, d0, &mut queue);
        assert_eq!(
            ready(&mut queue),
            "+OK\r\n+OK\r\n\
             *5\r\n$1\r\n3\r\n$1\r\n1\r\n$-1\r\n$1\r\n2\r\n$1\r\n3\r\n\
             :3\r\n\
             *3\r\n$-1\r\n$-1\r\n$-1\r\n"
        );
        assert!(queue.is_settled());
        assert_eq!(d0.awaiting(), 0);
    }

    #[test]
    fn hash_tags_decide_the_shard() {
        assert_eq!(hash_tag(b"{user:1}:name"), b"user:1");
        assert_eq!(hash_tag(b"x{a}y{b}"), b"a");
        assert_eq!(hash_tag(b"{{a}}"), b"{a");
        for key in [&b"plain"[..], b"{}a", b"a{", b"a}b{", b"{", b"}{", b""] {
            assert_eq!(hash_tag(key), key);
        }
        for shards in [2, 3, 8, 13] {
            let owner = shard_of(b"user:1", shards);
            for key in [
                &b"{user:1}"[..],
                b"{user:1}:name",
                b"a{user:1}b",
                b"{user:1}{x}",
            ] {
                assert_eq!(shard_of(key, shards), owner, "{shards} shards");
            }
        }
        // Keys without a tag keep their shard: see
        // `shards_are_stable_and_in_range`.
    }

    /// The operations in the open batch from `from` to `to`, by kind.
    fn kinds(from: &mut Dispatcher<HashMapStore>, to: usize) -> Vec<OpKind> {
        from.outgoing_mut(to).ops.iter().map(|op| op.kind).collect()
    }

    #[test]
    fn a_multi_key_command_sends_one_operation_per_shard() {
        let keys = keys_by_shard(3);
        let mut d: Vec<_> = (0..3)
            .map(|id| Dispatcher::new(id, 3, HashMapStore::new()))
            .collect();
        let mut queue = ReplyQueue::new();
        let (d0, rest) = d.split_first_mut().unwrap();
        let (d1, rest) = rest.split_first_mut().unwrap();
        let d2 = &mut rest[0];
        let [a0, a1, b0, b1, c0, c1] = [
            &keys[0][0],
            &keys[0][1],
            &keys[1][0],
            &keys[1][1],
            &keys[2][0],
            &keys[2][1],
        ]
        .map(|key| key.as_bytes());

        dispatch(
            d0,
            &mut queue,
            &[b"MSET", b0, b"1", a0, b"2", c0, b"3", b1, b"4", a1, b"5"],
        );
        dispatch(d0, &mut queue, &[b"MGET", b1, c1, a0, b0, c0, a1, b0]);
        dispatch(d0, &mut queue, &[b"EXISTS", b0, b1, c0, c1, a0]);
        dispatch(d0, &mut queue, &[b"DEL", b0, b1, c1, a1]);
        // This shard's keys were handled at once.
        assert_eq!(d0.store().len(), 1);
        let ops = [Multi::Mset, Multi::Mget, Multi::Exists, Multi::Del].map(OpKind::Keys);
        assert_eq!(kinds(d0, 1), ops);
        assert_eq!(kinds(d0, 2), ops);
        assert_eq!(d0.awaiting(), 8);

        for other in [&mut *d2, &mut *d1] {
            hand_over(d0, other, &mut queue);
            // One result per operation.
            assert_eq!(other.outgoing_mut(0).replies.len(), 4);
            hand_over(other, d0, &mut queue);
        }
        assert_eq!(
            ready(&mut queue),
            "+OK\r\n\
             *7\r\n$1\r\n4\r\n$-1\r\n$1\r\n2\r\n$1\r\n1\r\n$1\r\n3\r\n$1\r\n5\r\n$1\r\n1\r\n\
             :4\r\n:3\r\n"
        );
        assert_eq!(
            (d0.store().len(), d1.store().len(), d2.store().len()),
            (1, 0, 1)
        );
        assert!(queue.is_settled());
        assert_eq!(d0.awaiting(), 0);
    }

    #[test]
    fn keys_with_one_hash_tag_need_no_other_shard() {
        let mut d0 = Dispatcher::new(0, 4, HashMapStore::new());
        let mut queue = ReplyQueue::new();
        // A tag of this shard.
        let tag = (0..)
            .map(|i| format!("{{t{i}}}"))
            .find(|tag| shard_of(tag.as_bytes(), 4) == 0)
            .unwrap();
        let key = |name: &str| format!("{tag}{name}").into_bytes();
        let [a, b, c] = [key("a"), key(":b"), key("c")];
        dispatch(
            &mut d0,
            &mut queue,
            &[b"MSET", &a, b"1", &b, b"2", &c, b"3"],
        );
        dispatch(&mut d0, &mut queue, &[b"MSETNX", &a, b"x", &c, b"y"]);
        dispatch(&mut d0, &mut queue, &[b"MGET", &c, &b, &a]);
        dispatch(&mut d0, &mut queue, &[b"DEL", &a, &b]);
        dispatch(&mut d0, &mut queue, &[b"EXISTS", &a, &b, &c]);
        assert_eq!(d0.awaiting(), 0);
        assert!((1..4).all(|to| d0.outgoing_mut(to).is_empty()));
        assert_eq!(
            ready(&mut queue),
            "+OK\r\n:0\r\n*3\r\n$1\r\n3\r\n$1\r\n2\r\n$1\r\n1\r\n:2\r\n:1\r\n"
        );
    }

    #[test]
    fn msetnx_runs_on_the_one_shard_of_its_keys() {
        let keys = keys_by_shard(2);
        let mut d0 = Dispatcher::new(0, 2, HashMapStore::new());
        let mut d1 = Dispatcher::new(1, 2, HashMapStore::new());
        let mut queue = ReplyQueue::new();
        let [a0, b0, b1] = [&keys[0][0], &keys[1][0], &keys[1][1]].map(|key| key.as_bytes());

        // Keys of two shards: refused, nothing stored.
        dispatch(&mut d0, &mut queue, &[b"MSETNX", a0, b"1", b0, b"2"]);
        assert!(ready(&mut queue).starts_with("-CROSSSLOT "));
        // All keys on the other shard: executed there as a whole.
        dispatch(&mut d0, &mut queue, &[b"MSETNX", b0, b"1", b1, b"2"]);
        dispatch(&mut d0, &mut queue, &[b"MSETNX", b1, b"3", b0, b"4"]);
        dispatch(&mut d0, &mut queue, &[b"MSETNX", a0, b"5"]);
        assert_eq!(kinds(&mut d0, 1), [OpKind::Command, OpKind::Command]);
        hand_over(&mut d0, &mut d1, &mut queue);
        hand_over(&mut d1, &mut d0, &mut queue);
        assert_eq!(ready(&mut queue), ":1\r\n:0\r\n:1\r\n");
        assert_eq!((d0.store().len(), d1.store().len()), (1, 2));
    }

    #[test]
    fn exists_is_split_per_key_and_counts_duplicates() {
        let keys = keys_by_shard(3);
        let mut d: Vec<_> = (0..3)
            .map(|id| Dispatcher::new(id, 3, HashMapStore::new()))
            .collect();
        let mut queue = ReplyQueue::new();
        let [a, b, c] = [&keys[0][0], &keys[1][0], &keys[2][0]].map(|key| key.as_bytes());
        let missing = keys[1][1].as_bytes();
        let (d0, rest) = d.split_first_mut().unwrap();
        let (d1, rest) = rest.split_first_mut().unwrap();
        let d2 = &mut rest[0];

        for key in [a, b, c] {
            dispatch(d0, &mut queue, &[b"SET", key, b"v"]);
        }
        dispatch(d0, &mut queue, &[b"EXISTS", a, b, missing, c, b, a, a]);
        dispatch(d0, &mut queue, &[b"exists", b]);
        dispatch(d0, &mut queue, &[b"EXISTS", missing, missing]);
        // One operation per other shard a command has keys on.
        assert_eq!(d0.awaiting(), 2 + 2 + 1 + 1);
        for other in [d1, d2] {
            hand_over(d0, other, &mut queue);
            hand_over(other, d0, &mut queue);
        }
        assert_eq!(ready(&mut queue), "+OK\r\n+OK\r\n+OK\r\n:6\r\n:1\r\n:0\r\n");
        assert!(queue.is_settled());
        assert_eq!(d0.awaiting(), 0);
    }

    #[test]
    fn single_key_commands_are_executed_by_the_owning_shard() {
        let keys = keys_by_shard(2);
        let mut d0 = Dispatcher::new(0, 2, HashMapStore::new());
        let mut d1 = Dispatcher::new(1, 2, HashMapStore::new());
        d0.set_now_ms(1_000_000);
        d1.set_now_ms(1_000_000);
        let mut queue = ReplyQueue::new();
        let k = keys[1][0].as_bytes();
        let commands: [&[&[u8]]; 14] = [
            &[b"INCR", k],
            &[b"INCRBY", k, b"41"],
            &[b"DECR", k],
            &[b"DECRBY", k, b"1"],
            &[b"TTL", k],
            &[b"EXPIRE", k, b"100"],
            &[b"PTTL", k],
            &[b"PERSIST", k],
            &[b"SETEX", k, b"10", b"v"],
            &[b"TTL", k],
            &[b"PSETEX", k, b"10", b"w"],
            &[b"PEXPIREAT", k, b"2000000", b"GT"],
            &[b"EXISTS", k],
            &[b"MGET", k],
        ];
        for command in commands {
            dispatch(&mut d0, &mut queue, command);
        }
        assert_eq!(d0.awaiting(), commands.len());
        assert_eq!(d0.store().len(), 0);
        hand_over(&mut d0, &mut d1, &mut queue);
        hand_over(&mut d1, &mut d0, &mut queue);
        assert_eq!(
            ready(&mut queue),
            ":1\r\n:42\r\n:41\r\n:40\r\n:-1\r\n:1\r\n:100000\r\n:1\r\n+OK\r\n:10\r\n\
             +OK\r\n:1\r\n:1\r\n*1\r\n$1\r\nw\r\n"
        );
        assert_eq!((d0.store().len(), d1.store().len()), (0, 1));
    }

    #[test]
    fn multi_key_commands_on_one_shard_need_no_round_trip() {
        let keys = keys_by_shard(2);
        let mut d0 = Dispatcher::new(0, 2, HashMapStore::new());
        let mut queue = ReplyQueue::new();
        let [a, b] = [&keys[0][0], &keys[0][1]].map(|key| key.as_bytes());
        dispatch(&mut d0, &mut queue, &[b"SET", a, b"1"]);
        dispatch(&mut d0, &mut queue, &[b"MGET", a, b]);
        dispatch(&mut d0, &mut queue, &[b"EXISTS", a, b, a]);
        dispatch(&mut d0, &mut queue, &[b"DEL", a, b]);
        assert_eq!(d0.awaiting(), 0);
        assert_eq!(
            ready(&mut queue),
            "+OK\r\n*2\r\n$1\r\n1\r\n$-1\r\n:2\r\n:1\r\n"
        );
    }

    #[test]
    fn malformed_commands_are_answered_locally() {
        let keys = keys_by_shard(2);
        let mut d0 = Dispatcher::new(0, 2, HashMapStore::new());
        let mut queue = ReplyQueue::new();
        let remote = keys[1][0].as_bytes();
        dispatch(&mut d0, &mut queue, &[b"GET"]);
        dispatch(&mut d0, &mut queue, &[b"GET", remote, remote]);
        dispatch(&mut d0, &mut queue, &[b"SET", remote]);
        dispatch(&mut d0, &mut queue, &[b"DEL"]);
        dispatch(&mut d0, &mut queue, &[b"MGET"]);
        dispatch(&mut d0, &mut queue, &[b"NOPE", remote]);
        dispatch(&mut d0, &mut queue, &[]);
        dispatch(&mut d0, &mut queue, &[b"EXISTS"]);
        dispatch(&mut d0, &mut queue, &[b"INCR", remote, remote]);
        dispatch(&mut d0, &mut queue, &[b"INCRBY", remote]);
        dispatch(&mut d0, &mut queue, &[b"EXPIRE", remote]);
        dispatch(&mut d0, &mut queue, &[b"TTL"]);
        dispatch(&mut d0, &mut queue, &[b"SETEX", remote, b"1"]);
        assert_eq!(d0.awaiting(), 0);
        assert_eq!(ready(&mut queue).matches("-ERR").count(), 12);
    }

    #[test]
    fn an_invalid_option_is_reported_by_the_owning_shard() {
        let keys = keys_by_shard(2);
        let mut d0 = Dispatcher::new(0, 2, HashMapStore::new());
        let mut d1 = Dispatcher::new(1, 2, HashMapStore::new());
        let mut queue = ReplyQueue::new();
        dispatch(
            &mut d0,
            &mut queue,
            &[b"SET", keys[1][0].as_bytes(), b"v", b"GET"],
        );
        hand_over(&mut d0, &mut d1, &mut queue);
        hand_over(&mut d1, &mut d0, &mut queue);
        assert_eq!(ready(&mut queue), "-ERR syntax error\r\n");
        assert!(d1.store().is_empty());
    }

    #[test]
    fn debug_reports_the_thread_and_the_shard_of_a_key() {
        let keys = keys_by_shard(4);
        let mut d2 = Dispatcher::new(2, 4, HashMapStore::new());
        let mut queue = ReplyQueue::new();
        dispatch(&mut d2, &mut queue, &[b"DEBUG", b"CORE"]);
        dispatch(
            &mut d2,
            &mut queue,
            &[b"debug", b"shard", keys[3][0].as_bytes()],
        );
        dispatch(
            &mut d2,
            &mut queue,
            &[b"DEBUG", b"SHARD", keys[0][1].as_bytes()],
        );
        dispatch(&mut d2, &mut queue, &[b"DEBUG", b"KEYS"]);
        dispatch(&mut d2, &mut queue, &[b"DEBUG", b"SLEEP", b"1"]);
        dispatch(&mut d2, &mut queue, &[b"DEBUG"]);
        assert_eq!(
            ready(&mut queue),
            ":2\r\n:3\r\n:0\r\n:0\r\n\
             -ERR unknown subcommand 'SLEEP'. Try DEBUG HELP.\r\n\
             -ERR wrong number of arguments for 'debug' command\r\n"
        );
    }

    #[test]
    fn dbsize_adds_up_the_shards_in_the_order_of_the_pipeline() {
        let keys = keys_by_shard(2);
        let mut d0 = Dispatcher::new(0, 2, HashMapStore::new());
        let mut d1 = Dispatcher::new(1, 2, HashMapStore::new());
        let mut queue = ReplyQueue::new();

        dispatch(&mut d0, &mut queue, &[b"DBSIZE"]);
        dispatch(&mut d0, &mut queue, &[b"SET", keys[1][0].as_bytes(), b"v"]);
        dispatch(&mut d0, &mut queue, &[b"SET", keys[0][0].as_bytes(), b"v"]);
        dispatch(&mut d0, &mut queue, &[b"SET", keys[0][1].as_bytes(), b"v"]);
        dispatch(&mut d0, &mut queue, &[b"DBSIZE"]);
        dispatch(&mut d0, &mut queue, &[b"SET", keys[1][1].as_bytes(), b"v"]);
        dispatch(&mut d0, &mut queue, &[b"dbsize"]);
        dispatch(&mut d0, &mut queue, &[b"DBSIZE", b"now"]);
        // Nothing is answered before the other shard has been asked.
        assert_eq!(ready(&mut queue), "");

        hand_over(&mut d0, &mut d1, &mut queue);
        hand_over(&mut d1, &mut d0, &mut queue);
        assert_eq!(
            ready(&mut queue),
            ":0\r\n+OK\r\n+OK\r\n+OK\r\n:3\r\n+OK\r\n:4\r\n\
             -ERR wrong number of arguments for 'dbsize' command\r\n"
        );
        assert!(queue.is_settled());
        assert_eq!(d0.awaiting(), 0);

        // One shard: answered at once.
        let mut single = Dispatcher::new(0, 1, HashMapStore::new());
        dispatch(&mut single, &mut queue, &[b"SET", b"k", b"v"]);
        dispatch(&mut single, &mut queue, &[b"DBSIZE"]);
        assert_eq!(ready(&mut queue), "+OK\r\n:1\r\n");
    }

    #[test]
    fn info_reports_the_keys_of_all_shards() {
        let keys = keys_by_shard(2);
        let mut d0 = Dispatcher::new(0, 2, HashMapStore::new());
        let mut d1 = Dispatcher::new(1, 2, HashMapStore::new());
        let mut queue = ReplyQueue::new();
        dispatch(&mut d0, &mut queue, &[b"SET", keys[0][0].as_bytes(), b"v"]);
        dispatch(
            &mut d0,
            &mut queue,
            &[b"SET", keys[1][0].as_bytes(), b"v", b"EX", b"1000"],
        );
        dispatch(&mut d0, &mut queue, &[b"SET", keys[1][1].as_bytes(), b"v"]);
        dispatch(&mut d0, &mut queue, &[b"INFO"]);
        dispatch(&mut d0, &mut queue, &[b"INFO", b"keyspace"]);
        hand_over(&mut d0, &mut d1, &mut queue);
        hand_over(&mut d1, &mut d0, &mut queue);

        let replies = ready(&mut queue);
        let replies = replies.strip_prefix("+OK\r\n+OK\r\n+OK\r\n").unwrap();
        for section in [
            "# Server",
            "# Clients",
            "# Memory",
            "# Persistence",
            "# Stats",
            "# Keyspace",
        ] {
            assert_eq!(
                replies.matches(section).count(),
                1 + usize::from(section == "# Keyspace")
            );
        }
        assert_eq!(replies.matches("db0:keys=3,expires=1,").count(), 2);
        assert!(replies.contains("\r\nused_memory:"));
        assert!(replies.contains("\r\nrdb_bgsave_in_progress:0\r\n"));
        assert!(replies.contains("\r\nshards:2\r\n"));
        assert!(queue.is_settled());
    }

    #[test]
    fn snapshot_commands_without_a_snapshot_directory() {
        let mut d0 = Dispatcher::new(0, 2, HashMapStore::new());
        let mut queue = ReplyQueue::new();
        let disabled =
            "-ERR snapshots are disabled: the server was started without --snapshot-dir\r\n";
        dispatch(&mut d0, &mut queue, &[b"BGSAVE"]);
        assert_eq!(ready(&mut queue), disabled);
        dispatch(&mut d0, &mut queue, &[b"SAVE"]);
        assert_eq!(ready(&mut queue), disabled);
        dispatch(&mut d0, &mut queue, &[b"LASTSAVE"]);
        let last = ready(&mut queue);
        assert!(last.starts_with(':') && last.ends_with("\r\n"), "{last:?}");
        dispatch(&mut d0, &mut queue, &[b"BGSAVE", b"NOW"]);
        dispatch(&mut d0, &mut queue, &[b"BGSAVE", b"SCHEDULE", b"x"]);
        dispatch(&mut d0, &mut queue, &[b"SAVE", b"x"]);
        dispatch(&mut d0, &mut queue, &[b"LASTSAVE", b"x"]);
        assert_eq!(
            ready(&mut queue),
            "-ERR syntax error\r\n\
             -ERR wrong number of arguments for 'bgsave' command\r\n\
             -ERR wrong number of arguments for 'save' command\r\n\
             -ERR wrong number of arguments for 'lastsave' command\r\n"
        );
        assert!(d0.outgoing_mut(1).is_empty());
        assert!(d0.take_finished_save().is_none());
    }

    #[test]
    fn a_snapshot_is_started_in_order_and_ends_when_every_shard_has_reported() {
        let keys = keys_by_shard(2);
        let state = Arc::new(ServerState::new(0, true, None));
        let mut d0 = Dispatcher::with_state(0, 2, HashMapStore::new(), state.clone());
        let mut d1 = Dispatcher::with_state(1, 2, HashMapStore::new(), state.clone());
        let mut queue = ReplyQueue::new();
        let mut other = ReplyQueue::new();

        dispatch(
            &mut d0,
            &mut queue,
            &[b"SET", keys[1][0].as_bytes(), b"before"],
        );
        dispatch(&mut d0, &mut queue, &[b"BGSAVE"]);
        dispatch(
            &mut d0,
            &mut queue,
            &[b"SET", keys[1][1].as_bytes(), b"after"],
        );
        assert!(state.saving());
        // The request to start is between the two writes.
        let kinds: Vec<OpKind> = d0.outgoing_mut(1).ops.iter().map(|op| op.kind).collect();
        assert_eq!(kinds, [OpKind::Command, OpKind::Snapshot, OpKind::Command]);

        // A second one is refused, from any thread, waiting or not.
        dispatch(&mut d0, &mut queue, &[b"BGSAVE"]);
        dispatch(&mut d1, &mut other, &[b"BGSAVE", b"SCHEDULE"]);
        dispatch(&mut d1, &mut other, &[b"SAVE"]);
        let busy = "-ERR Background save already in progress\r\n";
        assert_eq!(ready(&mut other), format!("{busy}{busy}"));

        hand_over(&mut d0, &mut d1, &mut queue);
        hand_over(&mut d1, &mut d0, &mut queue);
        assert_eq!(
            ready(&mut queue),
            format!("+OK\r\n+Background saving started\r\n+OK\r\n{busy}")
        );
        assert!(queue.is_settled());

        // Not finished before both shards have reported.
        let generation = 1;
        let file = |records| ShardFile { len: 100, records };
        assert!(d0.take_finished_save().is_none());
        d0.shard_saved(ShardOutcome {
            generation,
            file: Some(file(5)),
        });
        assert!(d0.take_finished_save().is_none());
        d1.shard_saved(ShardOutcome {
            generation,
            file: Some(file(7)),
        });
        assert!(d1.take_finished_save().is_none());
        hand_over(&mut d1, &mut d0, &mut queue);
        let finished = d0.take_finished_save().unwrap();
        assert_eq!(finished.generation, generation);
        assert_eq!(finished.files, Some(vec![file(5), file(7)]));
        // Handed out once; the snapshot is in progress until it is committed.
        assert!(d0.take_finished_save().is_none());
        assert!(state.saving());

        let (reply, waiters) = d0.save_committed(Some(12));
        assert_eq!(reply, b"+OK\r\n");
        assert!(waiters.is_empty());
        assert!(!state.saving());
        assert_eq!(state.committed(), Some((generation, 2)));

        // The next one is coordinated by the other thread and fails on one
        // shard; `SAVE` is answered when that is known.
        dispatch(&mut d1, &mut other, &[b"SAVE"]);
        dispatch(&mut d1, &mut other, &[b"PING"]);
        assert_eq!(ready(&mut other), "");
        let mut batch = std::mem::take(d1.outgoing_mut(0));
        d0.receive(1, &mut batch, |_, _| panic!("nothing to deliver"));
        d0.shard_saved(ShardOutcome {
            generation: 2,
            file: None,
        });
        d1.shard_saved(ShardOutcome {
            generation: 2,
            file: Some(file(1)),
        });
        let mut batch = std::mem::take(d0.outgoing_mut(1));
        d1.receive(0, &mut batch, |_, _| panic!("nothing to deliver"));
        let finished = d1.take_finished_save().unwrap();
        assert_eq!((finished.generation, finished.files), (2, None));
        let (reply, waiters) = d1.save_committed(None);
        for ticket in waiters {
            other.complete(ticket.slot, Body::Bytes(reply));
        }
        assert_eq!(
            ready(&mut other),
            "-ERR the snapshot could not be written; see the server's error output\r\n+PONG\r\n"
        );
        assert!(!state.saving());
        // The snapshot that succeeded is still the current one.
        assert_eq!(state.committed(), Some((generation, 2)));
    }

    #[test]
    fn a_batch_keeps_its_memory_when_cleared() {
        let mut batch = Batch::new();
        assert_eq!(batch.allocated_bytes(), 0);
        let ticket = Ticket { conn: 0, slot: 0 };
        batch.push_op(OpKind::Keys(Multi::Del), ticket, b"some key");
        assert_eq!(batch.len(), 1);
        let allocated = batch.allocated_bytes();
        assert!(allocated >= 8 + size_of::<Op>());
        batch.clear();
        assert!(batch.is_empty());
        assert_eq!(batch.allocated_bytes(), allocated);
    }

    /// A store that records the prefetch hints it is given.
    #[derive(Default)]
    struct Recording {
        store: HashMapStore,
        hints: std::cell::RefCell<Vec<String>>,
    }

    impl Recording {
        fn take_hints(&self) -> Vec<String> {
            std::mem::take(&mut self.hints.borrow_mut())
        }
    }

    impl ShardStore for Recording {
        fn prefetch_index(&self, key: &[u8]) {
            let key = String::from_utf8_lossy(key);
            self.hints.borrow_mut().push(format!("index {key}"));
        }
        fn prefetch_item(&self, key: &[u8]) {
            let key = String::from_utf8_lossy(key);
            self.hints.borrow_mut().push(format!("item {key}"));
        }
        fn get(&mut self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
            self.store.get(key, now_ms)
        }
        fn set(
            &mut self,
            key: &[u8],
            value: &[u8],
            options: shardcoredb_storage::SetOptions,
            now_ms: u64,
        ) -> Result<shardcoredb_storage::SetOutcome, shardcoredb_storage::StoreError> {
            self.store.set(key, value, options, now_ms)
        }
        fn del(&mut self, key: &[u8], now_ms: u64) -> bool {
            self.store.del(key, now_ms)
        }
        fn expiry(&mut self, key: &[u8], now_ms: u64) -> shardcoredb_storage::KeyExpiry {
            self.store.expiry(key, now_ms)
        }
        fn set_expiry(
            &mut self,
            key: &[u8],
            expiry: shardcoredb_storage::SetExpiry,
            now_ms: u64,
        ) -> Result<bool, shardcoredb_storage::StoreError> {
            self.store.set_expiry(key, expiry, now_ms)
        }
        fn sweep(&mut self, budget: usize, now_ms: u64) -> Sweep {
            self.store.sweep(budget, now_ms)
        }
        fn expiring(&self) -> usize {
            self.store.expiring()
        }
        fn len(&self) -> usize {
            self.store.len()
        }
    }

    impl ServerStore for Recording {}

    /// The first `n` keys `key:<i>` of shard `shard` out of `shards`.
    fn keys_of_shard(shard: usize, shards: usize, n: usize) -> Vec<String> {
        (0..)
            .map(|i| format!("key:{i}"))
            .filter(|key| shard_of(key.as_bytes(), shards) == shard)
            .take(n)
            .collect()
    }

    /// The hints `prefetch` gives for `keys`: all index hints, then all
    /// item hints.
    fn hints(keys: &[String]) -> Vec<String> {
        let index = keys.iter().map(|key| format!("index {key}"));
        index
            .chain(keys.iter().map(|key| format!("item {key}")))
            .collect()
    }

    #[test]
    fn prefetch_hints_only_the_local_keys_index_first() {
        let local = keys_of_shard(0, 3, 3);
        let remote = keys_of_shard(2, 3, 2);
        let d0 = Dispatcher::new(0, 3, Recording::default());
        let keys =
            [&local[0], &remote[0], &local[1], &remote[1], &local[2]].map(|key| key.as_bytes());
        d0.prefetch(&keys);
        assert_eq!(d0.store().take_hints(), hints(&local));
        d0.prefetch(&[]);
        assert!(d0.store().take_hints().is_empty());
    }

    #[test]
    fn a_received_batch_is_prefetched_in_chunks_and_answered_as_before() {
        let remote = keys_of_shard(1, 2, 2 * PREFETCH_BATCH + 3);
        let mut d0 = Dispatcher::new(0, 2, Recording::default());
        let mut d1 = Dispatcher::new(1, 2, Recording::default());
        let mut queue = ReplyQueue::new();

        for key in &remote {
            dispatch(
                &mut d0,
                &mut queue,
                &[b"SET", key.as_bytes(), key.as_bytes()],
            );
        }
        hand_over(&mut d0, &mut d1, &mut queue);
        hand_over(&mut d1, &mut d0, &mut queue);
        assert_eq!(ready(&mut queue), "+OK\r\n".repeat(remote.len()));
        let expected: Vec<String> = remote.chunks(PREFETCH_BATCH).flat_map(hints).collect();
        assert_eq!(d1.store().take_hints(), expected);

        // GET, and MGET, whose list of keys gets no hint; a lone operation
        // gets none either.
        for key in &remote {
            dispatch(&mut d0, &mut queue, &[b"GET", key.as_bytes()]);
        }
        let local = keys_of_shard(0, 2, 1);
        dispatch(
            &mut d0,
            &mut queue,
            &[b"MGET", remote[0].as_bytes(), local[0].as_bytes()],
        );
        hand_over(&mut d0, &mut d1, &mut queue);
        hand_over(&mut d1, &mut d0, &mut queue);
        let mut expected = String::new();
        for key in &remote {
            expected += &format!("${}\r\n{key}\r\n", key.len());
        }
        expected += &format!("*2\r\n${}\r\n{}\r\n$-1\r\n", remote[0].len(), remote[0]);
        assert_eq!(ready(&mut queue), expected);
        let expected: Vec<String> = remote.chunks(PREFETCH_BATCH).flat_map(hints).collect();
        assert_eq!(d1.store().take_hints(), expected);
        assert!(d0.store().take_hints().is_empty());

        dispatch(&mut d0, &mut queue, &[b"GET", remote[0].as_bytes()]);
        hand_over(&mut d0, &mut d1, &mut queue);
        assert!(d1.store().take_hints().is_empty());
    }
}
