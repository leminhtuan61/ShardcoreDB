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
//! - A `GET` of a key that its owner has copied to this thread as a hot key
//!   is answered from the copy (see [`crate::hot`]).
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
//! **Within one shard a command is atomic**: the keys of that shard travel
//! in one operation, which its thread executes from start to end without
//! anything in between. Keys that share a hash tag are on one shard, so a
//! command on such keys alone is atomic as a whole.
//!
//! There is no ordering between shards as such. A multi-key command on
//! keys of several shards (`MGET`, `MSET`, `DEL`, `EXISTS`, `MSETNX`) is
//! made **atomic across shards** by reserving its keys on every shard
//! before it is carried out on any; see the child module `ordered`. Other
//! connections see all of it or nothing of it, and a single-key command
//! waits for a key that is held for one. A server started with
//! `--multi-key split` ([`MultiKey::Split`]) does none of this, and
//! neither does a replicated shard: there each shard handles its keys
//! when the operation reaches it, a command across shards can be observed
//! half done, and `MSETNX` on keys of several shards is refused.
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
//! Ordered commands change this. `BGSAVE` is handled when the commands its
//! connection sent before it have been answered
//! ([`ReplyQueue::wait_for_replies`]), and a shard that holds keys for a
//! write it has accepted starts its snapshot when those writes have run or
//! been let go ([`Dispatcher::look`]), because such a write may have been
//! answered already. So a snapshot contains every multi-shard write that
//! had been answered when the `BGSAVE` arrived or that its connection sent
//! before it; an ordered command of another connection that was not decided
//! then can be in for one shard and out for another; and a shard that
//! waited can contain commands it received during the wait. `DBSIZE` and
//! `INFO` follow the same two rules.
//!
//! # Replicated shards
//!
//! With the `replication` feature a dispatcher can be switched to a mode in
//! which its shard is one member of a group of nodes that agree on a log
//! of its writes. A command on a key of the shard is then not executed
//! when it arrives but handed to that log, and answered when the log lets
//! it run. That half of the dispatcher is in the child module `replicated`;
//! a dispatcher that is not switched runs none of it.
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
use shardcoredb_storage::{
    CleanerStats, Demand, End, EvictionStats, HashMapStore, KeyExpiry, ListStore, LogStats, Room,
    SetExpiry, SetStore, SortedSetStore, StoreError, Sweep,
};
use xxhash_rust::xxh3::xxh3_64_with_seed;

use crate::command::{self, Command, Engine, Routing};
use crate::hot::{self, Held, HeldBody, HotConfig, HotKeys, Observed};
use crate::info::{ServerState, ShardStats, StatsReply};
use crate::replies::{Body, Elements, ReplyQueue};
use crate::snapshot::ShardFile;

mod ordered;
#[cfg(feature = "replication")]
pub mod replicated;
mod transaction;

pub use ordered::OrderedStats;
use ordered::{Look, Ordered, Step, What};
use transaction::Control;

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

/// The hash that identifies `key` as a hot key (see [`crate::hot`]): that of
/// the whole key, so that keys with one hash tag are told apart. It is the
/// hash [`shard_of`] uses for a key without a hash tag.
pub fn key_hash(key: &[u8]) -> u64 {
    xxh3_64_with_seed(key, SHARD_SEED)
}

/// [`shard_of`] for a key whose [`key_hash`] is `hash`: without a hash tag
/// the key is not hashed again.
pub fn shard_of_hashed(key: &[u8], hash: u64, shards: usize) -> usize {
    if shards <= 1 {
        return 0;
    }
    if hash_tag(key).len() == key.len() {
        (hash % shards as u64) as usize
    } else {
        shard_of(key, shards)
    }
}

/// What the server needs from the store of a shard on top of the data
/// operations.
pub trait ServerStore: SetStore + ListStore + SortedSetStore {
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

    /// What the store has evicted since it was created; all zero for a
    /// store that does not evict.
    fn eviction_stats(&self) -> EvictionStats {
        EvictionStats::default()
    }

    /// `true` if the store evicts keys when it is full.
    fn evicts(&self) -> bool {
        false
    }

    /// Makes [`free_bytes`](Self::free_bytes) at least `bytes`, if need be
    /// by evicting keys that are not [held](Self::hold). `false` if that
    /// many are not free and nothing more may be evicted; a store that does
    /// not evict only looks.
    fn make_free(&mut self, bytes: usize, now_ms: u64) -> bool {
        let _ = now_ms;
        self.free_bytes() >= bytes
    }

    /// Keeps `key` from being evicted until [`unhold`](Self::unhold) has
    /// been called as often as this.
    fn hold(&mut self, key: &[u8]) {
        let _ = key;
    }

    /// Takes back one [`hold`](Self::hold) of `key`.
    fn unhold(&mut self, key: &[u8]) {
        let _ = key;
    }

    /// Watches `key` until [`unwatch`](Self::unwatch) has been called as
    /// often as this. A store that does not know these functions reports no
    /// change.
    fn watch(&mut self, key: &[u8]) {
        let _ = key;
    }

    /// Takes back one [`watch`](Self::watch) of `key`.
    fn unwatch(&mut self, key: &[u8]) {
        let _ = key;
    }

    /// For how many keys [`watch`](Self::watch) has been called and not
    /// taken back.
    fn watched_keys(&self) -> usize {
        0
    }

    /// A number that is another one after every change of `key`, as long as
    /// it is watched. That the key has expired is a change too.
    fn watched_number(&mut self, key: &[u8], now_ms: u64) -> u64 {
        let _ = (key, now_ms);
        0
    }

    /// Begins the writes of one command, of keys and values of the lengths
    /// `pairs`: until [`end_batch`](Self::end_batch) none of the keys it
    /// has written is evicted for a later one. Fails, with nothing begun and
    /// nothing evicted, if a store that evicts could not hold them all even
    /// if it held nothing else. Does nothing in a store that does not evict.
    fn begin_batch<'k>(
        &mut self,
        pairs: impl Iterator<Item = (&'k [u8], usize)> + Clone,
    ) -> Result<(), StoreError> {
        let _ = pairs;
        Ok(())
    }

    /// Ends the writes of a command begun with
    /// [`begin_batch`](Self::begin_batch).
    fn end_batch(&mut self) {}

    /// Starts a snapshot of the store as it is at this moment, `now_ms`, as
    /// part of the snapshot of this generation. The store goes on serving
    /// operations; whoever drives it writes the image out and reports the
    /// outcome with [`Dispatcher::shard_saved`].
    ///
    /// Only called on a server whose [`ServerState`] has snapshots enabled.
    fn begin_snapshot(&mut self, generation: u64, now_ms: u64) {
        let _ = (generation, now_ms);
    }

    /// The value of `key` at `now_ms`, like [`get`](ShardStore::get), but
    /// without removing a key that has expired: the read of a shard whose
    /// contents must follow from the writes of its log alone.
    fn peek(&self, key: &[u8], now_ms: u64) -> Option<&[u8]>;

    /// [`expiry`](ShardStore::expiry) without removing a key that has
    /// expired; see [`peek`](Self::peek).
    fn peek_expiry(&self, key: &[u8], now_ms: u64) -> KeyExpiry;

    /// From now on the writes are those of committed log entries: none is
    /// refused for the memory limit, because every copy of the shard has
    /// to store it. A store with a limit makes room for such a write or
    /// goes beyond the limit. Whether the shard has room is asked before
    /// a write is put into the log, with [`free_bytes`](Self::free_bytes).
    fn apply_writes(&mut self) {}

    /// `true` once a write that had to be stored
    /// ([`apply_writes`](Self::apply_writes)) could not be, because there
    /// is no memory to be had at all. The shard then lacks a write of its
    /// log and must not go on.
    fn exhausted(&self) -> bool {
        false
    }

    /// A lower bound on the bytes the store can still take: writes whose
    /// needs add up to no more are stored without going beyond the memory
    /// limit. `usize::MAX` for a store that has no limit to go beyond.
    fn free_bytes(&self) -> usize {
        usize::MAX
    }

    /// What storing a value of `value_len` bytes under a key of `key_len`
    /// bytes takes from [`free_bytes`](Self::free_bytes) at most.
    fn set_need(&self, key_len: usize, value_len: usize, expiry: SetExpiry) -> usize {
        let _ = (key_len, value_len, expiry);
        0
    }

    /// What giving `key`, as it is at `now_ms`, the deadline `expiry`
    /// takes from [`free_bytes`](Self::free_bytes) at most.
    fn set_expiry_need(&self, key: &[u8], expiry: SetExpiry, now_ms: u64) -> usize {
        let _ = (key, expiry, now_ms);
        0
    }

    /// What writing these pairs of field and value to the hash `key` holds
    /// at `now_ms` takes from [`free_bytes`](Self::free_bytes) at most.
    fn hash_set_need(&self, key: &[u8], pairs: &[(&[u8], &[u8])], now_ms: u64) -> usize {
        let _ = (key, pairs, now_ms);
        0
    }

    /// The same for adding these members to the set `key` holds.
    fn set_add_need(&self, key: &[u8], members: &[&[u8]], now_ms: u64) -> usize {
        let _ = (key, members, now_ms);
        0
    }

    /// The same for several writes one after the other, `pairs` being those
    /// of all of them, where the key can be changed otherwise in between.
    fn hash_changes_need(&self, key: &[u8], pairs: &[(&[u8], &[u8])], now_ms: u64) -> usize {
        let _ = (key, pairs, now_ms);
        0
    }

    /// [`hash_changes_need`](Self::hash_changes_need) for adding these
    /// members to the set `key` holds.
    fn set_changes_need(&self, key: &[u8], members: &[&[u8]], now_ms: u64) -> usize {
        let _ = (key, members, now_ms);
        0
    }

    /// The same as [`hash_set_need`](Self::hash_set_need) for adding these
    /// elements to the list `key` holds.
    fn list_push_need(&self, key: &[u8], end: End, elements: &[&[u8]], now_ms: u64) -> usize {
        let _ = (key, end, elements, now_ms);
        0
    }

    /// The same for pushing these elements to the list `key` holds, each at
    /// either end.
    fn list_changes_need(&self, key: &[u8], elements: &[&[u8]], now_ms: u64) -> usize {
        let _ = (key, elements, now_ms);
        0
    }

    /// The same as [`hash_set_need`](Self::hash_set_need) for adding these
    /// members to the sorted set `key` holds, each with its score unless that
    /// is not known yet.
    fn sorted_add_need(&self, key: &[u8], members: &[(&[u8], Option<f64>)], now_ms: u64) -> usize {
        let _ = (key, members, now_ms);
        0
    }

    /// The same for several writes one after the other.
    fn sorted_changes_need(
        &self,
        key: &[u8],
        members: &[(&[u8], Option<f64>)],
        now_ms: u64,
    ) -> usize {
        let _ = (key, members, now_ms);
        0
    }
}

impl ServerStore for HashMapStore {
    fn peek(&self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        HashMapStore::peek(self, key, now_ms)
    }

    fn peek_expiry(&self, key: &[u8], now_ms: u64) -> KeyExpiry {
        HashMapStore::peek_expiry(self, key, now_ms)
    }
}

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

    fn eviction_stats(&self) -> EvictionStats {
        shardcoredb_storage::Engine::eviction_stats(self)
    }

    fn evicts(&self) -> bool {
        shardcoredb_storage::Engine::evicts(self)
    }

    fn make_free(&mut self, bytes: usize, now_ms: u64) -> bool {
        let mut demand = Demand::default();
        loop {
            match self.evict_until_free(bytes, &mut demand, now_ms) {
                Room::Working => {}
                room => return room == Room::Made,
            }
        }
    }

    fn hold(&mut self, key: &[u8]) {
        shardcoredb_storage::Engine::hold(self, key);
    }

    fn unhold(&mut self, key: &[u8]) {
        shardcoredb_storage::Engine::unhold(self, key);
    }

    fn watch(&mut self, key: &[u8]) {
        shardcoredb_storage::Engine::watch(self, key);
    }

    fn unwatch(&mut self, key: &[u8]) {
        shardcoredb_storage::Engine::unwatch(self, key);
    }

    fn watched_keys(&self) -> usize {
        shardcoredb_storage::Engine::watched_keys(self)
    }

    fn watched_number(&mut self, key: &[u8], now_ms: u64) -> u64 {
        shardcoredb_storage::Engine::watched_number(self, key, now_ms)
    }

    fn begin_batch<'k>(
        &mut self,
        pairs: impl Iterator<Item = (&'k [u8], usize)> + Clone,
    ) -> Result<(), StoreError> {
        shardcoredb_storage::Engine::begin_batch(self, pairs)
    }

    fn end_batch(&mut self) {
        shardcoredb_storage::Engine::end_batch(self);
    }

    fn peek(&self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        shardcoredb_storage::Engine::peek(self, key, now_ms)
    }

    fn peek_expiry(&self, key: &[u8], now_ms: u64) -> KeyExpiry {
        shardcoredb_storage::Engine::peek_expiry(self, key, now_ms)
    }

    fn free_bytes(&self) -> usize {
        shardcoredb_storage::Engine::free_bytes(self)
    }

    fn set_need(&self, key_len: usize, value_len: usize, expiry: SetExpiry) -> usize {
        shardcoredb_storage::Engine::set_need(self, key_len, value_len, expiry)
    }

    fn set_expiry_need(&self, key: &[u8], expiry: SetExpiry, now_ms: u64) -> usize {
        shardcoredb_storage::Engine::set_expiry_need(self, key, expiry, now_ms)
    }

    fn hash_set_need(&self, key: &[u8], pairs: &[(&[u8], &[u8])], now_ms: u64) -> usize {
        shardcoredb_storage::Engine::hash_set_need(self, key, pairs, now_ms)
    }

    fn set_add_need(&self, key: &[u8], members: &[&[u8]], now_ms: u64) -> usize {
        shardcoredb_storage::Engine::set_add_need(self, key, members, now_ms)
    }

    fn hash_changes_need(&self, key: &[u8], pairs: &[(&[u8], &[u8])], now_ms: u64) -> usize {
        shardcoredb_storage::Engine::hash_changes_need(self, key, pairs, now_ms)
    }

    fn set_changes_need(&self, key: &[u8], members: &[&[u8]], now_ms: u64) -> usize {
        shardcoredb_storage::Engine::set_changes_need(self, key, members, now_ms)
    }

    fn list_push_need(&self, key: &[u8], end: End, elements: &[&[u8]], now_ms: u64) -> usize {
        shardcoredb_storage::Engine::list_push_need(self, key, end, elements, now_ms)
    }

    fn list_changes_need(&self, key: &[u8], elements: &[&[u8]], now_ms: u64) -> usize {
        shardcoredb_storage::Engine::list_changes_need(self, key, elements, now_ms)
    }

    fn sorted_add_need(&self, key: &[u8], members: &[(&[u8], Option<f64>)], now_ms: u64) -> usize {
        shardcoredb_storage::Engine::sorted_add_need(self, key, members, now_ms)
    }

    fn sorted_changes_need(
        &self,
        key: &[u8],
        members: &[(&[u8], Option<f64>)],
        now_ms: u64,
    ) -> usize {
        shardcoredb_storage::Engine::sorted_changes_need(self, key, members, now_ms)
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

/// The reply to an `MSETNX` whose keys are on more than one shard, of a
/// server that does not order commands across shards ([`MultiKey::Split`]).
const CROSS_SHARD: &str = "CROSSSLOT Keys in request don't hash to the same shard; give them \
     the same hash tag, as in {user1}:a and {user1}:b";

/// The reply to `MEMBER` on a server that is not a node of a cluster.
const NO_MEMBERS: &str = "ERR MEMBER is about the members of a cluster, and this server is not a \
     node of one: it runs without replication";

/// A thread does not keep a buffer larger than this for the values it reads
/// for an `MGET`.
const MAX_IDLE_ELEMENTS: usize = 1024 * 1024;

/// The reply to a `BGSAVE` that has started a snapshot.
const SAVE_STARTED: &str = "Background saving started";

/// The commands that are about the server as a whole, not about a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServerCommand {
    Debug,
    Dbsize,
    Info,
    Bgsave,
    Save,
    Lastsave,
    /// The members of the cluster; see the child module
    /// `replicated::members`.
    Member,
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
        } else if is("MEMBER") {
            Self::Member
        } else {
            return None;
        })
    }
}

/// `true` for `DEBUG CONNECTIONS`.
fn is_debug_connections(request: Request<'_, '_>) -> bool {
    request.len() == 2
        && request
            .get(1)
            .is_some_and(|sub| sub.eq_ignore_ascii_case(b"CONNECTIONS"))
}

/// The figures of one shard.
fn stats_of(store: &impl ServerStore) -> ShardStats {
    let log = store.log_stats();
    let cleaner = store.cleaner_stats();
    let eviction = store.eviction_stats();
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
        evicted_keys: eviction.evicted_keys,
        evicted_used_keys: eviction.evicted_used_keys,
        watched_keys: store.watched_keys() as u64,
        ..ShardStats::default()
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
    /// Set this thread's copy of a hot key of the sending thread's shard
    /// ([`hot::encode_copy`]). The result is an acknowledgement; the
    /// ticket's slot is the number of the sender's round.
    HotSet,
    /// Remove this thread's copy of a hot key; the bytes are the key.
    /// Acknowledged like [`HotSet`](Self::HotSet).
    HotDrop,
    /// A `MEMBER` command that changes the members of the cluster, as the
    /// request bytes received from the client, for the thread of the first
    /// shard. The result is its encoded reply, when the change is made.
    // Only a replicated shard sends one.
    #[cfg_attr(not(feature = "replication"), allow(dead_code))]
    Member,
    /// A message of a command that is ordered across shards (see the
    /// child module `ordered`); the bytes are its fields. Its results
    /// travel as messages of this kind too, not as replies.
    Ordered(Step),
}

/// What the server does with a command on keys of several shards
/// (`--multi-key`). Fixed when the server starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MultiKey {
    /// `MGET`, `MSET`, `DEL`, `EXISTS` and `MSETNX` on keys of several
    /// shards are ordered across them, so that other clients see each
    /// whole or not at all; see the child module `ordered`.
    Atomic,
    /// They are split by shard and each shard does its part at its own
    /// time; `MSETNX` on keys of several shards is refused. The only
    /// behaviour of a replicated server.
    Split,
}

impl MultiKey {
    /// What a server without replication does unless it is told otherwise.
    /// This is the one place that says so.
    pub const DEFAULT: Self = Self::Atomic;

    /// The value of the option `--multi-key`.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "atomic" => Some(Self::Atomic),
            "split" => Some(Self::Split),
            _ => None,
        }
    }

    /// As [`parse`](Self::parse) reads it and `INFO` shows it.
    pub fn name(self) -> &'static str {
        match self {
            Self::Atomic => "atomic",
            Self::Split => "split",
        }
    }
}

impl Default for MultiKey {
    fn default() -> Self {
        Self::DEFAULT
    }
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
#[derive(Clone)]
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

    /// The keys of the list of an `MSET` and the lengths of their values.
    fn pair_sizes(&self) -> impl Iterator<Item = (&'a [u8], usize)> + Clone + use<'a> {
        let list = KeyList { rest: self.rest };
        std::iter::repeat(()).scan(list, |list, ()| {
            (!list.is_empty()).then(|| (list.bytes(), list.bytes().len()))
        })
    }

    /// The keys of the list `rest` of a `multi` command (without the
    /// positions of `MGET` and the values of `MSET`).
    fn keys(multi: Multi, rest: &'a [u8]) -> impl Iterator<Item = &'a [u8]> {
        let mut list = KeyList { rest };
        std::iter::from_fn(move || {
            if list.is_empty() {
                return None;
            }
            if multi == Multi::Mget {
                list.u32();
            }
            let key = list.bytes();
            if multi == Multi::Mset {
                list.bytes();
            }
            Some(key)
        })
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
    /// A [`OpKind::HotSet`] or [`OpKind::HotDrop`] was carried out.
    Ack,
    /// The shard did not carry out the `keys` keys it had of a multi-key
    /// command or of a transaction: the error reply, in the batch's
    /// `data`. See [`Body::Failed`].
    Failed { error: Range<usize>, keys: u32 },
    /// It is not known whether the operation was carried out: the
    /// connection that asked is to be closed. See [`Body::Abort`].
    // Only a replicated shard makes one.
    #[cfg_attr(not(feature = "replication"), allow(dead_code))]
    Abort { keys: u32 },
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
    /// Emptied batches for the receiving thread to use again, put in by the
    /// thread that hands the batch over (see "Work from other threads" in
    /// [`worker`](crate::worker)). They are no content: a batch that holds
    /// nothing else is empty, and [`clear`](Self::clear) leaves them.
    returned: Vec<Batch>,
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
            + self.returned.capacity() * size_of::<Batch>()
            + self
                .returned
                .iter()
                .map(Batch::allocated_bytes)
                .sum::<usize>()
    }

    /// The emptied batches that travel with this one, for the thread that
    /// receives it.
    pub fn returned_mut(&mut self) -> &mut Vec<Batch> {
        &mut self.returned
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

    fn push_ack(&mut self, round: u64) {
        self.replies.push(Reply {
            ticket: Ticket {
                conn: 0,
                slot: round,
            },
            outcome: Outcome::Ack,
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
    /// The `DEBUG CONNECTIONS` that the owner of the connections has still
    /// to answer; see [`take_asked`](Self::take_asked).
    asked: Vec<Ticket>,
    /// The thread that coordinates the snapshot this thread's shard is part
    /// of.
    coordinator: usize,
    /// Hot keys: copies of other shards' keys and this shard's keys copied
    /// out. `None` if turned off, or with one shard.
    hot: Option<HotKeys>,
    /// Scratch space for a reply that is held back.
    held_reply: Vec<u8>,
    /// Replies released by completed hot-key rounds, and those of ordered
    /// commands, until they are delivered ([`receive`](Self::receive)).
    released: Vec<Held>,
    /// Commands on keys of several shards are ordered across them
    /// ([`MultiKey::Atomic`]).
    atomic: bool,
    /// Not 0 while this thread coordinates an ordered command or its
    /// shard has a reservation: the one thing every other command tests.
    /// Without `atomic` a transaction that looks at all shards (with a
    /// `DBSIZE`, for example) is the one thing that makes it so.
    busy: usize,
    /// The commands ordered across shards; see the child module `ordered`.
    ordered: Box<Ordered>,
    /// The shard's member of its replication group and what waits for it,
    /// if the shard is replicated.
    #[cfg(feature = "replication")]
    replicated: Option<Box<replicated::Replicated>>,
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

    /// Changes what this thread does with commands on keys of several
    /// shards, which [`with_state`](Self::with_state) took from the state
    /// of the server. Every thread of a server is given the same, before
    /// any of them has dispatched a command.
    pub fn set_multi_key(&mut self, multi_key: MultiKey) {
        debug_assert!(self.ordered_idle(), "commands are under way");
        self.atomic = multi_key == MultiKey::Atomic;
    }

    /// Like [`new`](Self::new), for a thread of a server whose threads share
    /// `state`, which also says what the server does with commands on keys
    /// of several shards ([`ServerState::multi_key`]).
    pub fn with_state(id: usize, shards: usize, store: S, state: Arc<ServerState>) -> Self {
        assert!(id < shards, "thread {id} out of {shards}");
        let atomic = state.multi_key() == MultiKey::Atomic;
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
            asked: Vec::new(),
            coordinator: id,
            hot: (shards > 1).then(|| HotKeys::new(HotConfig::default(), shards)),
            held_reply: Vec::new(),
            released: Vec::new(),
            atomic,
            busy: 0,
            ordered: Box::default(),
            #[cfg(feature = "replication")]
            replicated: None,
        }
    }

    /// Turns hot-key copies on with `config`, or off with `None`. Only
    /// before the first request: all threads of a server must agree.
    pub fn set_hot_keys(&mut self, config: Option<HotConfig>) {
        self.hot = config
            .filter(|_| self.shards > 1)
            .map(|config| HotKeys::new(config, self.shards));
    }

    /// The hot-key figures of this thread.
    pub fn hot_stats(&self) -> hot::HotStats {
        self.hot.as_ref().map(HotKeys::stats).unwrap_or_default()
    }

    /// The figures of this thread's shard, with its hot-key figures.
    fn stats(&self) -> ShardStats {
        let mut stats = stats_of(self.engine.store());
        let hot = self.hot_stats();
        stats.hot_keys = hot.keys;
        stats.hot_copies = hot.copies;
        stats.hot_copy_bytes = hot.copy_bytes;
        stats.hot_hits = hot.hits;
        stats.hot_writes = hot.writes;
        stats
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
    ///
    /// Keys expire by the time of the store: the clock of the iteration,
    /// and on a replicated shard the time its log has been applied up to,
    /// which is the same on every member after the same entry.
    pub fn sweep(&mut self, budget: usize) -> Sweep {
        let now_ms = self.store_time();
        self.engine.store_mut().sweep(budget, now_ms)
    }

    /// The time by which the sweep and the cleaner let keys expire.
    fn store_time(&self) -> u64 {
        #[cfg(feature = "replication")]
        if let Some(time) = self.applied_time() {
            return time;
        }
        self.engine.now_ms()
    }

    /// Limits the replies that list the contents of a collection; see
    /// [`Engine::set_reply_limit`].
    pub fn set_reply_limit(&mut self, bytes: usize) {
        self.engine.set_reply_limit(bytes);
    }

    /// One step of the log cleaner of this thread's shard; see
    /// [`ServerStore::clean`].
    pub fn clean(&mut self, budget: usize) -> bool {
        let now_ms = self.store_time();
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
        if queue.queued().is_some() {
            return self.queue_command(conn, queue, name, request, raw);
        }
        let (command, routing) = match Command::parse(name) {
            Some(command) => (command, command.routing(request.len())),
            None => match ServerCommand::parse(name) {
                Some(command) => return self.server_command(command, conn, queue, request),
                None => match Control::parse(name) {
                    Some(control) => return self.control(control, conn, queue, request),
                    None => (Command::Ping, Routing::Anywhere),
                },
            },
        };
        if self.busy != 0 && self.dispatch_busy(conn, queue, command, routing, request, raw) {
            return;
        }
        match routing {
            // Includes arity errors and unknown commands.
            Routing::Anywhere => self.engine.execute(request, queue.local()),
            Routing::Key => {
                let key = request.get(1).unwrap_or_default();
                let hash = key_hash(key);
                let shard = shard_of_hashed(key, hash, self.shards);
                if shard == self.id {
                    return self.execute_here(conn, queue, request, command, Some(hash));
                }
                // A copy is used only if the connection waits for no result
                // from another thread: an earlier write or read of the key
                // still on its way to the owner must not be overtaken.
                if command == Command::Get
                    && queue.outstanding() == 0
                    && let Some(hot) = &mut self.hot
                    && hot.has_copies()
                    && let Some(value) = hot.read_copy(hash, key, self.engine.now_ms())
                {
                    return encode::bulk_string(queue.local(), value);
                }
                self.forward(shard, conn, queue, raw);
            }
            Routing::OneShard => {
                let mut keys = request.args().skip(1).step_by(2);
                let shard = shard_of(keys.next().unwrap_or_default(), self.shards);
                if !keys.all(|key| shard_of(key, self.shards) == shard) {
                    if self.atomic {
                        self.start_ordered(conn, queue, request, What::Msetnx);
                    } else {
                        encode::error(queue.local(), CROSS_SHARD);
                    }
                } else if shard == self.id {
                    self.execute_here(conn, queue, request, command, None);
                } else {
                    self.forward(shard, conn, queue, raw);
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

    /// Executes a command whose keys all belong to this thread's shard, for
    /// one of its connections. `hash` is the [`key_hash`] of its key if it
    /// has a single key.
    ///
    /// A write to a key that is copied out is answered only once every
    /// copy has the result.
    fn execute_here(
        &mut self,
        conn: u32,
        queue: &mut ReplyQueue,
        request: Request<'_, '_>,
        command: Command,
        hash: Option<u64>,
    ) {
        if !command.is_read() && self.hot.as_ref().is_some_and(HotKeys::has_replicated) {
            let keys = self.written_keys(request, command);
            if !keys.is_empty() {
                return self.execute_held(conn, queue, request, &keys);
            }
        }
        self.engine.execute(request, queue.local());
        if command == Command::Get
            && let Some(hash) = hash
        {
            let key = request.get(1).unwrap_or_default();
            self.observe_read(|| hash, key, true);
        }
    }

    /// Executes `request` for connection `conn` of this thread and holds the
    /// reply until the copies of `keys`, which it writes, have the result.
    fn execute_held(
        &mut self,
        conn: u32,
        queue: &mut ReplyQueue,
        request: Request<'_, '_>,
        keys: &[(u64, &[u8])],
    ) {
        let mut reply = std::mem::take(&mut self.held_reply);
        reply.clear();
        self.engine.execute(request, &mut reply);
        let ticket = Ticket {
            conn,
            slot: queue.pending(),
        };
        let held = Held::Local {
            ticket,
            body: HeldBody::Bytes(reply),
        };
        self.update_copies(keys, held);
    }

    /// Sends a whole command to `shard`, which answers it.
    fn forward(&mut self, shard: usize, conn: u32, queue: &mut ReplyQueue, raw: &[u8]) {
        let ticket = Ticket {
            conn,
            slot: queue.pending(),
        };
        self.send(shard, OpKind::Command, ticket, raw);
    }

    /// The keys of `keys` that this shard has copied out, with their
    /// [`key_hash`].
    fn copied_among<'k>(&self, keys: impl IntoIterator<Item = &'k [u8]>) -> Vec<(u64, &'k [u8])> {
        let Some(hot) = &self.hot else {
            return Vec::new();
        };
        keys.into_iter()
            .map(|key| (key_hash(key), key))
            .filter(|&(hash, key)| hot.is_replicated(hash, key))
            .collect()
    }

    /// The keys copied out that `command`, executed as a whole by this
    /// shard, writes.
    fn written_keys<'k>(&self, request: Request<'_, 'k>, command: Command) -> Vec<(u64, &'k [u8])> {
        match command {
            Command::Mset | Command::Msetnx => self.copied_among(request.args().skip(1).step_by(2)),
            _ => self.copied_among(request.get(1)),
        }
    }

    /// Counts a `GET` of `key`, of this shard, for hot-key detection, and
    /// acts on what it finds.
    ///
    /// `hash` is the key's [`key_hash`], computed only for the reads that are
    /// sampled.
    fn observe_read(&mut self, hash: impl FnOnce() -> u64, key: &[u8], local: bool) {
        let Some(hot) = &mut self.hot else {
            return;
        };
        if hot.skip_read() {
            return;
        }
        let hash = hash();
        let Observed {
            promote,
            window_ended,
        } = hot.observe_sample(hash, key, local);
        if window_ended {
            let rounds: Vec<_> = hot
                .cold_keys()
                .into_iter()
                .map(|(hash, key)| (hot.begin_round(vec![hash], Vec::new()), key))
                .collect();
            for (round, key) in rounds {
                self.send_copy_update(round, &key, None);
            }
        }
        if promote {
            self.promote(hash, key);
        }
    }

    /// Copies `key` of this shard to every other thread.
    fn promote(&mut self, hash: u64, key: &[u8]) {
        let Some((value, deadline)) = self.copyable(key) else {
            return;
        };
        let Some(hot) = &mut self.hot else {
            return;
        };
        if !hot.add_replicated(hash, key) {
            return;
        }
        let round = hot.begin_round(vec![hash], Vec::new());
        // Until `receive` finds the copies given up.
        self.engine.store_mut().hold(key);
        self.send_copy_update(round, key, Some((&value, deadline)));
    }

    /// The value and deadline (0: none) of `key` if a copy of it may be
    /// made: it exists and its value is not too large.
    fn copyable(&mut self, key: &[u8]) -> Option<(Vec<u8>, u64)> {
        let max_value = self.hot.as_ref()?.config().max_value;
        let now_ms = self.engine.now_ms();
        let store = self.engine.store_mut();
        let deadline = match store.expiry(key, now_ms) {
            KeyExpiry::Missing => return None,
            KeyExpiry::Never => 0,
            KeyExpiry::At(deadline) => deadline,
        };
        let value = store.get(key, now_ms)?;
        (value.len() <= max_value).then(|| (value.to_vec(), deadline))
    }

    /// Sends every other thread the new state of its copy of `key`: `value`
    /// and deadline, or `None` to remove it.
    fn send_copy_update(&mut self, round: u64, key: &[u8], value: Option<(&[u8], u64)>) {
        let ticket = Ticket {
            conn: 0,
            slot: round,
        };
        let mut message = Vec::new();
        let (kind, bytes) = match value {
            Some((value, deadline)) => {
                hot::encode_copy(&mut message, key, value, deadline);
                (OpKind::HotSet, &message[..])
            }
            None => (OpKind::HotDrop, key),
        };
        for shard in (0..self.shards).filter(|&shard| shard != self.id) {
            self.outgoing[shard].push_op(kind, ticket, bytes);
        }
    }

    /// After a write to the copied keys `keys` of this shard: sends every
    /// other thread their new state and holds `held`, the reply to the
    /// write, until all have acknowledged it.
    fn update_copies(&mut self, keys: &[(u64, &[u8])], held: Held) {
        let mut states = Vec::with_capacity(keys.len());
        for &(hash, key) in keys {
            let copyable = self.copyable(key);
            let Some(hot) = &mut self.hot else {
                return;
            };
            let dropping = hot.note_write(hash);
            let state = copyable.filter(|_| !dropping);
            if state.is_none() {
                hot.mark_dropping(hash);
            }
            states.push(state);
        }
        let Some(hot) = &mut self.hot else {
            return;
        };
        let round = hot.begin_round(keys.iter().map(|&(hash, _)| hash).collect(), vec![held]);
        for (&(_, key), state) in keys.iter().zip(&states) {
            let value = state
                .as_ref()
                .map(|(value, deadline)| (&value[..], *deadline));
            self.send_copy_update(round, key, value);
        }
    }

    /// Releases the replies of completed hot-key rounds: to this thread's
    /// connections through `deliver`, to other threads in their batches.
    fn release(&mut self, deliver: &mut impl FnMut(Ticket, Body<'_>)) {
        let mut released = std::mem::take(&mut self.released);
        for held in released.drain(..) {
            match held {
                Held::Reserved { age, attempt } => self.copies_taken_back(age, attempt),
                Held::Local { ticket, body } => match body {
                    HeldBody::Bytes(bytes) => {
                        deliver(ticket, Body::Bytes(&bytes));
                        self.held_reply = bytes;
                    }
                    HeldBody::Count { found, keys } => deliver(ticket, Body::Count { found, keys }),
                    HeldBody::Status { error, keys } => {
                        deliver(
                            ticket,
                            Body::Status {
                                error: &error,
                                keys,
                            },
                        );
                    }
                    HeldBody::Elements(elements) => deliver(ticket, Body::Elements(&elements)),
                    HeldBody::Failed { error, keys } => {
                        deliver(
                            ticket,
                            Body::Failed {
                                error: &error,
                                keys,
                            },
                        );
                    }
                    HeldBody::Stats(stats) => deliver(ticket, Body::Stats(*stats)),
                    HeldBody::Uncharge(bytes) => deliver(ticket, Body::Uncharge(bytes)),
                    HeldBody::Decided => deliver(ticket, Body::Decided),
                    HeldBody::Share(results) => deliver(ticket, Body::Share(&results)),
                    HeldBody::Watched(numbers) => deliver(ticket, Body::Watched(&numbers)),
                },
                Held::Remote {
                    body: HeldBody::Uncharge(_) | HeldBody::Decided,
                    ..
                } => debug_assert!(false, "only a connection of this thread is charged"),
                Held::Remote { to, ticket, body } => {
                    let back = &mut self.outgoing[to];
                    let start = back.data.len();
                    let outcome = match body {
                        HeldBody::Bytes(bytes) => {
                            back.data.extend_from_slice(&bytes);
                            self.held_reply = bytes;
                            Outcome::Bytes(start..back.data.len())
                        }
                        HeldBody::Count { found, keys } => Outcome::Count { found, keys },
                        HeldBody::Status { error, keys } => {
                            back.data.extend_from_slice(&error);
                            Outcome::Status {
                                error: start..back.data.len(),
                                keys,
                            }
                        }
                        HeldBody::Elements(elements) => {
                            back.data.extend_from_slice(&elements);
                            Outcome::Elements(start..back.data.len())
                        }
                        HeldBody::Failed { error, keys } => {
                            back.data.extend_from_slice(&error);
                            Outcome::Failed {
                                error: start..back.data.len(),
                                keys,
                            }
                        }
                        HeldBody::Stats(stats) => Outcome::Stats(stats),
                        HeldBody::Share(results) => {
                            back.push_op(OpKind::Ordered(Step::Results), ticket, &results);
                            continue;
                        }
                        HeldBody::Watched(numbers) => {
                            back.push_op(OpKind::Ordered(Step::Watched), ticket, &numbers);
                            continue;
                        }
                        HeldBody::Uncharge(_) | HeldBody::Decided => continue,
                    };
                    back.replies.push(Reply { ticket, outcome });
                }
            }
        }
        // What was released meanwhile is delivered by the caller's next
        // round; the emptied list is kept for its memory otherwise.
        if self.released.is_empty() {
            self.released = released;
        }
    }

    /// Delivers what completed hot-key rounds and ordered commands have
    /// released, and handles the messages this thread sent itself, until
    /// neither is left.
    fn release_all(&mut self, deliver: &mut impl FnMut(Ticket, Body<'_>)) {
        loop {
            self.run_local(deliver);
            if self.released.is_empty() {
                return;
            }
            self.release(deliver);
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
    /// When all keys belong to one shard the command is one operation,
    /// executed in one go. With keys on several shards it is handed to
    /// [`start_ordered`](Self::start_ordered), which makes it atomic across
    /// them. A server that splits such commands ([`MultiKey::Split`]), as a
    /// replicated one always does, splits it as described here, and it is
    /// then **not atomic across shards**: each shard handles its keys at its own
    /// time, other connections can see some keys of a `DEL` gone and others
    /// still there, and an `MGET` or `EXISTS` can combine states of
    /// different moments.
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
        // Keys of more than one shard: the command is ordered, so that it
        // is seen whole, unless the server splits such commands. On keys
        // of one shard it is one operation.
        if self.atomic && self.owners.iter().any(|&owner| owner != self.owners[0]) {
            return self.start_ordered(conn, queue, request, What::of(multi));
        }
        let writes_copies = matches!(multi, Multi::Del | Multi::Mset)
            && self.hot.as_ref().is_some_and(HotKeys::has_replicated);
        if all_local {
            if writes_copies {
                let keys = self.copied_among(request.args().skip(1).step_by(step));
                if !keys.is_empty() {
                    return self.execute_held(conn, queue, request, &keys);
                }
            }
            return self.engine.execute(request, queue.local());
        }

        // One pass over the keys appends each to the operation of its
        // shard. Every shard has a batch of its own, so the operations can
        // all be open at the same time.
        // The keys of this shard, and how many of them count.
        let (mut local, mut found) = (0u32, 0u32);
        // The bytes of the values of this shard, for an `MGET`.
        let mut kept = 0;
        // The keys of this shard that are copied out, if the command writes.
        let mut copied: Vec<(u64, &[u8])> = Vec::new();
        self.element.clear();
        if multi == Multi::Mset {
            let id = self.id as u32;
            let own = command::pair_sizes(request)
                .zip(&self.owners)
                .filter(|&(_, &owner)| owner == id)
                .map(|(lengths, _)| lengths);
            if let Err(error) = self.engine.store_mut().begin_batch(own) {
                command::store_error(&mut self.element, error);
            }
        }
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
                if writes_copies {
                    let hash = key_hash(key);
                    if self
                        .hot
                        .as_ref()
                        .is_some_and(|hot| hot.is_replicated(hash, key))
                    {
                        copied.push((hash, key));
                    }
                }
                match multi {
                    Multi::Mget => {
                        let start = Elements::begin(&mut self.element, position as u32);
                        // See `Elements`.
                        if kept <= self.engine.limit() {
                            self.engine.mget_element(key, &mut self.element);
                        }
                        kept += Elements::end(&mut self.element, start);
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

        if multi == Multi::Mset {
            self.engine.store_mut().end_batch();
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
        if local > 0 && !copied.is_empty() {
            // The part of this shard waits for the copies.
            let body = match multi {
                Multi::Del => HeldBody::Count { found, keys: local },
                _ => HeldBody::Status {
                    error: self.element.clone(),
                    keys: local,
                },
            };
            self.update_copies(&copied, Held::Local { ticket, body });
        } else if local > 0 {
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
        if self.element.capacity() > MAX_IDLE_ELEMENTS {
            self.element = Vec::new();
        }
    }

    /// Executes the keys of one shard of a multi-key command, listed in
    /// `keys`, and appends the result to `out`. `kept` bytes of values are
    /// in the reply already that an `MGET` is part of; see [`Elements`].
    fn execute_keys(
        engine: &mut Engine<S>,
        multi: Multi,
        keys: &[u8],
        mut kept: usize,
        out: &mut Vec<u8>,
    ) -> Outcome {
        let mut keys = KeyList { rest: keys };
        let start = out.len();
        let (mut handled, mut found) = (0u32, 0u32);
        if multi == Multi::Mset
            && let Err(error) = engine.store_mut().begin_batch(keys.pair_sizes())
        {
            command::store_error(out, error);
        }
        while !keys.is_empty() {
            handled += 1;
            match multi {
                Multi::Mget => {
                    let position = keys.u32();
                    let key = keys.bytes();
                    let element = Elements::begin(out, position);
                    if kept <= engine.limit() {
                        engine.mget_element(key, out);
                    }
                    kept += Elements::end(out, element);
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
        if multi == Multi::Mset {
            engine.store_mut().end_batch();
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
        // These look at all shards and name no key that would keep them in
        // order with the other commands of the connection: they wait for
        // the replies to those before them. What was sent before them can
        // still be waiting for a held key when they reach a shard, also on
        // a server that splits commands on several keys: a transaction that
        // looks at all shards holds its keys there too.
        if self.can_hold_keys()
            && queue.outstanding() > 0
            && matches!(
                command,
                ServerCommand::Dbsize
                    | ServerCommand::Info
                    | ServerCommand::Bgsave
                    | ServerCommand::Save
            )
        {
            return queue.wait_for_replies(true);
        }
        match command {
            ServerCommand::Debug if is_debug_connections(request) => {
                let slot = queue.pending();
                self.asked.push(Ticket { conn, slot });
            }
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
            ServerCommand::Member => encode::error(queue.local(), NO_MEMBERS),
        }
    }

    /// Whether a shard can hold keys for a command that is ordered across
    /// shards, so that other commands wait for them: everywhere but on a
    /// replicated server, which has no such commands and no transactions.
    fn can_hold_keys(&self) -> bool {
        #[cfg(feature = "replication")]
        return self.replicated.is_none();
        #[cfg(not(feature = "replication"))]
        true
    }

    /// `DBSIZE` and `INFO`: asks every shard for its figures; `reply` turns
    /// their sum into the reply. Like a multi-key command, this is not one
    /// instant across shards: each shard answers when the question reaches
    /// it.
    fn gather(&mut self, conn: u32, queue: &mut ReplyQueue, reply: StatsReply) {
        let own = self.stats();
        if self.shards == 1 {
            return reply.render(&own, queue.local());
        }
        let slot = queue.stats(self.shards, reply);
        for shard in 0..self.shards {
            let ticket = Ticket { conn, slot };
            if shard != self.id {
                self.send(shard, OpKind::Stats, ticket, &[]);
            } else if self.busy == 0 {
                queue.complete(slot, Body::Stats(own));
            } else {
                let from = self.id;
                self.look(Look::Stats { from, ticket });
                self.release_all(&mut |ticket, body| queue.complete(ticket.slot, body));
            }
        }
        if self.can_hold_keys() {
            // A shard may have to wait for a write another client has the
            // reply to, and must not count what this connection sends next.
            queue.wait_for_replies(false);
        }
    }

    /// `BGSAVE`, and `SAVE` if `wait`: starts a snapshot of every shard,
    /// with this thread as its coordinator. `BGSAVE` is answered at once,
    /// `SAVE` when the snapshot is complete (or has failed); unlike in
    /// Redis, other commands are served in the meantime.
    ///
    /// See the module documentation for what the snapshot contains.
    fn save(&mut self, conn: u32, queue: &mut ReplyQueue, wait: bool) {
        if let Err(error) = self.start_save() {
            return encode::error(queue.local(), error);
        }
        if !wait {
            return encode::simple_string(queue.local(), SAVE_STARTED);
        }
        let ticket = Ticket {
            conn,
            slot: queue.pending(),
        };
        if let Some(saving) = &mut self.saving {
            saving.waiters.push(ticket);
        }
    }

    /// Starts a snapshot of every shard, with this thread as its
    /// coordinator, unless there is a reason not to: the error reply.
    fn start_save(&mut self) -> Result<(), &'static str> {
        if !self.state.snapshots_enabled() {
            return Err(
                "ERR snapshots are disabled: the server was started without --snapshot-dir",
            );
        }
        let now_ms = self.engine.now_ms();
        let Some(generation) = self.state.begin_save(now_ms) else {
            return Err("ERR Background save already in progress");
        };
        self.saving = Some(Saving {
            generation,
            started_ms: now_ms,
            outcomes: vec![None; self.shards],
            handed_over: false,
            waiters: Vec::new(),
        });

        // The other shards start when this reaches them: behind everything
        // this thread has sent them so far, ahead of everything it sends
        // from now on.
        let ticket = Ticket { conn: 0, slot: 0 };
        for shard in (0..self.shards).filter(|&shard| shard != self.id) {
            self.outgoing[shard].push_op(OpKind::Snapshot, ticket, &generation.to_le_bytes());
        }
        self.coordinator = self.id;
        self.look(Look::Snapshot(generation));
        Ok(())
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
    /// `true` if a `DEBUG CONNECTIONS` waits for its answer.
    pub fn is_asked(&self) -> bool {
        !self.asked.is_empty()
    }

    /// The `DEBUG CONNECTIONS` that wait for their answer: what the thread
    /// holds for its connections, which the dispatcher does not know.
    pub fn take_asked(&mut self) -> Vec<Ticket> {
        std::mem::take(&mut self.asked)
    }

    /// Writes of copied keys whose copies have not all been acknowledged
    /// yet, and rounds that bring out or take back copies.
    pub fn hot_rounds(&self) -> usize {
        self.hot.as_ref().map_or(0, HotKeys::open_rounds)
    }

    /// Operations and results for thread `to` that have not been handed
    /// over yet.
    pub fn not_handed_over(&self, to: usize) -> (usize, usize) {
        let batch = &self.outgoing[to];
        (batch.ops.len(), batch.replies.len())
    }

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
            // Elsewhere it is not handled here.
            (Some(sub), 2) if sub.eq_ignore_ascii_case(b"CONNECTIONS") => {
                encode::error(out, "ERR Command not allowed inside a transaction");
            }
            (Some(sub), 3) if sub.eq_ignore_ascii_case(b"SHARD") => {
                let key = request.get(2).unwrap_or_default();
                encode::integer(out, shard_of(key, self.shards) as i64);
            }
            (Some(sub), 3) if sub.eq_ignore_ascii_case(b"COPY") => {
                let key = request.get(2).unwrap_or_default();
                let now_ms = self.engine.now_ms();
                let copied = self
                    .hot
                    .as_ref()
                    .and_then(|hot| hot.copy(key_hash(key), key, now_ms))
                    .is_some();
                encode::integer(out, i64::from(copied));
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
    /// `from`. On a replicated shard its writes and reads are handed to the
    /// shard's log instead, and their results follow when the log allows
    /// (see the child module `replicated`).
    pub fn receive(
        &mut self,
        from: usize,
        batch: &mut Batch,
        mut deliver: impl FnMut(Ticket, Body<'_>),
    ) {
        let mut results = 0;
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
                Outcome::Ack => {
                    if let Some(hot) = &mut self.hot {
                        let store = self.engine.store_mut();
                        hot.acknowledge(reply.ticket.slot, &mut self.released, |key| {
                            store.unhold(key);
                        });
                    }
                    continue;
                }
                Outcome::Failed { error, keys } => Body::Failed {
                    error: &batch.data[error.clone()],
                    keys: *keys,
                },
                &Outcome::Abort { keys } => Body::Abort { keys },
            };
            results += 1;
            deliver(reply.ticket, body);
        }
        self.awaiting = self.awaiting.saturating_sub(results);
        if !self.released.is_empty() {
            self.release_all(&mut deliver);
        }
        for outcome in batch.saved.drain(..) {
            self.record(from, outcome);
        }

        // Once per batch, not per operation.
        #[cfg(feature = "replication")]
        {
            if self.replicated.is_some() {
                self.receive_replicated(from, &batch.ops, &batch.data);
                batch.clear();
                return;
            }
        }
        for chunk in batch.ops.chunks(PREFETCH_BATCH) {
            self.receive_ops(from, chunk, &batch.data, &mut deliver);
        }
        batch.clear();
        // The replies of ordered commands decided by this batch, and of
        // the commands that waited for the keys they let go.
        self.release_all(&mut deliver);
    }

    /// Executes operations received from thread `from`, after starting to
    /// load what they will read (see [`prefetch`](Self::prefetch)).
    fn receive_ops(
        &mut self,
        from: usize,
        ops: &[Op],
        data: &[u8],
        deliver: &mut impl FnMut(Ticket, Body<'_>),
    ) {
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
                    // Copies of hot keys of another shard: nothing to load.
                    OpKind::HotSet | OpKind::HotDrop | OpKind::Member => None,
                    OpKind::Ordered(_) => None,
                };
                if let Some(key) = key {
                    keys[n] = key;
                    n += 1;
                }
            }
            self.prefetch(&keys[..n]);
        }
        // Taken out for the loop: a request it parses borrows it.
        let mut parser = std::mem::take(&mut self.parser);
        for op in ops {
            let bytes = &data[op.bytes.clone()];
            let start = self.outgoing[from].data.len();
            let outcome = match op.kind {
                OpKind::Ordered(step) => {
                    self.ordered_step(from, step, op.ticket, bytes, deliver);
                    self.run_local(deliver);
                    continue;
                }
                OpKind::Command => {
                    match parser.parse(bytes) {
                        Ok(Parsed::Request(request)) => {
                            if self.busy == 0 || !self.receive_busy(from, op.ticket, request, bytes)
                            {
                                self.execute_for(from, op.ticket, request);
                            }
                            continue;
                        }
                        // The sending thread parsed these very bytes.
                        _ => encode::error(
                            &mut self.outgoing[from].data,
                            "ERR internal error: bad request",
                        ),
                    }
                    Outcome::Bytes(start..self.outgoing[from].data.len())
                }
                OpKind::Keys(multi) => {
                    if self.busy == 0 || !self.receive_keys_busy(from, op.ticket, multi, bytes) {
                        self.execute_keys_for(from, op.ticket, multi, bytes);
                    }
                    continue;
                }
                OpKind::Stats => {
                    let ticket = op.ticket;
                    self.look(Look::Stats { from, ticket });
                    continue;
                }
                OpKind::Snapshot => {
                    let generation = <[u8; 8]>::try_from(bytes).map(u64::from_le_bytes);
                    debug_assert!(generation.is_ok(), "malformed snapshot request");
                    if let Ok(generation) = generation {
                        self.coordinator = from;
                        self.look(Look::Snapshot(generation));
                    }
                    continue;
                }
                OpKind::HotSet | OpKind::HotDrop => {
                    if let Some(hot) = &mut self.hot {
                        if op.kind == OpKind::HotDrop {
                            hot.remove_copy(key_hash(bytes), bytes);
                        } else if let Some((key, value, deadline)) = hot::decode_copy(bytes) {
                            hot.store_copy(key_hash(key), key, value, deadline);
                        } else {
                            debug_assert!(false, "malformed hot-key copy");
                        }
                    }
                    self.outgoing[from].push_ack(op.ticket.slot);
                    continue;
                }
                OpKind::Member => {
                    debug_assert!(false, "only a replicated shard is sent one");
                    encode::error(&mut self.outgoing[from].data, NO_MEMBERS);
                    Outcome::Bytes(start..self.outgoing[from].data.len())
                }
            };
            self.outgoing[from].replies.push(Reply {
                ticket: op.ticket,
                outcome,
            });
        }
        self.parser = parser;
    }

    /// Executes the keys of a multi-key command that thread `from` sent,
    /// all of this shard, and appends the result to the batch bound for
    /// `from`, unless they include a copied key that is written: then the
    /// result is held until the copies have it.
    fn execute_keys_for(&mut self, from: usize, ticket: Ticket, multi: Multi, bytes: &[u8]) {
        let copied = match multi {
            Multi::Del | Multi::Mset if self.hot.as_ref().is_some_and(HotKeys::has_replicated) => {
                self.copied_among(KeyList::keys(multi, bytes))
            }
            _ => Vec::new(),
        };
        if copied.is_empty() {
            let outcome = Self::execute_keys(
                &mut self.engine,
                multi,
                bytes,
                0,
                &mut self.outgoing[from].data,
            );
            self.outgoing[from].replies.push(Reply { ticket, outcome });
            return;
        }
        // The part of this shard waits for the copies.
        let mut out = std::mem::take(&mut self.held_reply);
        out.clear();
        let body = match Self::execute_keys(&mut self.engine, multi, bytes, 0, &mut out) {
            Outcome::Count { found, keys } => HeldBody::Count { found, keys },
            Outcome::Status { error, keys } => HeldBody::Status {
                error: out[error].to_vec(),
                keys,
            },
            _ => unreachable!("only DEL and MSET write"),
        };
        self.held_reply = out;
        let held = Held::Remote {
            to: from,
            ticket,
            body,
        };
        self.update_copies(&copied, held);
    }

    /// Executes a command thread `from` sent and appends the reply to the
    /// batch bound for `from`, unless it writes a copied key: then the reply
    /// is held until the copies have the result.
    fn execute_for(&mut self, from: usize, ticket: Ticket, request: Request<'_, '_>) {
        let command = request.name().and_then(Command::parse);
        if let Some(command) = command
            && !command.is_read()
            && self.hot.as_ref().is_some_and(HotKeys::has_replicated)
        {
            let keys = self.written_keys(request, command);
            if !keys.is_empty() {
                let mut reply = std::mem::take(&mut self.held_reply);
                reply.clear();
                self.engine.execute(request, &mut reply);
                let held = Held::Remote {
                    to: from,
                    ticket,
                    body: HeldBody::Bytes(reply),
                };
                return self.update_copies(&keys, held);
            }
        }
        let back = &mut self.outgoing[from];
        let start = back.data.len();
        self.engine.execute(request, &mut back.data);
        back.replies.push(Reply {
            ticket,
            outcome: Outcome::Bytes(start..back.data.len()),
        });
        // After the reply is complete: a copy made now goes into the same
        // batch.
        if command == Some(Command::Get) {
            let key = request.get(1).unwrap_or_default();
            self.observe_read(|| key_hash(key), key, false);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::ops::ControlFlow;

    use shardcoredb_storage::{
        CollectionError, CollectionStore, Element, HashMapStore, HashSize, KeyType, ListSize,
        ScoreBound, SetSize, ShardStore, SortedAddRule, SortedAdded, SortedSetSize, WrongType,
    };

    use super::*;

    /// Two keys per shard for `shards` shards: `keys[shard]`.
    pub(super) fn keys_by_shard(shards: usize) -> Vec<[String; 2]> {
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

    pub(super) fn dispatch<S: ServerStore>(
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

    /// Hands batches around until none is left; every result is for
    /// `queue`, the one connection of the test.
    pub(super) fn hand_around(d: &mut [Dispatcher<HashMapStore>], queue: &mut ReplyQueue) {
        loop {
            let mut moved = false;
            for from in 0..d.len() {
                for to in 0..d.len() {
                    if from == to || d[from].outgoing_mut(to).is_empty() {
                        continue;
                    }
                    let mut batch = std::mem::take(d[from].outgoing_mut(to));
                    d[to].receive(from, &mut batch, |ticket, body| {
                        assert_eq!(ticket.conn, 7);
                        queue.complete(ticket.slot, body);
                    });
                    moved = true;
                }
            }
            if !moved {
                return;
            }
        }
    }

    pub(super) fn ready(queue: &mut ReplyQueue) -> String {
        String::from_utf8(std::mem::take(queue.ready_mut())).unwrap()
    }

    #[test]
    fn results_between_threads_keep_their_size() {
        assert_eq!(size_of::<Outcome>(), 24);
        assert_eq!(size_of::<Reply>(), 40);
    }

    #[test]
    fn replication_costs_the_dispatcher_one_pointer_and_only_when_compiled_in() {
        // The store is left out: only the dispatcher's own fields count.
        let own = size_of::<Dispatcher<()>>();
        let pointer = if cfg!(feature = "replication") {
            size_of::<usize>()
        } else {
            0
        };
        assert_eq!(own, 640 + pointer);
    }

    #[test]
    fn a_failed_part_and_an_abort_reach_the_reply_queue() {
        let keys = keys_by_shard(2);
        let mut d0 = Dispatcher::new(0, 2, HashMapStore::new());
        let mut queue = ReplyQueue::new();
        let [far, further] = [keys[1][0].as_bytes(), keys[1][1].as_bytes()];
        dispatch(&mut d0, &mut queue, &[b"DEL", far, further]);
        dispatch(&mut d0, &mut queue, &[b"GET", far]);
        dispatch(&mut d0, &mut queue, &[b"PING"]);
        assert_eq!(d0.awaiting(), 2);
        assert_eq!(queue.outstanding(), 3);
        // The other thread does not execute them: its shard refuses the
        // keys of the `DEL`, and what became of the `GET` is not known.
        d0.outgoing_mut(1).clear();

        let error = b"-TRYAGAIN not now\r\n";
        let mut batch = Batch {
            data: error.to_vec(),
            ..Batch::default()
        };
        batch.replies.push(Reply {
            ticket: Ticket { conn: 7, slot: 0 },
            outcome: Outcome::Failed {
                error: 0..error.len(),
                keys: 2,
            },
        });
        batch.replies.push(Reply {
            ticket: Ticket { conn: 7, slot: 1 },
            outcome: Outcome::Abort { keys: 1 },
        });
        d0.receive(1, &mut batch, |ticket, body| {
            assert_eq!(ticket.conn, 7);
            queue.complete(ticket.slot, body);
        });
        assert!(batch.is_empty());
        assert_eq!(d0.awaiting(), 0);
        assert!(queue.is_settled() && queue.is_aborted() && queue.is_cut_off());
        assert_eq!(ready(&mut queue), "-TRYAGAIN not now\r\n");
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
    fn mget_and_del_across_shards_are_gathered_whole() {
        let keys = keys_by_shard(3);
        let mut d: Vec<_> = (0..3)
            .map(|id| Dispatcher::new(id, 3, HashMapStore::new()))
            .collect();
        let mut queue = ReplyQueue::new();
        let [a, b, c] = [&keys[0][0], &keys[1][0], &keys[2][0]].map(|key| key.as_bytes());
        let missing = keys[2][1].as_bytes();

        for (key, value) in [(a, &b"1"[..]), (b, b"2"), (c, b"3")] {
            dispatch(&mut d[0], &mut queue, &[b"SET", key, value]);
        }
        dispatch(&mut d[0], &mut queue, &[b"MGET", c, a, missing, b, c]);
        dispatch(&mut d[0], &mut queue, &[b"DEL", b, missing, a, c, b]);
        dispatch(&mut d[0], &mut queue, &[b"MGET", a, b, c]);

        hand_around(&mut d, &mut queue);
        assert_eq!(
            ready(&mut queue),
            "+OK\r\n+OK\r\n+OK\r\n\
             *5\r\n$1\r\n3\r\n$1\r\n1\r\n$-1\r\n$1\r\n2\r\n$1\r\n3\r\n\
             :3\r\n\
             *3\r\n$-1\r\n$-1\r\n$-1\r\n"
        );
        assert!(queue.is_settled());
        assert_eq!(d[0].awaiting(), 0);
        assert!(d.iter().all(Dispatcher::ordered_idle));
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
    fn a_multi_key_command_across_shards_reserves_its_keys_on_each() {
        let keys = keys_by_shard(3);
        let mut d: Vec<_> = (0..3)
            .map(|id| Dispatcher::new(id, 3, HashMapStore::new()))
            .collect();
        let mut queue = ReplyQueue::new();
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
            &mut d[0],
            &mut queue,
            &[b"MSET", b0, b"1", a0, b"2", c0, b"3", b1, b"4", a1, b"5"],
        );
        dispatch(
            &mut d[0],
            &mut queue,
            &[b"MGET", b1, c1, a0, b0, c0, a1, b0],
        );
        dispatch(&mut d[0], &mut queue, &[b"EXISTS", b0, b1, c0, c1, a0]);
        dispatch(&mut d[0], &mut queue, &[b"DEL", b0, b1, c1, a1]);
        // Nothing is stored before every shard holds its keys.
        assert_eq!(d[0].store().len(), 0);
        // One message per other shard a command has keys on.
        let reserve = [OpKind::Ordered(Step::Reserve); 4];
        assert_eq!(kinds(&mut d[0], 1), reserve);
        assert_eq!(kinds(&mut d[0], 2), reserve);
        assert_eq!(d[0].awaiting(), 8);

        hand_around(&mut d, &mut queue);
        assert_eq!(
            ready(&mut queue),
            "+OK\r\n\
             *7\r\n$1\r\n4\r\n$-1\r\n$1\r\n2\r\n$1\r\n1\r\n$1\r\n3\r\n$1\r\n5\r\n$1\r\n1\r\n\
             :4\r\n:3\r\n"
        );
        assert_eq!(
            (d[0].store().len(), d[1].store().len(), d[2].store().len()),
            (1, 0, 1)
        );
        assert!(queue.is_settled());
        assert_eq!(d[0].awaiting(), 0);
        assert!(d.iter().all(Dispatcher::ordered_idle));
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
    fn msetnx_stores_all_its_pairs_or_none() {
        let keys = keys_by_shard(2);
        let mut d0 = Dispatcher::new(0, 2, HashMapStore::new());
        let mut d1 = Dispatcher::new(1, 2, HashMapStore::new());
        let mut queue = ReplyQueue::new();
        let [a0, a1, b0, b1] =
            [&keys[0][0], &keys[0][1], &keys[1][0], &keys[1][1]].map(|key| key.as_bytes());

        // Keys of two shards: answered when both hold their key, stored
        // after that.
        dispatch(&mut d0, &mut queue, &[b"MSETNX", a0, b"1", b0, b"2"]);
        assert_eq!(kinds(&mut d0, 1), [OpKind::Ordered(Step::Reserve)]);
        hand_over(&mut d0, &mut d1, &mut queue);
        assert_eq!(kinds(&mut d1, 0), [OpKind::Ordered(Step::Accepted)]);
        hand_over(&mut d1, &mut d0, &mut queue);
        assert_eq!(ready(&mut queue), ":1\r\n");
        assert_eq!(kinds(&mut d0, 1), [OpKind::Ordered(Step::Run)]);
        hand_over(&mut d0, &mut d1, &mut queue);
        assert_eq!((d0.store().len(), d1.store().len()), (1, 1));

        // One of the keys exists on the other shard: nothing is stored on
        // this one.
        dispatch(&mut d0, &mut queue, &[b"MSETNX", a1, b"3", b0, b"4"]);
        hand_over(&mut d0, &mut d1, &mut queue);
        hand_over(&mut d1, &mut d0, &mut queue);
        assert_eq!(ready(&mut queue), ":0\r\n");
        assert_eq!(kinds(&mut d0, 1), [OpKind::Ordered(Step::Withdraw)]);
        hand_over(&mut d0, &mut d1, &mut queue);
        assert_eq!((d0.store().len(), d1.store().len()), (1, 1));
        assert!(d0.ordered_idle() && d1.ordered_idle());

        // All keys on the other shard: executed there as a whole.
        dispatch(&mut d0, &mut queue, &[b"MSETNX", b1, b"1"]);
        dispatch(&mut d0, &mut queue, &[b"MSETNX", b1, b"3", b0, b"4"]);
        dispatch(&mut d0, &mut queue, &[b"MSETNX", a0, b"5"]);
        assert_eq!(kinds(&mut d0, 1), [OpKind::Command, OpKind::Command]);
        hand_over(&mut d0, &mut d1, &mut queue);
        hand_over(&mut d1, &mut d0, &mut queue);
        assert_eq!(ready(&mut queue), ":1\r\n:0\r\n:0\r\n");
        assert_eq!((d0.store().len(), d1.store().len()), (1, 2));
    }

    /// A dispatcher of a server that splits commands on keys of several
    /// shards ([`MultiKey::Split`]).
    pub(super) fn split(id: usize, shards: usize) -> Dispatcher<HashMapStore> {
        let mut dispatcher = Dispatcher::new(id, shards, HashMapStore::new());
        dispatcher.set_multi_key(MultiKey::Split);
        dispatcher
    }

    #[test]
    fn a_multi_key_command_sends_one_operation_per_shard() {
        let keys = keys_by_shard(3);
        let mut d: Vec<_> = (0..3).map(|id| split(id, 3)).collect();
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
    fn msetnx_runs_on_the_one_shard_of_its_keys() {
        let keys = keys_by_shard(2);
        let mut d0 = split(0, 2);
        let mut d1 = split(1, 2);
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
        let mut d: Vec<_> = (0..3).map(|id| split(id, 3)).collect();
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
    fn mget_and_del_are_split_per_key_and_gathered() {
        let keys = keys_by_shard(3);
        let mut d: Vec<_> = (0..3).map(|id| split(id, 3)).collect();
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
    fn exists_across_shards_counts_duplicates_and_is_followed_in_order() {
        let keys = keys_by_shard(3);
        let mut d: Vec<_> = (0..3)
            .map(|id| Dispatcher::new(id, 3, HashMapStore::new()))
            .collect();
        let mut queue = ReplyQueue::new();
        let [a, b, c] = [&keys[0][0], &keys[1][0], &keys[2][0]].map(|key| key.as_bytes());
        let missing = keys[1][1].as_bytes();

        for key in [a, b, c] {
            dispatch(&mut d[0], &mut queue, &[b"SET", key, b"v"]);
        }
        dispatch(
            &mut d[0],
            &mut queue,
            &[b"EXISTS", a, b, missing, c, b, a, a],
        );
        // These two name keys of the command before them, which is not
        // decided yet, so they are reserved on their shard and take effect
        // after it.
        dispatch(&mut d[0], &mut queue, &[b"exists", b]);
        dispatch(&mut d[0], &mut queue, &[b"EXISTS", missing, missing]);
        // One message per other shard a command has keys on.
        assert_eq!(d[0].awaiting(), 2 + 2 + 1 + 1);
        assert_eq!(d[0].ordered_stats().followers, 2);
        hand_around(&mut d, &mut queue);
        assert_eq!(ready(&mut queue), "+OK\r\n+OK\r\n+OK\r\n:6\r\n:1\r\n:0\r\n");
        assert!(queue.is_settled());
        assert_eq!(d[0].awaiting(), 0);
        assert!(d.iter().all(Dispatcher::ordered_idle));
    }

    /// Every shard judges the deadlines of a command by the clock of its
    /// coordinator, whatever its own clock says.
    #[test]
    fn deadlines_of_a_command_across_shards_are_judged_by_one_time() {
        let keys = keys_by_shard(3);
        let mut d: Vec<_> = (0..3)
            .map(|id| Dispatcher::new(id, 3, HashMapStore::new()))
            .collect();
        let mut queue = ReplyQueue::new();
        let [a, b, c] = [&keys[0][0], &keys[1][0], &keys[2][0]].map(|key| key.as_bytes());
        dispatch(&mut d[0], &mut queue, &[b"SET", a, b"1", b"PXAT", b"2000"]);
        dispatch(&mut d[0], &mut queue, &[b"SET", b, b"2", b"PXAT", b"2001"]);
        hand_around(&mut d, &mut queue);
        assert_eq!(ready(&mut queue), "+OK\r\n+OK\r\n");

        let mut mget_at = |d: &mut [Dispatcher<HashMapStore>], own: u64, other: u64| {
            d[0].set_now_ms(own);
            d[1].set_now_ms(other);
            dispatch(&mut d[0], &mut queue, &[b"MGET", a, b]);
            hand_around(d, &mut queue);
            ready(&mut queue)
        };
        let both = "*2\r\n$1\r\n1\r\n$1\r\n2\r\n";
        assert_eq!(mget_at(&mut d, 2000, 2500), both);
        assert_eq!(mget_at(&mut d, 2001, 2500), "*2\r\n$-1\r\n$1\r\n2\r\n");
        assert_eq!(mget_at(&mut d, 2002, 1500), "*2\r\n$-1\r\n$-1\r\n");

        // The other shard goes on from the time it was told, and a command
        // whose coordinator is behind does not find the key again.
        assert_eq!(d[1].engine.now_ms(), 2002);
        d[2].set_now_ms(1500);
        dispatch(&mut d[2], &mut queue, &[b"MGET", b, c]);
        hand_around(&mut d, &mut queue);
        assert_eq!(ready(&mut queue), "*2\r\n$-1\r\n$-1\r\n");
        assert!(d.iter().all(Dispatcher::ordered_idle));
    }

    /// A shard that has accepted a write does not count its keys before
    /// that write has run: the client may have the reply already.
    #[test]
    fn dbsize_counts_a_command_that_has_been_answered() {
        let keys = keys_by_shard(3);
        let mut d: Vec<_> = (0..3)
            .map(|id| Dispatcher::new(id, 3, HashMapStore::new()))
            .collect();
        let mut queue = ReplyQueue::new();
        let mut other = ReplyQueue::new();
        let [a, b] = [&keys[0][0], &keys[1][0]].map(|key| key.as_bytes());
        {
            let [d0, d1, d2] = &mut d[..] else {
                unreachable!()
            };
            dispatch(d0, &mut queue, &[b"MSET", a, b"1", b, b"2"]);
            hand_over(d0, d1, &mut queue);
            hand_over(d1, d0, &mut queue);
            assert_eq!(ready(&mut queue), "+OK\r\n");

            // Another client has seen that reply. Its question reaches the
            // second shard before the message that lets the write run.
            dispatch(d2, &mut other, &[b"DBSIZE"]);
            hand_over(d2, d1, &mut other);
            assert_eq!(d1.ordered_stats().counts_postponed, 1);
            assert!(d1.outgoing_mut(2).is_empty());
            hand_over(d0, d1, &mut queue);
        }
        hand_around(&mut d, &mut other);
        assert_eq!(ready(&mut other), ":2\r\n");
        assert!(d.iter().all(Dispatcher::ordered_idle));
    }

    /// `DBSIZE` names no key that would keep it in order with the commands
    /// of its connection, so it waits for the replies to those before it,
    /// and those after it wait for its own.
    #[test]
    fn dbsize_keeps_its_place_in_a_pipeline() {
        for multi_key in [MultiKey::Atomic, MultiKey::Split] {
            dbsize_keeps_its_place(multi_key);
        }
    }

    fn dbsize_keeps_its_place(multi_key: MultiKey) {
        let keys = keys_by_shard(2);
        let mut d: Vec<_> = (0..2)
            .map(|id| Dispatcher::new(id, 2, HashMapStore::new()))
            .collect();
        d.iter_mut().for_each(|d| d.set_multi_key(multi_key));
        let mut queue = ReplyQueue::new();
        let [a, b] = [&keys[0][0], &keys[1][0]].map(|key| key.as_bytes());
        dispatch(&mut d[0], &mut queue, &[b"MSET", a, b"1", b, b"2"]);
        assert!(!queue.waits_for_replies());
        dispatch(&mut d[0], &mut queue, &[b"DBSIZE"]);
        assert!(queue.waits_for_replies());
        assert!(queue.take_again() && !queue.take_again());
        hand_around(&mut d, &mut queue);
        assert_eq!(ready(&mut queue), "+OK\r\n");
        assert!(!queue.waits_for_replies());

        dispatch(&mut d[0], &mut queue, &[b"DBSIZE"]);
        assert!(queue.waits_for_replies() && !queue.take_again());
        hand_around(&mut d, &mut queue);
        assert_eq!(ready(&mut queue), ":2\r\n");
        assert!(!queue.waits_for_replies());
    }

    /// Also on a server that splits commands on several keys, a transaction
    /// that looks at all shards holds its keys. A `SET` can wait for it
    /// there, and the `DBSIZE`, `INFO`, `BGSAVE` or `SAVE` sent behind it
    /// has to wait as well.
    #[test]
    fn dbsize_comes_after_a_write_that_waits_for_a_transaction() {
        for multi_key in [MultiKey::Atomic, MultiKey::Split] {
            let keys = keys_by_shard(3);
            let b = keys[1][0].as_bytes();
            let state = Arc::new(ServerState::new(0, true, None));
            let mut d: Vec<_> = (0..3)
                .map(|id| Dispatcher::with_state(id, 3, HashMapStore::new(), Arc::clone(&state)))
                .collect();
            d.iter_mut().for_each(|d| d.set_multi_key(multi_key));
            let (mut queue, mut other) = (ReplyQueue::new(), ReplyQueue::new());
            let [d0, d1, d2] = &mut d[..] else {
                unreachable!()
            };
            for command in [&[b"MULTI" as &[u8]][..], &[b"GET", b], &[b"DBSIZE"]] {
                dispatch(d2, &mut other, command);
            }
            dispatch(d2, &mut other, &[b"EXEC"]);
            // The key is held, and the transaction is not decided.
            hand_over(d2, d1, &mut other);
            dispatch(d0, &mut queue, &[b"SET", b, b"v"]);
            hand_over(d0, d1, &mut queue);
            assert!(d1.outgoing_mut(0).is_empty(), "the write waits");
            for command in [&b"DBSIZE"[..], b"INFO", b"BGSAVE", b"SAVE"] {
                dispatch(d0, &mut queue, &[command]);
                assert!(queue.take_again(), "{multi_key:?}");
                assert_eq!(queue.outstanding(), 1);
            }
            assert!(!state.saving());

            // What hands a batch to another thread delivers for one queue.
            hand_over(d1, d2, &mut other);
            hand_over(d2, d1, &mut other);
            hand_over(d2, d0, &mut other);
            hand_over(d0, d2, &mut other);
            hand_over(d1, d2, &mut other);
            // The write has run before its `DBSIZE` got there.
            assert!(ready(&mut other).ends_with("*2\r\n$-1\r\n:1\r\n"));
            hand_over(d1, d0, &mut queue);
            assert_eq!(ready(&mut queue), "+OK\r\n");
            dispatch(d0, &mut queue, &[b"DBSIZE"]);
            assert!(!queue.take_again());
            hand_around(&mut d, &mut queue);
            assert_eq!(ready(&mut queue), ":1\r\n");
        }
    }

    /// Of an `MGET` whose reply is longer than a connection may hold, each
    /// shard keeps the limit and one value more, wherever the keys are, and
    /// so much that the connection is closed.
    #[test]
    fn an_mget_keeps_no_more_than_the_limit() {
        const LIMIT: usize = 10_000;
        const VALUE: usize = 1_000;
        let keys = keys_by_shard(3);
        let value = vec![b'v'; VALUE];
        for multi_key in [MultiKey::Atomic, MultiKey::Split] {
            for shards in [1, 3] {
                // Of this thread, of another one, and of all.
                for of in [&[0][..], &[1], &[0, 1, 2]] {
                    let mut d: Vec<_> = (0..shards)
                        .map(|id| Dispatcher::new(id, shards, HashMapStore::new()))
                        .collect();
                    for d in &mut d {
                        d.set_multi_key(multi_key);
                        d.set_reply_limit(LIMIT);
                    }
                    let mut queue = ReplyQueue::new();
                    let keys: Vec<&[u8]> = of.iter().map(|&at| keys[at][0].as_bytes()).collect();
                    for key in &keys {
                        dispatch(&mut d[0], &mut queue, &[b"SET", key, &value]);
                    }
                    hand_around(&mut d, &mut queue);
                    ready(&mut queue);
                    for (rounds, fits) in [(9, true), (200, false)] {
                        let mut mget: Vec<&[u8]> = vec![b"MGET"];
                        mget.extend(keys.iter().cycle().take(rounds * keys.len().min(shards)));
                        let asked = mget.len() - 1;
                        dispatch(&mut d[0], &mut queue, &mget);
                        hand_around(&mut d, &mut queue);
                        assert_eq!(queue.outstanding(), 0);
                        let reply = ready(&mut queue);
                        let context = format!("{multi_key:?}, {shards} shards, {of:?}");
                        if fits {
                            let whole = "*".len() + 4 + asked * (VALUE + 9);
                            assert!(reply.len().abs_diff(whole) < 4, "{context}");
                            continue;
                        }
                        let parts = keys.len().min(shards);
                        assert!(reply.len() > LIMIT, "{context}");
                        let most = parts * (LIMIT + VALUE + 9) + 6;
                        assert!(reply.len() <= most, "{context}: {}", reply.len());
                    }
                }
            }
        }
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

    /// The next request of a pipeline on thread 0 of two, which is taken when
    /// the connection takes requests.
    fn in_pipeline(
        d0: &mut Dispatcher<HashMapStore>,
        d1: &mut Dispatcher<HashMapStore>,
        queue: &mut ReplyQueue,
        argv: &[&[u8]],
    ) {
        while queue.waits_for_replies() {
            hand_over(d0, d1, queue);
            hand_over(d1, d0, queue);
        }
        dispatch(d0, queue, argv);
        if queue.take_again() {
            in_pipeline(d0, d1, queue, argv);
        }
    }

    #[test]
    fn dbsize_adds_up_the_shards_in_the_order_of_the_pipeline() {
        let keys = keys_by_shard(2);
        let mut d0 = split(0, 2);
        let mut d1 = split(1, 2);
        let mut queue = ReplyQueue::new();

        dispatch(&mut d0, &mut queue, &[b"DBSIZE"]);
        // Nothing is answered before the other shard has been asked.
        assert_eq!(ready(&mut queue), "");
        for command in [
            &[b"SET", keys[1][0].as_bytes(), b"v"][..],
            &[b"SET", keys[0][0].as_bytes(), b"v"],
            &[b"SET", keys[0][1].as_bytes(), b"v"],
            &[b"DBSIZE"],
            &[b"SET", keys[1][1].as_bytes(), b"v"],
            &[b"dbsize"],
            &[b"DBSIZE", b"now"],
        ] {
            in_pipeline(&mut d0, &mut d1, &mut queue, command);
        }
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
        let mut d0 = split(0, 2);
        let mut d1 = split(1, 2);
        let mut queue = ReplyQueue::new();
        dispatch(&mut d0, &mut queue, &[b"SET", keys[0][0].as_bytes(), b"v"]);
        dispatch(
            &mut d0,
            &mut queue,
            &[b"SET", keys[1][0].as_bytes(), b"v", b"EX", b"1000"],
        );
        dispatch(&mut d0, &mut queue, &[b"SET", keys[1][1].as_bytes(), b"v"]);
        in_pipeline(&mut d0, &mut d1, &mut queue, &[b"INFO"]);
        in_pipeline(&mut d0, &mut d1, &mut queue, &[b"INFO", b"keyspace"]);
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
        in_pipeline(&mut d0, &mut d1, &mut queue, &[b"BGSAVE"]);
        dispatch(
            &mut d0,
            &mut queue,
            &[b"SET", keys[1][1].as_bytes(), b"after"],
        );
        assert!(state.saving());
        // The first write has been answered, and the second is sent behind
        // the request to start.
        let kinds: Vec<OpKind> = d0.outgoing_mut(1).ops.iter().map(|op| op.kind).collect();
        assert_eq!(kinds, [OpKind::Snapshot, OpKind::Command]);

        // A second one is refused, from any thread, waiting or not.
        in_pipeline(&mut d0, &mut d1, &mut queue, &[b"BGSAVE"]);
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

    #[test]
    fn emptied_batches_that_travel_with_a_batch_are_not_its_content() {
        let mut spare = Batch::new();
        let ticket = Ticket { conn: 0, slot: 0 };
        spare.push_op(OpKind::Keys(Multi::Del), ticket, b"some key");
        spare.clear();
        let allocated = spare.allocated_bytes();

        let mut batch = Batch::new();
        batch.returned_mut().push(spare);
        assert!(batch.is_empty());
        assert_eq!(batch.len(), 0);
        // Their memory is the batch's for as long as it has them.
        assert!(batch.allocated_bytes() >= allocated + size_of::<Batch>());
        batch.clear();
        assert_eq!(batch.returned_mut().len(), 1);
        assert_eq!(batch.returned_mut()[0].allocated_bytes(), allocated);
    }

    /// Detection that copies a key after a few reads, for tests.
    const EAGER: HotConfig = HotConfig {
        sample: 1,
        window: 64,
        promote: 4,
        keep: 1,
        max_keys: 4,
        max_value: 64,
        write_share: 4,
        cooldown: 0,
    };

    const NOW: u64 = 1_700_000_000_000;

    /// `n` dispatchers with eager hot-key detection, one connection queue
    /// each (all connections are number 7).
    fn hot_cluster(n: usize) -> (Vec<Dispatcher<HashMapStore>>, Vec<ReplyQueue>) {
        let dispatchers = (0..n)
            .map(|id| {
                let mut d = Dispatcher::new(id, n, HashMapStore::new());
                d.set_hot_keys(Some(EAGER));
                d.set_now_ms(NOW);
                d
            })
            .collect();
        (dispatchers, (0..n).map(|_| ReplyQueue::new()).collect())
    }

    /// Hands the open batch of `from` for `to` over; results go to the
    /// connection of `to`.
    fn pass(d: &mut [Dispatcher<HashMapStore>], queues: &mut [ReplyQueue], from: usize, to: usize) {
        let mut batch = std::mem::take(d[from].outgoing_mut(to));
        let queue = &mut queues[to];
        d[to].receive(from, &mut batch, |ticket, body| {
            assert_eq!(ticket.conn, 7);
            queue.complete(ticket.slot, body);
        });
    }

    /// Hands batches around until none is left.
    fn settle(d: &mut [Dispatcher<HashMapStore>], queues: &mut [ReplyQueue]) {
        loop {
            let mut moved = false;
            for from in 0..d.len() {
                for to in 0..d.len() {
                    if from != to && !d[from].outgoing_mut(to).is_empty() {
                        pass(d, queues, from, to);
                        moved = true;
                    }
                }
            }
            if !moved {
                return;
            }
        }
    }

    fn run(
        d: &mut [Dispatcher<HashMapStore>],
        queues: &mut [ReplyQueue],
        at: usize,
        argv: &[&[u8]],
    ) {
        dispatch(&mut d[at], &mut queues[at], argv);
    }

    /// Makes `key` of shard `owner` hot by reading it on the owner, and
    /// lets the copies reach every thread.
    fn make_hot(
        d: &mut [Dispatcher<HashMapStore>],
        queues: &mut [ReplyQueue],
        owner: usize,
        key: &[u8],
    ) {
        for _ in 0..EAGER.promote {
            run(d, queues, owner, &[b"GET", key]);
        }
        ready(&mut queues[owner]);
        settle(d, queues);
        assert_eq!(d[owner].hot_stats().keys, 1, "the key was copied");
        for (id, dispatcher) in d.iter().enumerate() {
            if id != owner {
                assert_eq!(dispatcher.hot_stats().copies, 1, "thread {id} has a copy");
            }
        }
    }

    #[test]
    fn a_hot_key_is_read_from_the_copy_without_a_round_trip() {
        let (mut d, mut q) = hot_cluster(2);
        let key = keys_by_shard(2)[1][0].clone();
        let key = key.as_bytes();
        run(&mut d, &mut q, 1, &[b"SET", key, b"v1"]);
        make_hot(&mut d, &mut q, 1, key);
        run(&mut d, &mut q, 0, &[b"GET", key]);
        assert_eq!(d[0].awaiting(), 0);
        assert!(d[0].outgoing_mut(1).is_empty());
        assert_eq!(ready(&mut q[0]), "$2\r\nv1\r\n");
        assert_eq!(d[0].hot_stats().hits, 1);
    }

    #[test]
    fn multi_key_writes_of_a_hot_key_reach_the_copies() {
        let (mut d, mut q) = hot_cluster(3);
        for dispatcher in &mut d {
            dispatcher.set_multi_key(MultiKey::Split);
        }
        let keys = keys_by_shard(3);
        let (hot, hot2) = (keys[2][0].as_bytes(), keys[2][1].as_bytes());
        let other = keys[0][0].as_bytes();
        run(&mut d, &mut q, 2, &[b"SET", hot, b"v1"]);
        make_hot(&mut d, &mut q, 2, hot);

        // MSET over two shards, from a thread that owns neither of them
        // for the hot key: the owner's part waits for the copies.
        run(&mut d, &mut q, 0, &[b"MSET", hot, b"v2", other, b"x"]);
        settle(&mut d, &mut q);
        assert_eq!(ready(&mut q[0]), "+OK\r\n");
        assert_eq!(d[2].hot_stats().writes, 1);
        run(&mut d, &mut q, 1, &[b"GET", hot]);
        assert_eq!(ready(&mut q[1]), "$2\r\nv2\r\n");
        assert_eq!(d[1].hot_stats().hits, 1);

        // MSET of keys of the owner's shard only, from the owner.
        run(&mut d, &mut q, 2, &[b"MSET", hot, b"v3", hot2, b"y"]);
        assert_eq!(ready(&mut q[2]), "", "held for the copies");
        settle(&mut d, &mut q);
        assert_eq!(ready(&mut q[2]), "+OK\r\n");
        run(&mut d, &mut q, 0, &[b"GET", hot]);
        assert_eq!(ready(&mut q[0]), "$2\r\nv3\r\n");
        assert_eq!(d[0].hot_stats().hits, 1);

        // DEL over two shards removes the copies before it is answered.
        run(&mut d, &mut q, 1, &[b"DEL", hot, other]);
        settle(&mut d, &mut q);
        assert_eq!(ready(&mut q[1]), ":2\r\n");
        for id in [0, 1] {
            assert_eq!(d[id].hot_stats().copies, 0, "thread {id}");
        }
        run(&mut d, &mut q, 0, &[b"GET", hot]);
        settle(&mut d, &mut q);
        assert_eq!(ready(&mut q[0]), "$-1\r\n");
    }

    #[test]
    fn multi_key_writes_across_shards_take_the_copies_of_a_hot_key_back() {
        let (mut d, mut q) = hot_cluster(3);
        let keys = keys_by_shard(3);
        let (hot, hot2) = (keys[2][0].as_bytes(), keys[2][1].as_bytes());
        let other = keys[0][0].as_bytes();
        run(&mut d, &mut q, 2, &[b"SET", hot, b"v1"]);
        make_hot(&mut d, &mut q, 2, hot);

        // MSET over two shards, from a thread that owns neither of them
        // for the hot key: the owner's part waits for the copies.
        run(&mut d, &mut q, 0, &[b"MSET", hot, b"v2", other, b"x"]);
        settle(&mut d, &mut q);
        assert_eq!(ready(&mut q[0]), "+OK\r\n");
        // The owner took the copies back before it accepted its part: no
        // thread answers from a copy once the command can be decided.
        for id in [0, 1] {
            assert_eq!(d[id].hot_stats().copies, 0, "thread {id}");
        }
        run(&mut d, &mut q, 1, &[b"GET", hot]);
        settle(&mut d, &mut q);
        assert_eq!(ready(&mut q[1]), "$2\r\nv2\r\n");
        make_hot(&mut d, &mut q, 2, hot);

        // MSET of keys of the owner's shard only, from the owner.
        run(&mut d, &mut q, 2, &[b"MSET", hot, b"v3", hot2, b"y"]);
        assert_eq!(ready(&mut q[2]), "", "held for the copies");
        settle(&mut d, &mut q);
        assert_eq!(ready(&mut q[2]), "+OK\r\n");
        run(&mut d, &mut q, 0, &[b"GET", hot]);
        assert_eq!(ready(&mut q[0]), "$2\r\nv3\r\n");
        assert_eq!(d[0].hot_stats().hits, 1);

        // DEL over two shards removes the copies before it is answered.
        run(&mut d, &mut q, 1, &[b"DEL", hot, other]);
        settle(&mut d, &mut q);
        assert_eq!(ready(&mut q[1]), ":2\r\n");
        for id in [0, 1] {
            assert_eq!(d[id].hot_stats().copies, 0, "thread {id}");
        }
        run(&mut d, &mut q, 0, &[b"GET", hot]);
        settle(&mut d, &mut q);
        assert_eq!(ready(&mut q[0]), "$-1\r\n");
    }

    #[test]
    fn a_hot_key_with_a_hash_tag_is_copied_and_written_through_its_owner() {
        let (mut d, mut q) = hot_cluster(3);
        let tagged = |shard: usize| {
            (0..)
                .map(|i| format!("{{tag{i}}}:key"))
                .find(|key| shard_of(key.as_bytes(), 3) == shard)
                .unwrap()
        };
        let key = tagged(1);
        let key = key.as_bytes();
        // Another key with the same tag belongs to the same shard.
        let mut sibling = key.to_vec();
        sibling.extend_from_slice(b"2");
        assert_eq!(shard_of(&sibling, 3), 1, "one tag, one shard");
        run(&mut d, &mut q, 0, &[b"SET", key, b"v1"]);
        settle(&mut d, &mut q);
        assert_eq!(ready(&mut q[0]), "+OK\r\n");
        make_hot(&mut d, &mut q, 1, key);

        run(&mut d, &mut q, 2, &[b"SET", key, b"v2"]);
        settle(&mut d, &mut q);
        assert_eq!(ready(&mut q[2]), "+OK\r\n");
        run(&mut d, &mut q, 0, &[b"GET", key]);
        assert_eq!(ready(&mut q[0]), "$2\r\nv2\r\n");
        assert_eq!(d[0].hot_stats().hits, 1);

        // MSETNX on the tag's shard writes nothing here (the key exists),
        // but is answered only after the copies were refreshed.
        run(&mut d, &mut q, 0, &[b"MSETNX", key, b"v3", &sibling, b"z"]);
        settle(&mut d, &mut q);
        assert_eq!(ready(&mut q[0]), ":0\r\n");
        assert_eq!(d[1].hot_stats().writes, 2);
        run(&mut d, &mut q, 2, &[b"GET", key]);
        assert_eq!(ready(&mut q[2]), "$2\r\nv2\r\n");
    }

    #[test]
    fn a_pipelined_read_after_a_write_on_the_same_thread_sees_the_write() {
        let (mut d, mut q) = hot_cluster(2);
        let key = keys_by_shard(2)[1][0].clone();
        let key = key.as_bytes();
        run(&mut d, &mut q, 1, &[b"SET", key, b"v1"]);
        make_hot(&mut d, &mut q, 1, key);

        run(&mut d, &mut q, 0, &[b"SET", key, b"v2"]);
        // The copy still holds v1, but a write is in flight from here.
        run(&mut d, &mut q, 0, &[b"GET", key]);
        assert_eq!(d[0].hot_stats().hits, 0);
        pass(&mut d, &mut q, 0, 1);
        // The owner holds the reply to the write until the copy has it.
        assert_eq!(d[1].outgoing_mut(0).replies.len(), 1, "only the GET");
        pass(&mut d, &mut q, 1, 0);
        assert_eq!(ready(&mut q[0]), "", "the SET is not acknowledged yet");
        settle(&mut d, &mut q);
        assert_eq!(ready(&mut q[0]), "+OK\r\n$2\r\nv2\r\n");
        // Now the copy holds v2 and is used again.
        run(&mut d, &mut q, 0, &[b"GET", key]);
        assert_eq!(ready(&mut q[0]), "$2\r\nv2\r\n");
        assert_eq!(d[0].hot_stats().hits, 1);
        assert_eq!(d[1].hot_stats().writes, 1);
    }

    #[test]
    fn a_write_is_acknowledged_only_once_every_copy_has_it() {
        let (mut d, mut q) = hot_cluster(3);
        let key = keys_by_shard(3)[2][0].clone();
        let key = key.as_bytes();
        run(&mut d, &mut q, 2, &[b"SET", key, b"old"]);
        make_hot(&mut d, &mut q, 2, key);

        // A write from a connection of the owner.
        run(&mut d, &mut q, 2, &[b"SET", key, b"new"]);
        run(&mut d, &mut q, 2, &[b"GET", key]);
        assert_eq!(ready(&mut q[2]), "");
        pass(&mut d, &mut q, 2, 0);
        pass(&mut d, &mut q, 0, 2);
        // Thread 0 has the new value; thread 1 has not seen the write yet,
        // so it is not acknowledged.
        assert_eq!(ready(&mut q[2]), "");
        run(&mut d, &mut q, 0, &[b"GET", key]);
        assert_eq!(ready(&mut q[0]), "$3\r\nnew\r\n");
        run(&mut d, &mut q, 1, &[b"GET", key]);
        assert_eq!(
            ready(&mut q[1]),
            "$3\r\nold\r\n",
            "the write is in progress"
        );
        pass(&mut d, &mut q, 2, 1);
        pass(&mut d, &mut q, 1, 2);
        assert_eq!(ready(&mut q[2]), "+OK\r\n$3\r\nnew\r\n");
        // Acknowledged: every thread reads the new value.
        for at in 0..2 {
            run(&mut d, &mut q, at, &[b"GET", key]);
            assert_eq!(ready(&mut q[at]), "$3\r\nnew\r\n", "thread {at}");
        }
        assert_eq!(d[0].hot_stats().hits + d[1].hot_stats().hits, 4);
    }

    /// A transaction on one shard is one more write of its keys: whoever has
    /// its reply finds what it wrote in every copy.
    #[test]
    fn a_transaction_is_answered_once_every_copy_has_what_it_wrote() {
        let (mut d, mut q) = hot_cluster(3);
        let keys = keys_by_shard(3);
        let (hot, other) = (keys[2][0].as_bytes(), keys[2][1].as_bytes());
        run(&mut d, &mut q, 2, &[b"SET", hot, b"v0"]);
        make_hot(&mut d, &mut q, 2, hot);
        // From a connection of the owner, and from one of another thread.
        for (at, value) in [(2, "v1"), (0, "v2")] {
            run(&mut d, &mut q, at, &[b"MULTI"]);
            run(&mut d, &mut q, at, &[b"SET", other, b"x"]);
            run(&mut d, &mut q, at, &[b"SET", hot, value.as_bytes()]);
            run(&mut d, &mut q, at, &[b"GET", hot]);
            ready(&mut q[at]);
            run(&mut d, &mut q, at, &[b"EXEC"]);
            if at != 2 {
                pass(&mut d, &mut q, at, 2);
                pass(&mut d, &mut q, 2, at);
            }
            assert_eq!(ready(&mut q[at]), "", "held for the copies");
            settle(&mut d, &mut q);
            assert_eq!(
                ready(&mut q[at]),
                format!("*3\r\n+OK\r\n+OK\r\n$2\r\n{value}\r\n")
            );
            for reader in [0, 1] {
                let hits = d[reader].hot_stats().hits;
                run(&mut d, &mut q, reader, &[b"GET", hot]);
                assert_eq!(ready(&mut q[reader]), format!("$2\r\n{value}\r\n"));
                assert_eq!(d[reader].hot_stats().hits, hits + 1);
            }
        }
    }

    #[test]
    fn del_and_expiry_of_a_hot_key_reach_the_copies() {
        let (mut d, mut q) = hot_cluster(3);
        let keys = keys_by_shard(3);
        let (key, other) = (keys[1][0].as_bytes(), keys[0][0].as_bytes());
        run(&mut d, &mut q, 1, &[b"SET", key, b"v", b"EX", b"100"]);
        make_hot(&mut d, &mut q, 1, key);
        run(&mut d, &mut q, 0, &[b"GET", key]);
        assert_eq!(ready(&mut q[0]), "$1\r\nv\r\n");
        assert_eq!(d[0].hot_stats().hits, 1);

        // A deadline closer than the margin: the copy is no longer used.
        run(&mut d, &mut q, 2, &[b"PEXPIRE", key, b"500"]);
        settle(&mut d, &mut q);
        assert_eq!(ready(&mut q[2]), ":1\r\n");
        run(&mut d, &mut q, 0, &[b"GET", key]);
        settle(&mut d, &mut q);
        assert_eq!(ready(&mut q[0]), "$1\r\nv\r\n");
        assert_eq!(d[0].hot_stats().hits, 1, "read on the owner");
        // Past the deadline the owner answers that the key is gone.
        for dispatcher in &mut d {
            dispatcher.set_now_ms(NOW + 600);
        }
        run(&mut d, &mut q, 0, &[b"GET", key]);
        settle(&mut d, &mut q);
        assert_eq!(ready(&mut q[0]), "$-1\r\n");

        // DEL, split over shards, removes the copies before it is answered.
        run(&mut d, &mut q, 1, &[b"SET", key, b"w"]);
        make_hot_again(&mut d, &mut q, key);
        run(&mut d, &mut q, 0, &[b"SET", other, b"x"]);
        run(&mut d, &mut q, 0, &[b"DEL", key, other]);
        run(&mut d, &mut q, 0, &[b"GET", key]);
        settle(&mut d, &mut q);
        assert_eq!(ready(&mut q[0]), "+OK\r\n:2\r\n$-1\r\n");
        run(&mut d, &mut q, 2, &[b"GET", key]);
        settle(&mut d, &mut q);
        assert_eq!(ready(&mut q[2]), "$-1\r\n");
        assert_eq!(d[0].hot_stats().copies + d[2].hot_stats().copies, 0);
        // Once the drop is acknowledged, the owner forgets the key.
        assert_eq!(d[1].hot_stats().keys, 0);
    }

    /// [`make_hot`] for a key whose copies may already exist.
    fn make_hot_again(d: &mut [Dispatcher<HashMapStore>], q: &mut [ReplyQueue], key: &[u8]) {
        for _ in 0..EAGER.promote * 2 {
            run(d, q, 1, &[b"GET", key]);
        }
        ready(&mut q[1]);
        settle(d, q);
        assert_eq!(d[0].hot_stats().copies, 1);
    }

    #[test]
    fn a_key_read_no_more_loses_its_copies() {
        let (mut d, mut q) = hot_cluster(2);
        let key = keys_by_shard(2)[1][0].clone();
        let key = key.as_bytes();
        run(&mut d, &mut q, 1, &[b"SET", key, b"v"]);
        make_hot(&mut d, &mut q, 1, key);
        // A window of reads of other keys of the shard, each read once.
        let others = (0..)
            .map(|i| format!("other:{i}"))
            .filter(|other| shard_of(other.as_bytes(), 2) == 1)
            .take(EAGER.window as usize);
        for other in others {
            run(&mut d, &mut q, 0, &[b"GET", other.as_bytes()]);
            settle(&mut d, &mut q);
        }
        ready(&mut q[0]);
        assert_eq!(d[0].hot_stats().copies, 0);
        assert_eq!(d[1].hot_stats().keys, 0);
    }

    #[test]
    fn copies_are_not_keys_of_the_server() {
        let (mut d, mut q) = hot_cluster(2);
        let key = keys_by_shard(2)[1][0].clone();
        let key = key.as_bytes();
        run(&mut d, &mut q, 1, &[b"SET", key, b"v"]);
        make_hot(&mut d, &mut q, 1, key);
        run(&mut d, &mut q, 0, &[b"DBSIZE"]);
        settle(&mut d, &mut q);
        assert_eq!(ready(&mut q[0]), ":1\r\n");
        assert_eq!(d[0].store().len(), 0);
    }

    #[test]
    fn without_hot_keys_reads_always_go_to_the_owner() {
        let (mut d, mut q) = hot_cluster(2);
        for dispatcher in &mut d {
            dispatcher.set_hot_keys(None);
        }
        let key = keys_by_shard(2)[1][0].clone();
        let key = key.as_bytes();
        run(&mut d, &mut q, 1, &[b"SET", key, b"v"]);
        for _ in 0..100 {
            run(&mut d, &mut q, 1, &[b"GET", key]);
        }
        settle(&mut d, &mut q);
        assert_eq!(d[1].hot_stats(), hot::HotStats::default());
        run(&mut d, &mut q, 0, &[b"GET", key]);
        assert_eq!(d[0].awaiting(), 1);
    }

    /// Random interleavings of one writer and many readers of one hot key:
    /// a read dispatched after a write was acknowledged never returns an
    /// older value, and each reader sees values in order.
    #[test]
    fn no_read_after_an_acknowledged_write_returns_an_older_value() {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut below = |n: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % n as u64) as usize
        };
        let mut hits = 0;
        for seed in 0..200 {
            let threads = 2 + seed % 4;
            let (mut d, _) = hot_cluster(threads);
            let owner = seed % threads;
            let key = keys_by_shard(threads)[owner][0].clone();
            let key = key.as_bytes();
            // Connection 0 of each thread writes, connection 1 reads.
            let mut queues: Vec<[ReplyQueue; 2]> = (0..threads)
                .map(|_| [ReplyQueue::new(), ReplyQueue::new()])
                .collect();
            let send =
                |d: &mut Dispatcher<HashMapStore>, queue: &mut ReplyQueue, conn, argv: &[&[u8]]| {
                    let mut raw = Vec::new();
                    encode::command(&mut raw, argv);
                    let mut parser = Parser::new();
                    let Parsed::Request(request) = parser.parse(&raw).unwrap() else {
                        panic!("incomplete request");
                    };
                    d.dispatch(conn, queue, request, &raw);
                };
            send(
                &mut d[owner],
                &mut queues[owner][0],
                0,
                &[b"SET", key, b"0"],
            );
            // The value written last, whether a write is in flight and on
            // which thread, and the value acknowledged last.
            let (mut written, mut writing, mut acknowledged) = (0u64, None, 0u64);
            // Per thread: the lowest value each outstanding read may return,
            // in order, and the last value that thread's reader saw.
            let mut floors: Vec<VecDeque<u64>> = vec![VecDeque::new(); threads];
            let mut seen = vec![0u64; threads];
            for _ in 0..400 {
                match below(10) {
                    0 if writing.is_none() => {
                        let at = below(threads);
                        written += 1;
                        let value = written.to_string();
                        send(
                            &mut d[at],
                            &mut queues[at][0],
                            0,
                            &[b"SET", key, value.as_bytes()],
                        );
                        writing = Some(at);
                    }
                    0..=4 => {
                        let at = below(threads);
                        send(&mut d[at], &mut queues[at][1], 1, &[b"GET", key]);
                        floors[at].push_back(acknowledged);
                    }
                    _ => {
                        let (from, to) = (below(threads), below(threads));
                        if from != to {
                            let mut batch = std::mem::take(d[from].outgoing_mut(to));
                            let queues = &mut queues[to];
                            d[to].receive(from, &mut batch, |ticket, body| {
                                queues[ticket.conn as usize].complete(ticket.slot, body);
                            });
                        }
                    }
                }
                for at in 0..threads {
                    let writes = ready(&mut queues[at][0]);
                    if !writes.is_empty() {
                        assert!(writes.ends_with("+OK\r\n"), "{writes}");
                        if writing == Some(at) {
                            writing = None;
                            acknowledged = written;
                        }
                    }
                    let reads = ready(&mut queues[at][1]);
                    for value in reads
                        .split("\r\n")
                        .filter(|line| !line.starts_with('$') && !line.is_empty())
                    {
                        let value: u64 = value.parse().unwrap();
                        let floor = floors[at].pop_front().unwrap();
                        assert!(
                            value >= floor,
                            "seed {seed}: read {value} after {floor} was acknowledged"
                        );
                        assert!(
                            value >= seen[at],
                            "seed {seed}: thread {at} of {threads}, owner {owner}: read {value} after {}",
                            seen[at]
                        );
                        seen[at] = value;
                    }
                }
                // Keep the key hot: reads on its owner.
                if below(3) == 0 {
                    send(&mut d[owner], &mut queues[owner][1], 1, &[b"GET", key]);
                    floors[owner].push_back(acknowledged);
                }
            }
            hits += d.iter().map(|d| d.hot_stats().hits).sum::<u64>();
        }
        assert!(hits > 1000, "copies were used {hits} times");
    }

    /// A store that records the prefetch hints it is given.
    #[derive(Default)]
    pub(super) struct Recording {
        store: HashMapStore,
        hints: std::cell::RefCell<Vec<String>>,
        /// The store has had no memory for a value it had to store.
        pub(super) exhausted: bool,
    }

    impl Recording {
        pub(super) fn take_hints(&self) -> Vec<String> {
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

    impl CollectionStore for Recording {
        fn key_type(&mut self, key: &[u8], now_ms: u64) -> Option<KeyType> {
            self.store.key_type(key, now_ms)
        }
        fn get_string(&mut self, key: &[u8], now_ms: u64) -> Result<Option<&[u8]>, WrongType> {
            self.store.get_string(key, now_ms)
        }
        fn hash_set(
            &mut self,
            key: &[u8],
            pairs: &[(&[u8], &[u8])],
            only_new: bool,
            now_ms: u64,
        ) -> Result<usize, CollectionError> {
            self.store.hash_set(key, pairs, only_new, now_ms)
        }
        fn hash_del(
            &mut self,
            key: &[u8],
            fields: &[&[u8]],
            now_ms: u64,
        ) -> Result<usize, WrongType> {
            self.store.hash_del(key, fields, now_ms)
        }
        fn hash_get(
            &mut self,
            key: &[u8],
            fields: &[&[u8]],
            now_ms: u64,
            visit: &mut dyn FnMut(Option<Element<'_>>) -> ControlFlow<()>,
        ) -> Result<(), WrongType> {
            self.store.hash_get(key, fields, now_ms, visit)
        }
        fn hash_size(&mut self, key: &[u8], now_ms: u64) -> Result<HashSize, WrongType> {
            self.store.hash_size(key, now_ms)
        }
        fn hash_each(
            &mut self,
            key: &[u8],
            now_ms: u64,
            visit: &mut dyn FnMut(Element<'_>, Element<'_>) -> ControlFlow<()>,
        ) -> Result<(), WrongType> {
            self.store.hash_each(key, now_ms, visit)
        }
    }

    impl ListStore for Recording {
        fn list_push(
            &mut self,
            key: &[u8],
            end: End,
            elements: &[&[u8]],
            now_ms: u64,
        ) -> Result<usize, CollectionError> {
            self.store.list_push(key, end, elements, now_ms)
        }
        fn list_pop(
            &mut self,
            key: &[u8],
            end: End,
            count: usize,
            now_ms: u64,
            visit: &mut dyn FnMut(Element<'_>),
        ) -> Result<usize, WrongType> {
            self.store.list_pop(key, end, count, now_ms, visit)
        }
        fn list_size(&mut self, key: &[u8], now_ms: u64) -> Result<ListSize, WrongType> {
            self.store.list_size(key, now_ms)
        }
        fn list_range(
            &mut self,
            key: &[u8],
            from: usize,
            count: usize,
            now_ms: u64,
            visit: &mut dyn FnMut(Element<'_>) -> ControlFlow<()>,
        ) -> Result<(), WrongType> {
            self.store.list_range(key, from, count, now_ms, visit)
        }
    }

    impl SortedSetStore for Recording {
        fn sorted_add(
            &mut self,
            key: &[u8],
            members: &[(&[u8], f64)],
            rule: SortedAddRule,
            now_ms: u64,
        ) -> Result<SortedAdded, CollectionError> {
            self.store.sorted_add(key, members, rule, now_ms)
        }

        fn sorted_remove(
            &mut self,
            key: &[u8],
            members: &[&[u8]],
            now_ms: u64,
        ) -> Result<usize, WrongType> {
            self.store.sorted_remove(key, members, now_ms)
        }

        fn sorted_score(
            &mut self,
            key: &[u8],
            member: &[u8],
            now_ms: u64,
        ) -> Result<Option<f64>, WrongType> {
            self.store.sorted_score(key, member, now_ms)
        }

        fn sorted_rank(
            &mut self,
            key: &[u8],
            member: &[u8],
            now_ms: u64,
        ) -> Result<Option<(usize, f64)>, WrongType> {
            self.store.sorted_rank(key, member, now_ms)
        }

        fn sorted_before(
            &mut self,
            key: &[u8],
            bound: ScoreBound,
            now_ms: u64,
        ) -> Result<usize, WrongType> {
            self.store.sorted_before(key, bound, now_ms)
        }

        fn sorted_size(&mut self, key: &[u8], now_ms: u64) -> Result<SortedSetSize, WrongType> {
            self.store.sorted_size(key, now_ms)
        }

        fn sorted_range(
            &mut self,
            key: &[u8],
            from_and_count: (usize, usize),
            reversed: bool,
            now_ms: u64,
            visit: &mut dyn FnMut(Element<'_>, f64) -> ControlFlow<()>,
        ) -> Result<(), WrongType> {
            self.store
                .sorted_range(key, from_and_count, reversed, now_ms, visit)
        }
    }

    impl SetStore for Recording {
        fn set_add(
            &mut self,
            key: &[u8],
            members: &[&[u8]],
            now_ms: u64,
        ) -> Result<usize, CollectionError> {
            self.store.set_add(key, members, now_ms)
        }
        fn set_remove(
            &mut self,
            key: &[u8],
            members: &[&[u8]],
            now_ms: u64,
        ) -> Result<usize, WrongType> {
            self.store.set_remove(key, members, now_ms)
        }
        fn set_has(&mut self, key: &[u8], member: &[u8], now_ms: u64) -> Result<bool, WrongType> {
            self.store.set_has(key, member, now_ms)
        }
        fn set_size(&mut self, key: &[u8], now_ms: u64) -> Result<SetSize, WrongType> {
            self.store.set_size(key, now_ms)
        }
        fn set_each(
            &mut self,
            key: &[u8],
            now_ms: u64,
            visit: &mut dyn FnMut(Element<'_>) -> ControlFlow<()>,
        ) -> Result<(), WrongType> {
            self.store.set_each(key, now_ms, visit)
        }
    }

    impl ServerStore for Recording {
        fn peek(&self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
            self.store.peek(key, now_ms)
        }
        fn peek_expiry(&self, key: &[u8], now_ms: u64) -> shardcoredb_storage::KeyExpiry {
            self.store.peek_expiry(key, now_ms)
        }
        fn exhausted(&self) -> bool {
            self.exhausted
        }
    }

    /// The first `n` keys `key:<i>` of shard `shard` out of `shards`.
    pub(super) fn keys_of_shard(shard: usize, shards: usize, n: usize) -> Vec<String> {
        (0..)
            .map(|i| format!("key:{i}"))
            .filter(|key| shard_of(key.as_bytes(), shards) == shard)
            .take(n)
            .collect()
    }

    /// The hints `prefetch` gives for `keys`: all index hints, then all
    /// item hints.
    pub(super) fn hints(keys: &[String]) -> Vec<String> {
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
        // The `MGET` lets go of its key on the other shard.
        hand_over(&mut d0, &mut d1, &mut queue);
        assert!(d1.store().take_hints().is_empty());

        dispatch(&mut d0, &mut queue, &[b"GET", remote[0].as_bytes()]);
        hand_over(&mut d0, &mut d1, &mut queue);
        assert!(d1.store().take_hints().is_empty());
    }
}
