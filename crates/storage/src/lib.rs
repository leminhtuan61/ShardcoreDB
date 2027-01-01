//! Per-shard storage for ShardcoreDB.
//!
//! ShardcoreDB is shared-nothing: every key belongs to exactly one shard and a
//! shard is only ever touched by the thread that owns it. This crate is the
//! storage of **one** shard. It is a pure library: no I/O, no threads, no
//! locks and no clock.
//!
//! # The API
//!
//! [`ShardStore`] is the interface the server codes against:
//!
//! | Method | Redis commands it serves |
//! |---|---|
//! | [`ShardStore::get`] | `GET`, `MGET`, the read half of `INCR` and friends |
//! | [`ShardStore::set`] | `SET` with `NX` / `XX`, `EX` / `PX` / `EXAT` / `PXAT` and `KEEPTTL`; `SETEX`, `PSETEX`; the write half of `INCR` and friends |
//! | [`ShardStore::del`] | `DEL` (one key) |
//! | [`ShardStore::expiry`] | `TTL`, `PTTL`, `EXISTS` |
//! | [`ShardStore::set_expiry`] | `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `PERSIST` |
//! | [`ShardStore::sweep`] | none: called by the event loop to collect expired keys |
//!
//! [`CollectionStore`] adds what `TYPE` and the commands on hashes need,
//! [`SetStore`] what those on sets need, [`ListStore`] what those on lists need,
//! and [`SortedSetStore`] what those on sorted sets need. A key holds a string or
//! one collection; the methods above work on any of them, except that
//! [`ShardStore::get`] finds only strings ([`CollectionStore::get_string`]
//! tells them from the others).
//!
//! ```
//! use shardcoredb_storage::{Engine, KeyExpiry, SetOptions, SetOutcome, ShardStore};
//!
//! let mut shard = Engine::new();
//! let now = 1_000; // milliseconds, read once per event-loop tick by the caller
//!
//! // SET lock:42 owner-a NX PX 250
//! let opts = SetOptions::if_absent().expire_at(now + 250);
//! assert_eq!(shard.set(b"lock:42", b"owner-a", opts, now), Ok(SetOutcome::Stored));
//! assert_eq!(shard.set(b"lock:42", b"owner-b", opts, now), Ok(SetOutcome::ConditionNotMet));
//! assert_eq!(shard.get(b"lock:42", now), Some(&b"owner-a"[..]));
//! assert_eq!(shard.expiry(b"lock:42", now), KeyExpiry::At(1_250));
//!
//! // 251 ms later the key is gone and NX succeeds again.
//! assert_eq!(shard.get(b"lock:42", now + 251), None);
//! assert_eq!(shard.set(b"lock:42", b"owner-b", opts, now + 251), Ok(SetOutcome::Stored));
//! ```
//!
//! # Time
//!
//! The store never reads a clock. Every operation takes `now_ms`, the caller's
//! current time in milliseconds, and expiry deadlines are absolute timestamps
//! on that same timeline. The caller is expected to pass a coarse clock that it
//! refreshes once per event-loop iteration.
//!
//! * The unit is milliseconds and the type is `u64`, so there is no practical
//!   limit on how far away a deadline can be.
//! * A relative TTL (`EX` / `PX`) is turned into a deadline by the caller:
//!   `now_ms + ttl_ms`.
//! * Any epoch works as long as it is used consistently, but absolute deadlines
//!   sent by clients (`EXAT` / `PXAT`) are Unix timestamps, so a server that
//!   supports them should pass Unix time.
//! * `now_ms` should not go backwards. If it does, nothing breaks, but a key
//!   that an earlier call already treated as expired stays gone.
//!
//! # Expiry
//!
//! A key with deadline `d` is live while `now_ms <= d` and expired once
//! `now_ms > d` (the same rule Redis uses). An expired key behaves exactly like
//! a key that was never set: `get` misses, `del` reports nothing deleted,
//! `expiry` reports [`KeyExpiry::Missing`], `NX` succeeds and `XX` fails.
//!
//! Expired keys are removed in two ways, and nothing is stored for either
//! beyond the deadline in the item itself (there is no second table of keys
//! with deadlines and no timer structure):
//!
//! * **Lazily.** Every operation that finds an expired key removes it on the
//!   spot and carries on as if it had not been there. That is why the read
//!   operations take `&mut self`. ([`Engine::peek`] and
//!   [`Engine::peek_expiry`] are reads that do not; see
//!   [*Replicated apply*](#replicated-apply).)
//! * **By sweeping.** [`ShardStore::sweep`] looks at a bounded number of slots
//!   per call, continuing where the previous call stopped, and removes the
//!   expired keys among them. Called regularly, it reclaims the keys that
//!   expire and are never asked for again.
//!
//! # Implementations
//!
//! * [`Engine`]: the real storage engine, described below.
//! * [`HashMapStore`]: a small `HashMap`-backed implementation. It is the
//!   reference model that [`Engine`] is property-tested against.
//!
//! # The engine
//!
//! [`Engine`] is two structures, both owned by one shard and free of locks:
//!
//! ```text
//!   hash index                               log
//!   directory ─► segments (Swiss tables)     1 MiB segments, filled front to back
//!                 slot = 1 B tag             ┌──────┬──────┬──────┬─────────
//!                      + 8 B (window, ref) ─►│ item │ item │ dead │ …
//!                                            └──────┴──────┴──────┴─────────
//! ```
//!
//! **Log.** Items are stored one after the other in segments of 1 MiB. A
//! new item is appended at the head of the log with a bump pointer; there
//! are no size classes and no alignment padding, so an item takes exactly
//! its own size (items are only ever read as byte slices, and the crate
//! contains no `unsafe` code that could care about alignment). Items above
//! 4096 bytes are allocated individually.
//!
//! The index is the source of truth: a log entry is live if and only if the
//! index points at it. Deleting a key, replacing its value with one of
//! another size, and expiry leave the old entry behind as dead bytes; each
//! segment counts its live bytes, and a segment that reaches zero goes back
//! to the allocator at once (one is kept as a spare).
//!
//! **In-place updates.** A write whose encoded item has exactly the size of
//! the one it replaces is written over it: a counter that keeps its number
//! of digits, a `SET` of a value of the same length, a new deadline for a
//! key that already has one. Such writes leave no garbage and do not touch
//! the index. Everything else is appended at the head.
//!
//! **Cleaner.** [`Engine::clean`] reclaims dead bytes a bounded step at a
//! time. It starts when the dead bytes in closed segments exceed a fifth of
//! what the log holds (and one segment's worth), picks the segment with the
//! best ratio of benefit to cost, copies its live items to a survivor
//! segment, points the index at the copies and releases the segment. A
//! segment in which every item has expired is dropped first, without
//! copying. See [`Engine::clean`] for the policy and its bounds.
//!
//! **Eviction.** With a policy ([`Engine::set_eviction`]) a full engine
//! makes room by removing keys that are used little: the cleaner then walks
//! the log like the hand of a clock and copies only the items that have been
//! used since it last came by. See [`Engine::evict_step`] for what a write
//! that finds no room does.
//!
//! **Index.** A directory, indexed by the top bits of the key's hash, points
//! to segments; each segment is a small Swiss table of at most 4096 slots.
//! A slot is one control byte (7-bit hash tag) plus one 8-byte word holding a
//! 40-bit item reference and 24 more hash bits. A full segment first grows in
//! place in steps of 1/8, then splits in two; neither touches any other
//! segment, and both work from the hash bits stored in the slots without
//! reading the keys.
//!
//! **Item layout.**
//!
//! ```text
//! flags u8 | klen u8 | vlen u16 | version u32 | [deadline u64] | key | value
//! ```
//!
//! The header is 8 bytes, plus 8 for the deadline when the key has one. Keys
//! over 255 bytes or values over 65 535 bytes use a variant with 32-bit
//! lengths (8 more bytes). The header gives the size of the item, which is
//! what lets the cleaner walk a segment entry by entry; a log entry has no
//! header of its own on top of it.
//!
//! ## Prior art
//!
//! The design follows three papers, each for a different part:
//!
//! * Rumble, Kejriwal and Ousterhout, *Log-structured Memory for DRAM-based
//!   Storage* (FAST '14), on RAMCloud: memory as a log of fixed-size
//!   segments; a cleaner that decides liveness by asking the hash table
//!   whether it points at the entry, copies live entries to survivor
//!   segments apart from the head, and works a few segments at a time; the
//!   cost-benefit formula `(1 - u) * age / u` with the age of the segment;
//!   memory kept back so that the cleaner can always proceed; and the
//!   observation that cleaning gets expensive as the share of live data
//!   approaches 100%, which is why the cleaner here tolerates a fifth of
//!   dead bytes. Not taken: tombstones and the two-level cleaning with
//!   seglets, which exist there for the copy of the log on disk, and
//!   cleaner threads.
//! * Lim, Han, Andersen and Kaminsky, *MICA: A Holistic Approach to Fast
//!   In-Memory Key-Value Storage* (NSDI '14): one log per partition owned
//!   by one core, and updating an item in place when the new one fits. Its
//!   circular log needs no cleaner because, in cache mode, it evicts the
//!   oldest items to make room, live or not; a store may not lose keys, so
//!   that is not taken. For its store mode MICA does not use a log at all
//!   but an allocator with segregated free lists.
//! * Chandramouli, Prasaad, Kossmann, Levandoski, Hunter and Barnett,
//!   *FASTER: A Concurrent Key-Value Store with In-Place Updates*
//!   (SIGMOD '18): its hybrid log updates records in place in the mutable
//!   region at the tail and appends a copy only for records in the
//!   read-only region, because an append-only log "grows fast" under
//!   update-intensive workloads. Here nothing is written to disk from the
//!   log, so there is no read-only region: every entry is mutable wherever
//!   it is, on the condition that its size stays the same.
//!
//! ## Expiry deadlines
//!
//! The deadline is stored as an absolute `u64` in milliseconds, and only for
//! keys that have one.
//!
//! * Resolution is one millisecond, as `SET … PX` needs.
//! * The range is the whole `u64`: no maximum TTL, no per-shard epoch, no
//!   rebasing of stored deadlines as time passes, and Unix timestamps from
//!   `PXAT` are stored as they are.
//! * The cost is 8 bytes for a key with a deadline and nothing for a key
//!   without one. A 32-bit field would save 4 bytes but covers only 49.7 days
//!   in milliseconds, which is too short for a store that accepts arbitrary
//!   Redis TTLs, and a field of seconds cannot express `PX` at all.
//!
//! ## Memory per key
//!
//! For a 16-byte key and a 32-byte value with a deadline, the item is
//! `8 + 8 + 16 + 32 = 64` bytes, and that is what it takes in the log. The
//! index adds 9 bytes per slot at a load factor between 0.75 and 0.875,
//! about 11 bytes per key. Computed from the engine's own structures
//! ([`Engine::memory_usage`]), not from process memory:
//!
//! | Keys | Bytes per key | of which log | of which index |
//! |---:|---:|---:|---:|
//! | 1M | 76.14 | 65.02 | 11.12 |
//! | 4M | 75.34 | 64.23 | 11.11 |
//! | 10M | 75.01 | 64.07 | 10.94 |
//! | 16M | 75.14 | 64.03 | 11.11 |
//!
//! Sampled every 250K keys from 1M to 16M, the cost stays between 74.56 and
//! 76.14 bytes per key; a test asserts that it stays under 78. It does not
//! swing with the key count the way a table that doubles does, because
//! index segments grow in small steps and independently of each other. The
//! log column includes the one partly used segment at the head, which is
//! why it approaches 64 as the key count grows. The same key without a
//! deadline costs 8 bytes less.
//!
//! Items of other sizes cost their own size plus the same index, with
//! nothing lost to rounding (500K keys, 16-byte key):
//!
//! | Value | Deadline | Item bytes | Bytes per key | of which log |
//! |---:|---|---:|---:|---:|
//! | 40 | yes | 72 | 84.50 | 73.41 |
//! | 100 | yes | 132 | 143.22 | 132.13 |
//! | 100 | no | 124 | 136.93 | 125.84 |
//! | 180 | yes | 212 | 225.02 | 213.93 |
//!
//! These figures are for a log without dead bytes. Under a workload that
//! deletes or replaces items with ones of other sizes, the log holds up to
//! a quarter more than the live items (dead bytes up to a fifth of the
//! log) before the cleaner steps in; [`Engine::log_stats`] reports how much
//! is live and how much is dead.
//!
//! ## Snapshots
//!
//! [`Engine::snapshot_begin`] starts a point-in-time image of the shard that
//! is produced a few segments at a time, on the thread that owns the shard,
//! while reads and writes go on. It is copy-on-write at the granularity of
//! a key: a key is serialized just before the first change made to it after
//! the snapshot began, and otherwise when the walk gets to its index
//! segment. The result is exactly the keys that were live when the snapshot
//! began. The cost is one 16-bit number per index segment, kept in padding,
//! the reserved `version` field of each item, and a buffer whose size the
//! caller controls; nothing is added per key. The stream of records it
//! produces is described in [`snapshot`].
//!
//! ## Replicated apply
//!
//! Several copies of a shard that are given the same writes, each with the
//! same time, hold the same keys with the same values and deadlines, as
//! seen at any time from the last write's on, and every write returns the
//! same on each of them, on three conditions. What the copies do between
//! the writes (sweeps, cleaner steps, snapshots, reads) may differ from
//! copy to copy, and so may their memory limits.
//!
//! 1. **The times of the writes never decrease, and nothing but a write
//!    is given a time later than the last write's, except a read that
//!    removes nothing.** [`ShardStore::sweep`] and [`Engine::clean`]
//!    remove the keys that have expired at the time they are given, and
//!    nothing else; given the time of the last write, or an earlier one,
//!    they remove only keys that every later write finds expired anyway.
//!    [`Engine::snapshot_begin`], given the time of the last write, leaves
//!    out the keys that have expired by then. A read at a later time
//!    is [`Engine::peek`] or [`Engine::peek_expiry`]: an expired key reads
//!    as missing and stays. [`ShardStore::get`] and [`ShardStore::expiry`]
//!    would remove it, and a later write with an earlier time (the time
//!    of a read is not the time of a write) would find it gone on this
//!    copy and live on the others.
//! 2. **No write is refused for want of memory.** Whether an item fits
//!    depends on how much garbage the log holds and how far the cleaner
//!    has got, which differs between copies. [`Engine::apply_set`] and
//!    [`Engine::apply_set_expiry`] make room if they can and go beyond
//!    the limit if they cannot. What they can still fail with is
//!    [`ApplyError`]: the two errors that depend on the arguments alone,
//!    and [`ApplyError::Exhausted`], after which the copy cannot go on.
//!    ([`ShardStore::del`] never fails.)
//! 3. **Whether to make a write at all is decided before, once.**
//!    [`Engine::free_bytes`], [`Engine::set_need`] and
//!    [`Engine::set_expiry_need`] are a cheap lower bound for that
//!    decision: a write that is accepted by them is not one that takes
//!    the copy that accepted it beyond its limit.
//!
//! What stays different between copies: which expired keys are still
//! held (so [`ShardStore::len`] and [`ShardStore::expiring`], which count
//! them, can differ), where items are in the log, and how much memory is
//! in use.
//!
//! ## Not implemented yet
//!
//! * The cleaner's step is fixed by its caller; nothing slows writers down
//!   when they produce garbage faster than the steps collect it.
//! * An item that shrinks or grows is appended, even by a single byte.
//! * Emptied index segments shrink in place but are not merged, and the
//!   directory does not shrink.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod collection;
mod engine;
mod index;
mod item;
mod log;
mod model;
pub mod snapshot;

#[cfg(test)]
mod apply_tests;
#[cfg(test)]
mod cleaner_tests;
#[cfg(test)]
pub(crate) mod conformance;
#[cfg(test)]
mod evict_tests;
#[cfg(test)]
mod full_tests;
#[cfg(test)]
mod memory_tests;
#[cfg(test)]
mod proptests;
#[cfg(test)]
mod snapshot_tests;

pub use collection::{
    CollectionError, CollectionStore, Element, ElementBuffer, End, HashSize, KeyType, Kind,
    ListSize, ListStore, LoadError, ScoreBound, SetSize, SetStore, SortedAddRule, SortedAdded,
    SortedSetSize, SortedSetStore, WrongType,
};
pub use engine::evict::{Demand, EvictionPolicy, EvictionStats, Room};
pub use engine::{CleanStep, CleanerStats, Engine, MemoryUsage, SnapshotProgress};
pub use log::LogStats;
pub use model::HashMapStore;

/// Longest accepted key, in bytes (512 MiB, the Redis limit for a bulk string).
pub const MAX_KEY_LEN: usize = 512 << 20;

/// Longest accepted value, in bytes (512 MiB, the Redis limit for a bulk string).
pub const MAX_VALUE_LEN: usize = 512 << 20;

/// The storage of one shard.
///
/// See the [crate documentation](crate) for the time and expiry rules shared
/// by every method. Keys and values are arbitrary byte strings; both may be
/// empty.
pub trait ShardStore {
    /// Returns the value of `key`, or `None` if it is missing or expired, or
    /// holds a collection (see [`CollectionStore::get_string`] to tell).
    ///
    /// The returned slice borrows from the store, so it must be copied (for
    /// example into the reply buffer) before the next operation on the shard.
    fn get(&mut self, key: &[u8], now_ms: u64) -> Option<&[u8]>;

    /// Stores `value` under `key` if `options.condition` allows it.
    ///
    /// A successful `set` replaces both the value and the expiry: with
    /// [`SetExpiry::Never`] a deadline left over from a previous value is
    /// dropped, as a plain Redis `SET` does. [`SetExpiry::Keep`] carries the
    /// deadline of the previous value over instead (`KEEPTTL`).
    ///
    /// A deadline that is already in the past is accepted: the key is missing
    /// from the first read on, which is indistinguishable from deleting it.
    ///
    /// # Errors
    ///
    /// [`StoreError::KeyTooLong`] or [`StoreError::ValueTooLong`] if a length
    /// limit is exceeded, and [`StoreError::OutOfMemory`] if the store has
    /// no room for the value. Nothing is modified in either case (an engine
    /// that evicts may have evicted other keys). The limits are checked
    /// before the condition.
    fn set(
        &mut self,
        key: &[u8],
        value: &[u8],
        options: SetOptions,
        now_ms: u64,
    ) -> Result<SetOutcome, StoreError>;

    /// Removes `key`. Returns `true` if a live key was removed, `false` if the
    /// key was missing or expired.
    fn del(&mut self, key: &[u8], now_ms: u64) -> bool;

    /// Reports whether `key` exists and, if so, when it expires.
    fn expiry(&mut self, key: &[u8], now_ms: u64) -> KeyExpiry;

    /// Changes when `key` expires and leaves its value alone. Returns
    /// `Ok(false)` if the key is missing or expired; nothing is created in
    /// that case.
    ///
    /// [`SetExpiry::Never`] removes the deadline, [`SetExpiry::At`] sets or
    /// replaces it, and [`SetExpiry::Keep`] changes nothing. As with
    /// [`set`](Self::set), a deadline in the past is accepted and makes the
    /// key expired from the next operation on.
    ///
    /// # Errors
    ///
    /// [`StoreError::OutOfMemory`] if the store has no room to add or drop
    /// the deadline. Nothing is modified in that case.
    fn set_expiry(
        &mut self,
        key: &[u8],
        expiry: SetExpiry,
        now_ms: u64,
    ) -> Result<bool, StoreError>;

    /// Removes expired keys, looking at no more than about `budget` slots of
    /// the store, and remembers where to continue.
    ///
    /// One call does a bounded amount of work, whatever the size of the
    /// store; calling it repeatedly walks the whole store again and again.
    /// [`Sweep::pass_completed`] is set by the call that reaches the end. A
    /// key that expires behind the sweep's position is found by the next
    /// pass, or earlier by any operation that touches it.
    fn sweep(&mut self, budget: usize, now_ms: u64) -> Sweep;

    /// Number of stored keys that have a deadline, expired or not. While it
    /// is zero, [`sweep`](Self::sweep) has nothing to find.
    fn expiring(&self) -> usize;

    /// Number of keys held by the store.
    ///
    /// This counts expired keys that have not been removed yet, so it is an
    /// upper bound on the number of live keys (Redis `DBSIZE` behaves the same
    /// way).
    fn len(&self) -> usize;

    /// `true` if the store holds no keys at all, not even expired ones.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// A hint that `key` is about to be looked up: starts loading the part
    /// of the index where the key would be, without waiting for it.
    ///
    /// Together with [`prefetch_item`](Self::prefetch_item) this lets a
    /// caller that holds a batch of requests overlap their cache misses:
    /// call `prefetch_index` for every key of the batch, then
    /// `prefetch_item` for every key, then execute the requests. Neither
    /// call changes anything or has an effect on what the store returns. The
    /// default does nothing.
    #[inline]
    fn prefetch_index(&self, key: &[u8]) {
        let _ = key;
    }

    /// A hint that `key` is about to be looked up: starts loading the item
    /// the index most likely holds for it. Best called some time after
    /// [`prefetch_index`](Self::prefetch_index) for the same key, as it
    /// reads that part of the index. The default does nothing.
    #[inline]
    fn prefetch_item(&self, key: &[u8]) {
        let _ = key;
    }
}

/// Loads `value` and throws it away: a prefetch written without `unsafe`.
///
/// The caller reads the value from memory to pass it here; `black_box`
/// keeps the compiler from dropping that read. An out-of-order core issues
/// the load and goes on with the instructions after it, so several of them
/// in a row are several cache misses in flight at once, and a later access
/// to the same line finds it in the cache or on its way.
#[inline(always)]
pub(crate) fn touch<T>(value: T) {
    std::hint::black_box(value);
}

/// Options of a [`ShardStore::set`]: when to store, and until when.
///
/// The default is an unconditional `SET` with no expiry.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SetOptions {
    /// Whether the write depends on the key already existing.
    pub condition: SetCondition,
    /// The expiry the key has after a successful write.
    pub expiry: SetExpiry,
}

impl SetOptions {
    /// Unconditional write, no expiry (plain `SET key value`).
    pub const fn new() -> Self {
        Self {
            condition: SetCondition::Always,
            expiry: SetExpiry::Never,
        }
    }

    /// Write only if the key does not exist (`NX`), no expiry.
    pub const fn if_absent() -> Self {
        Self {
            condition: SetCondition::IfAbsent,
            expiry: SetExpiry::Never,
        }
    }

    /// Write only if the key already exists (`XX`), no expiry.
    pub const fn if_present() -> Self {
        Self {
            condition: SetCondition::IfPresent,
            expiry: SetExpiry::Never,
        }
    }

    /// Returns the same options with an absolute expiry deadline, in
    /// milliseconds on the timeline of `now_ms`.
    pub const fn expire_at(mut self, deadline_ms: u64) -> Self {
        self.expiry = SetExpiry::At(deadline_ms);
        self
    }
}

/// The condition of a [`ShardStore::set`]. An expired key counts as absent.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SetCondition {
    /// Always write.
    #[default]
    Always,
    /// Write only if the key does not exist (Redis `NX`).
    IfAbsent,
    /// Write only if the key already exists (Redis `XX`).
    IfPresent,
}

/// The expiry a key gets from a successful [`ShardStore::set`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SetExpiry {
    /// The key does not expire.
    #[default]
    Never,
    /// The key is live up to and including this absolute time, in milliseconds
    /// on the timeline of `now_ms`, and expired after it.
    At(u64),
    /// The key keeps the deadline it has (Redis `KEEPTTL`). A key that did
    /// not exist, or had expired, gets none.
    Keep,
}

/// What one [`ShardStore::sweep`] call did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Sweep {
    /// Expired keys removed by this call.
    pub removed: usize,
    /// This call reached the end of the store; the next one starts over.
    pub pass_completed: bool,
}

/// The result of a [`ShardStore::set`] that did not fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetOutcome {
    /// The value was written.
    Stored,
    /// Nothing was written because the [`SetCondition`] did not hold.
    ConditionNotMet,
}

/// The answer of [`ShardStore::expiry`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyExpiry {
    /// The key does not exist (or has expired).
    Missing,
    /// The key exists and never expires.
    Never,
    /// The key exists and expires after this absolute time in milliseconds.
    At(u64),
}

/// Why a [`ShardStore::set`] or [`ShardStore::set_expiry`] was rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreError {
    /// The key is longer than [`MAX_KEY_LEN`].
    KeyTooLong,
    /// The value is longer than [`MAX_VALUE_LEN`].
    ValueTooLong,
    /// The store has no room for the item: it holds as much as it may or
    /// can address, or the allocator has no memory to give. Deleting keys makes
    /// room; so does waiting for the cleaner if there is garbage to collect.
    OutOfMemory,
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::KeyTooLong => write!(f, "key is longer than {MAX_KEY_LEN} bytes"),
            Self::ValueTooLong => write!(f, "value is longer than {MAX_VALUE_LEN} bytes"),
            Self::OutOfMemory => write!(f, "the shard is out of memory"),
        }
    }
}

impl std::error::Error for StoreError {}

/// Why an [`Engine::apply_set`] or [`Engine::apply_set_expiry`] failed.
///
/// There is no counterpart of [`StoreError::OutOfMemory`]: these writes
/// are not refused for the memory limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApplyError {
    /// The key is longer than [`MAX_KEY_LEN`]. Depends on the key alone.
    KeyTooLong,
    /// The value is longer than [`MAX_VALUE_LEN`]. Depends on the value
    /// alone.
    ValueTooLong,
    /// The item could not be stored at all: the allocator has no memory to
    /// give, or the log holds as many segments as an item reference can
    /// address. Unlike the other two this depends on the state of this
    /// copy of the shard, so a caller that keeps copies identical cannot
    /// treat it as the result of the write: the copy has to stop.
    Exhausted,
}

impl ApplyError {
    /// The error of a write that was made without the memory limit: the
    /// only [`StoreError::OutOfMemory`] such a write can fail with is that
    /// nothing could be had beyond the limit either.
    pub(crate) const fn from_store(error: StoreError) -> Self {
        match error {
            StoreError::KeyTooLong => Self::KeyTooLong,
            StoreError::ValueTooLong => Self::ValueTooLong,
            StoreError::OutOfMemory => Self::Exhausted,
        }
    }
}

impl std::fmt::Display for ApplyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::KeyTooLong => write!(f, "key is longer than {MAX_KEY_LEN} bytes"),
            Self::ValueTooLong => write!(f, "value is longer than {MAX_VALUE_LEN} bytes"),
            Self::Exhausted => write!(f, "the shard cannot get memory for the item"),
        }
    }
}

impl std::error::Error for ApplyError {}

/// `true` if a key with this deadline is expired at `now_ms`.
#[inline]
pub(crate) const fn is_expired(deadline_ms: u64, now_ms: u64) -> bool {
    now_ms > deadline_ms
}

/// Checks the length limits shared by every implementation.
#[inline]
pub(crate) const fn check_lengths(key: &[u8], value: &[u8]) -> Result<(), StoreError> {
    if key.len() > MAX_KEY_LEN {
        return Err(StoreError::KeyTooLong);
    }
    if value.len() > MAX_VALUE_LEN {
        return Err(StoreError::ValueTooLong);
    }
    Ok(())
}
