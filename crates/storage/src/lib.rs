//! Per-shard storage for OverkillDB.
//!
//! OverkillDB is shared-nothing: every key belongs to exactly one shard and a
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
//! ```
//! use overkilldb_storage::{Engine, KeyExpiry, SetOptions, SetOutcome, ShardStore};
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
//!   operations take `&mut self`.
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
//!   hash index                               slab arena
//!   directory ─► segments (Swiss tables)     1 MiB pages, one size class each
//!                 slot = 1 B tag             ┌──────┬──────┬──────┬────
//!                      + 8 B (window, ref) ─►│ item │ item │ free │ …
//!                                            └──────┴──────┴──────┴────
//! ```
//!
//! **Slab.** Items are stored in chunks of fixed size classes: every multiple
//! of 8 from 16 to 64 bytes, then four classes per power of two up to 4096
//! (80, 96, 112, 128, 160, …). A page belongs to one class; freed chunks are
//! reused through a per-page free list threaded through the chunks, so a
//! chunk has no header of its own. A page whose chunks are all free is given
//! back to the allocator (one is kept as a spare), so memory goes down again
//! after many keys are deleted or expire. Items above 4096 bytes are
//! allocated individually.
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
//! lengths (8 more bytes).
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
//! `8 + 8 + 16 + 32 = 64` bytes and fills a 64-byte chunk exactly. The index
//! adds 9 bytes per slot at a load factor between 0.75 and 0.875, about 11
//! bytes per key. Computed from the engine's own structures
//! ([`Engine::memory_usage`]), not from process memory:
//!
//! | Keys | Bytes per key | of which slab | of which index |
//! |---:|---:|---:|---:|
//! | 1M | 76.14 | 65.02 | 11.12 |
//! | 4M | 75.34 | 64.23 | 11.11 |
//! | 10M | 75.01 | 64.07 | 10.94 |
//! | 16M | 75.14 | 64.03 | 11.11 |
//!
//! Sampled every 250K keys from 1M to 16M, the cost stays between 74.56 and
//! 76.14 bytes per key. It does not swing with the key count the way a table
//! that doubles does, because segments grow in small steps and independently
//! of each other. The slab column includes the one partly used page, which is
//! why it approaches 64 as the key count grows. The same key without a
//! deadline costs 8 bytes less.
//!
//! ## Snapshots
//!
//! [`Engine::snapshot_begin`] starts a point-in-time image of the shard that
//! is produced a few segments at a time, on the thread that owns the shard,
//! while reads and writes go on. It is copy-on-write at the granularity of
//! an index segment: a segment is serialized before the first change made to
//! it after the snapshot began, and otherwise when the walk gets to it. The
//! result is exactly the keys that were live when the snapshot began. The
//! cost is one 16-bit number per segment, kept in padding, and a buffer
//! whose size the caller controls; nothing is added per key. The stream of
//! records it produces is described in [`snapshot`].
//!
//! ## Not implemented yet
//!
//! * Items are never moved between slab pages. A page is only given back
//!   once its last item is gone, so after deleting a random subset of the
//!   keys the pages stay, partly used, until new items of the same size
//!   class fill them again.
//! * Emptied segments shrink in place but are not merged, and the directory
//!   does not shrink.
//! * The `version` field of the item header is reserved and always zero.
//!   Snapshots keep track of what they have serialized per segment, not per
//!   item.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod engine;
mod index;
mod item;
mod model;
mod slab;
pub mod snapshot;

#[cfg(test)]
pub(crate) mod conformance;
#[cfg(test)]
mod memory_tests;
#[cfg(test)]
mod proptests;
#[cfg(test)]
mod snapshot_tests;

pub use engine::{Engine, MemoryUsage, SnapshotProgress};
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
    /// Returns the value of `key`, or `None` if it is missing or expired.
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
    /// A deadline that is already in the past is accepted: the key is stored
    /// and is expired from the first read on, which is indistinguishable from
    /// deleting it.
    ///
    /// # Errors
    ///
    /// [`StoreError::KeyTooLong`] or [`StoreError::ValueTooLong`] if a length
    /// limit is exceeded. Nothing is modified in that case. The limits are
    /// checked before the condition.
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

    /// Changes when `key` expires and leaves its value alone. Returns `false`
    /// if the key is missing or expired; nothing is created in that case.
    ///
    /// [`SetExpiry::Never`] removes the deadline, [`SetExpiry::At`] sets or
    /// replaces it, and [`SetExpiry::Keep`] changes nothing. As with
    /// [`set`](Self::set), a deadline in the past is accepted and makes the
    /// key expired from the next operation on.
    fn set_expiry(&mut self, key: &[u8], expiry: SetExpiry, now_ms: u64) -> bool;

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

/// Why a [`ShardStore::set`] was rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreError {
    /// The key is longer than [`MAX_KEY_LEN`].
    KeyTooLong,
    /// The value is longer than [`MAX_VALUE_LEN`].
    ValueTooLong,
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::KeyTooLong => write!(f, "key is longer than {MAX_KEY_LEN} bytes"),
            Self::ValueTooLong => write!(f, "value is longer than {MAX_VALUE_LEN} bytes"),
        }
    }
}

impl std::error::Error for StoreError {}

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
