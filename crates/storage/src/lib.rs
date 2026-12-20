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
//! | [`ShardStore::get`] | `GET` |
//! | [`ShardStore::set`] | `SET` with `NX` / `XX` and `EX` / `PX` / `EXAT` / `PXAT`, `SETEX`, `SETNX` |
//! | [`ShardStore::del`] | `DEL` (one key) |
//! | [`ShardStore::expiry`] | `TTL`, `PTTL`, `EXISTS` |
//!
//! ```
//! use overkilldb_storage::{HashMapStore, KeyExpiry, SetOptions, SetOutcome, ShardStore};
//!
//! let mut shard = HashMapStore::new();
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
//! Expiry is lazy: a store may keep the bytes of an expired key until an
//! operation touches that key. That is why the read operations take
//! `&mut self`.
//!
//! # Implementations
//!
//! * [`HashMapStore`]: a small `HashMap`-backed implementation. It is the
//!   reference model that other implementations are tested against, and a
//!   perfectly usable store until the real engine is plugged in.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod model;

#[cfg(test)]
pub(crate) mod conformance;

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
    /// dropped, as a plain Redis `SET` does.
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
