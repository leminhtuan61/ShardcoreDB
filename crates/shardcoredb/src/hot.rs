//! Hot keys: read-only copies of the most read keys on every thread.
//!
//! With one shard per thread, every read of a key is executed by the thread
//! that owns it. A key that most clients read puts its whole load on one
//! thread, and the reads that arrive on the other threads each pay for a
//! trip to the owner and back. This module lets the owner hand out
//! read-only copies of such a key to every other thread, which then answer
//! `GET` of that key themselves.
//!
//! The idea follows CacheLib and mcrouter: a cheap, sampled count of the
//! reads finds the few keys that are read far more than the others, and only
//! those are copied (see `docs/architecture.md`, "Hot keys"). Nothing here
//! is taken from their code.
//!
//! # Detection (on the owner)
//!
//! The owner counts one in [`HotConfig::sample`] of the `GET`s it executes
//! in a count-min sketch ([`Sketch`]) with conservative update. Every
//! [`HotConfig::window`] samples all counters are halved, so a count is a
//! decaying share of the recent reads. A key whose estimate reaches
//! [`HotConfig::promote`] is copied to every other thread, up to
//! [`HotConfig::max_keys`] keys per shard and values of at most
//! [`HotConfig::max_value`] bytes. At the end of every window a copied key
//! is given up if the owner saw too few reads of it from its own
//! connections, or if it was written more than once per
//! [`HotConfig::write_share`] reads (estimated over all threads). Every
//! write of a copied key is held until all threads have the new value, which
//! costs the writer a round trip through every thread, so only keys that are
//! almost only read are worth copying. A key given up for its writes is not
//! copied again for [`HotConfig::cooldown`] windows.
//!
//! A write by a command on keys of several shards takes the copies back
//! before it is carried out ([`HotKeys::take_back`]), so the key is copied
//! anew when it is read again. What was counted of it in the window is kept
//! until then and the rule above applied to all of it, or such a key would
//! be copied after every write however often it is written.
//!
//! # Consistency
//!
//! A copy is only ever changed by messages from the owner, which travel in
//! the ring from the owner to that thread, in order. After every write to a
//! copied key the owner sends every other thread the key's new state (its
//! value and deadline, or "gone") and **holds the reply to the write until
//! every thread has acknowledged it**. So once a client has the reply to a
//! write, no thread holds an older copy, and a read on any connection
//! returns that value or a later one.
//!
//! A read must not overtake an earlier command of its own connection that is
//! still on its way to the owner: in a pipeline `SET k v` `GET k` the copy
//! has not seen the write yet, and in `GET k` `GET k` the first read may be
//! executed by the owner after a write the copy has not seen yet. So a copy
//! is only used for a connection that waits for no result from another
//! thread; otherwise the read goes to the owner, behind the rest. Once the
//! result of an earlier write has come back, the copies have it.
//!
//! What is not guaranteed: while a write is still unacknowledged, one
//! thread may already return the new value while another still returns the
//! old one. The write is in progress then; Redis, with one thread, would
//! show every reader the same value from the moment of the write.
//!
//! A copy of a key with a deadline is not used in the last
//! [`DEADLINE_MARGIN_MS`] before it: the threads' clocks differ by up to one
//! iteration of their loops, and near the deadline the owner decides.
//!
//! Copies are not part of the shard: snapshots, `DBSIZE`, `INFO keyspace`
//! and the memory limit do not see them.
//!
//! # Eviction
//!
//! The owner does not see the reads that the copies answer, so a key that is
//! read more than any other could look unused to it. It is held in the store
//! while there are copies of it, and is not evicted.

use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasherDefault, Hasher};

/// A copy is not used once its deadline is this close: the owner, whose
/// clock decides, answers instead.
pub const DEADLINE_MARGIN_MS: u64 = 1000;

/// Tuning of hot-key detection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HotConfig {
    /// One in this many reads is counted (a power of two).
    pub sample: u32,
    /// Counted reads after which every count is halved.
    pub window: u32,
    /// Estimated count at which a key is copied.
    pub promote: u16,
    /// Counted reads of a copied key from the owner's own connections, in
    /// one window, below which its copies are given up.
    pub keep: u32,
    /// Most keys one shard has copied out at a time.
    pub max_keys: usize,
    /// Largest value that is copied, in bytes.
    pub max_value: usize,
    /// A copied key is given up if it is written more than once per this
    /// many reads.
    pub write_share: u32,
    /// Windows in which a key given up for its writes is not copied again.
    pub cooldown: u32,
}

impl Default for HotConfig {
    fn default() -> Self {
        Self {
            sample: 8,
            window: 4096,
            promote: 64,
            keep: 4,
            max_keys: 16,
            max_value: 4096,
            write_share: 32,
            cooldown: 64,
        }
    }
}

/// Count-min sketch of 4 rows with 16-bit counters, conservative update.
#[derive(Debug)]
struct Sketch {
    counters: Box<[u16]>,
    width_bits: u32,
}

const ROWS: usize = 4;

impl Sketch {
    fn new(width_bits: u32) -> Self {
        Self {
            counters: vec![0; ROWS << width_bits].into_boxed_slice(),
            width_bits,
        }
    }

    fn indices(&self, hash: u64) -> [usize; ROWS] {
        // The keys of one shard agree in their hash modulo the number of
        // shards; multiplying spreads every bit into the high ones, which
        // pick the counters.
        let mixed = hash.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let width = 1usize << self.width_bits;
        std::array::from_fn(|row| {
            let bits = (mixed >> (64 - self.width_bits as usize * (row + 1))) as usize;
            row * width + (bits & (width - 1))
        })
    }

    /// Counts one more occurrence of `hash` and returns the new estimate.
    fn add(&mut self, hash: u64) -> u16 {
        let indices = self.indices(hash);
        let min = indices.iter().map(|&i| self.counters[i]).min().unwrap_or(0);
        let new = min.saturating_add(1);
        for i in indices {
            // Conservative update: only the counters that are the minimum
            // grow, so a count is overestimated less.
            if self.counters[i] < new {
                self.counters[i] = new;
            }
        }
        new
    }

    fn halve(&mut self) {
        for counter in self.counters.iter_mut() {
            *counter >>= 1;
        }
    }
}

/// A hasher for keys that are already hashes.
#[derive(Debug, Default)]
pub struct Identity(u64);

impl Hasher for Identity {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = self.0.rotate_left(8) ^ u64::from(byte);
        }
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = value;
    }
}

pub(crate) type ByHash<V> = HashMap<u64, V, BuildHasherDefault<Identity>>;

/// A key this shard has copied out.
#[derive(Debug)]
struct Replicated {
    key: Box<[u8]>,
    /// The copies are being given up; the entry goes once no message about
    /// it is unacknowledged.
    dropping: bool,
    /// Given up for a write, not for what was counted; see
    /// [`HotKeys::take_back`].
    taken_back: bool,
    /// Rounds that include this key and are not acknowledged yet.
    inflight: u32,
    /// What was counted in this window.
    counts: Counts,
}

/// The reads and writes of a copied key in one window.
#[derive(Debug, Clone, Copy, Default)]
struct Counts {
    /// Counted reads from this thread's connections.
    reads: u32,
    writes: u32,
}

/// A reply the owner holds until the copies have seen the write.
#[derive(Debug)]
pub enum Held {
    /// For one of this thread's connections.
    Local {
        ticket: crate::dispatch::Ticket,
        body: HeldBody,
    },
    /// For an operation another thread sent.
    Remote {
        to: usize,
        ticket: crate::dispatch::Ticket,
        body: HeldBody,
    },
    /// Not a reply: the reservation of an ordered command (its age, which
    /// names it, and attempt) that writes keys of the round. It is
    /// accepted when no thread has a copy of them any more.
    Reserved { age: u64, attempt: u32 },
}

/// A held reply, or the part of one shard of a multi-key reply.
#[derive(Debug)]
pub enum HeldBody {
    /// A complete encoded reply.
    Bytes(Vec<u8>),
    /// The part of a `DEL`: `found` of its `keys` keys were removed.
    Count { found: u32, keys: u32 },
    /// The part of an `MSET`: empty `error` if its `keys` pairs were stored.
    Status { error: Vec<u8>, keys: u32 },
    /// Elements of an `MGET`, with the positions of their keys.
    Elements(Vec<u8>),
    /// The error reply of a command that was not carried out, standing for
    /// `keys` results.
    Failed { error: Vec<u8>, keys: u32 },
    /// The figures of a shard.
    Stats(Box<crate::info::ShardStats>),
    /// Not a reply: bytes that are no longer counted for the connection;
    /// see [`crate::replies::Body::Uncharge`].
    Uncharge(usize),
    /// See [`crate::replies::Body::Decided`].
    Decided,
    /// The results of a shard's share of a transaction; see
    /// [`crate::replies::Results`].
    Share(Vec<u8>),
    /// The numbers of watched keys; see [`crate::replies::Body::Watched`].
    Watched(Vec<u8>),
}

#[derive(Debug, Default)]
struct Round {
    /// Acknowledgements still missing.
    missing: usize,
    keys: Vec<u64>,
    held: Vec<Held>,
}

/// A read-only copy of a key of another shard.
#[derive(Debug)]
struct Copy {
    key: Box<[u8]>,
    value: Box<[u8]>,
    /// Absolute deadline in milliseconds; 0: none.
    deadline: u64,
}

/// Figures of one thread.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HotStats {
    /// Keys of this shard copied to the other threads.
    pub keys: u64,
    /// Copies of keys of other shards on this thread, and their bytes.
    pub copies: u64,
    pub copy_bytes: u64,
    /// Reads answered from a copy.
    pub hits: u64,
    /// Writes to copied keys, each held until the copies had the result.
    pub writes: u64,
}

/// What [`HotKeys::observe_read`] asks the caller to do.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Observed {
    /// Copy the key to the other threads.
    pub promote: bool,
    /// The window ended: give up the keys of [`HotKeys::cold_keys`].
    pub window_ended: bool,
}

/// The hot-key state of one thread: the keys of its shard it has copied
/// out, and its copies of other shards' keys.
#[derive(Debug)]
pub struct HotKeys {
    config: HotConfig,
    threads: usize,
    sketch: Sketch,
    /// Reads until the next sample.
    countdown: u32,
    /// Samples in this window.
    samples: u32,
    replicated: ByHash<Replicated>,
    /// Keys given up for their writes, and the windows until they may be
    /// copied again; at most [`HotConfig::max_keys`].
    cooling: ByHash<u32>,
    /// What was counted in this window of keys whose copies were taken back
    /// and that are not copied out again yet; at most
    /// [`HotConfig::max_keys`].
    taken_back: ByHash<Counts>,
    /// Unacknowledged rounds; they complete in the order they began, because
    /// each thread acknowledges in the order it receives.
    rounds: VecDeque<Round>,
    /// Number of the round at the front of `rounds`.
    first_round: u64,
    copies: ByHash<Copy>,
    copy_bytes: usize,
    hits: u64,
    writes: u64,
}

impl HotKeys {
    pub fn new(config: HotConfig, threads: usize) -> Self {
        assert!(
            config.sample.is_power_of_two(),
            "sample must be a power of two"
        );
        Self {
            config,
            threads,
            sketch: Sketch::new(10),
            countdown: config.sample,
            samples: 0,
            replicated: ByHash::default(),
            cooling: ByHash::default(),
            taken_back: ByHash::default(),
            rounds: VecDeque::new(),
            first_round: 0,
            copies: ByHash::default(),
            copy_bytes: 0,
            hits: 0,
            writes: 0,
        }
    }

    pub fn config(&self) -> &HotConfig {
        &self.config
    }

    pub fn stats(&self) -> HotStats {
        HotStats {
            keys: self.replicated.len() as u64,
            copies: self.copies.len() as u64,
            copy_bytes: self.copy_bytes as u64,
            hits: self.hits,
            writes: self.writes,
        }
    }

    // Owner side.

    /// Counts a read of `key` (of this shard) executed here; `local` if it
    /// came from one of this thread's connections.
    pub fn observe_read(&mut self, hash: u64, key: &[u8], local: bool) -> Observed {
        if self.skip_read() {
            return Observed::default();
        }
        self.observe_sample(hash, key, local)
    }

    /// Counts a read; `true` if it is not one of the sampled reads, which
    /// go to [`observe_sample`](Self::observe_sample).
    pub fn skip_read(&mut self) -> bool {
        self.countdown -= 1;
        if self.countdown != 0 {
            return true;
        }
        self.countdown = self.config.sample;
        false
    }

    /// [`observe_read`](Self::observe_read) for a read that
    /// [`skip_read`](Self::skip_read) selected.
    pub fn observe_sample(&mut self, hash: u64, key: &[u8], local: bool) -> Observed {
        let mut observed = Observed::default();
        self.samples += 1;
        match self.replicated.get_mut(&hash) {
            Some(entry) => {
                if local && *entry.key == *key {
                    entry.counts.reads += 1;
                }
            }
            None => {
                if local && let Some(counts) = self.taken_back.get_mut(&hash) {
                    counts.reads += 1;
                }
                let estimate = self.sketch.add(hash);
                if estimate >= self.config.promote
                    && self.replicated.len() < self.config.max_keys
                    && !self.cooling.contains_key(&hash)
                    && key.len() <= usize::from(u8::MAX)
                {
                    observed.promote = true;
                }
            }
        }
        if self.samples >= self.config.window {
            self.samples = 0;
            self.sketch.halve();
            self.cooling.retain(|_, windows| {
                *windows -= 1;
                *windows > 0
            });
            observed.window_ended = !self.replicated.is_empty() || !self.taken_back.is_empty();
        }
        observed
    }

    pub fn has_replicated(&self) -> bool {
        !self.replicated.is_empty()
    }

    /// `true` if `key` is copied out (or its copies are being given up).
    pub fn is_replicated(&self, hash: u64, key: &[u8]) -> bool {
        self.replicated
            .get(&hash)
            .is_some_and(|entry| *entry.key == *key)
    }

    /// Records `key` as copied out; `false` if another key with the same
    /// hash is.
    pub fn add_replicated(&mut self, hash: u64, key: &[u8]) -> bool {
        if self.replicated.contains_key(&hash) {
            return false;
        }
        self.replicated.insert(
            hash,
            Replicated {
                key: key.into(),
                dropping: false,
                taken_back: false,
                inflight: 0,
                counts: self.taken_back.remove(&hash).unwrap_or_default(),
            },
        );
        true
    }

    /// Counts a write of a copied key; returns `true` if its copies are
    /// being given up.
    pub fn note_write(&mut self, hash: u64) -> bool {
        self.writes += 1;
        match self.replicated.get_mut(&hash) {
            Some(entry) => {
                entry.counts.writes += 1;
                entry.dropping
            }
            None => true,
        }
    }

    /// Counts a write of a copied key before which its copies are given up,
    /// other than after [`note_write`](Self::note_write), where they are
    /// brought up to date.
    pub fn take_back(&mut self, hash: u64) {
        self.writes += 1;
        if let Some(entry) = self.replicated.get_mut(&hash) {
            entry.counts.writes += 1;
            entry.dropping = true;
            entry.taken_back = true;
        }
    }

    /// Gives up the copies of `hash` from now on.
    pub fn mark_dropping(&mut self, hash: u64) {
        if let Some(entry) = self.replicated.get_mut(&hash) {
            entry.dropping = true;
        }
    }

    /// At the end of a window: the copied keys to give up, already marked
    /// as such. Resets the counts of the others.
    pub fn cold_keys(&mut self) -> Vec<(u64, Box<[u8]>)> {
        let HotConfig {
            keep,
            write_share,
            cooldown,
            max_keys,
            ..
        } = self.config;
        // The owner sees the reads of its own connections only: about one in
        // `threads` of them if connections are spread evenly.
        let per_read = u64::from(self.config.sample) * self.threads as u64;
        let written_too_often = |counts: Counts| {
            u64::from(counts.writes) * u64::from(write_share) > u64::from(counts.reads) * per_read
        };
        let cooling = &mut self.cooling;
        let mut cool = |hash| {
            if cooldown > 0 && cooling.len() < max_keys {
                cooling.insert(hash, cooldown);
            }
        };
        for (hash, counts) in self.taken_back.drain() {
            if written_too_often(counts) {
                cool(hash);
            }
        }
        let mut cold = Vec::new();
        for (&hash, entry) in &mut self.replicated {
            let counts = std::mem::take(&mut entry.counts);
            let written = written_too_often(counts);
            if entry.dropping {
                // Its copies are on their way back already.
                if entry.taken_back && written {
                    cool(hash);
                }
            } else if counts.reads < keep || written {
                entry.dropping = true;
                cold.push((hash, entry.key.clone()));
                if written {
                    cool(hash);
                }
            }
        }
        cold
    }

    /// Starts a round about the keys `keys`, with one message to each other
    /// thread per key; `held` is released when all are acknowledged.
    /// Returns the number of the round, which the messages carry.
    pub fn begin_round(&mut self, keys: Vec<u64>, held: Vec<Held>) -> u64 {
        for hash in &keys {
            if let Some(entry) = self.replicated.get_mut(hash) {
                entry.inflight += 1;
            }
        }
        let missing = keys.len() * (self.threads - 1);
        self.rounds.push_back(Round {
            missing,
            keys,
            held,
        });
        self.first_round + self.rounds.len() as u64 - 1
    }

    /// Rounds that have not completed yet.
    pub fn open_rounds(&self) -> usize {
        self.rounds.len()
    }

    /// Adds `held` to the round `round`, which has not completed yet.
    pub fn hold(&mut self, round: u64, held: Held) {
        let index = (round - self.first_round) as usize;
        self.rounds[index].held.push(held);
    }

    /// An acknowledgement of a message of round `round`. Returns the
    /// replies released by the rounds that are now complete, and calls
    /// `gone` once with each key that
    /// [`add_replicated`](Self::add_replicated) recorded and of which no
    /// thread has a copy any more.
    pub fn acknowledge(
        &mut self,
        round: u64,
        released: &mut Vec<Held>,
        mut gone: impl FnMut(&[u8]),
    ) {
        let Some(index) = round
            .checked_sub(self.first_round)
            .and_then(|index| usize::try_from(index).ok())
            .filter(|&index| index < self.rounds.len())
        else {
            debug_assert!(false, "acknowledgement of unknown round {round}");
            return;
        };
        self.rounds[index].missing -= 1;
        while self.rounds.front().is_some_and(|round| round.missing == 0) {
            let round = self.rounds.pop_front().unwrap_or_default();
            self.first_round += 1;
            for hash in round.keys {
                if let Some(entry) = self.replicated.get_mut(&hash) {
                    entry.inflight -= 1;
                    if entry.dropping
                        && entry.inflight == 0
                        && let Some(entry) = self.replicated.remove(&hash)
                    {
                        if entry.taken_back && self.taken_back.len() < self.config.max_keys {
                            self.taken_back.insert(hash, entry.counts);
                        }
                        gone(&entry.key);
                    }
                }
            }
            released.extend(round.held);
        }
    }

    // Copy side.

    /// The value of the copy of `key`, if this thread has one that may be
    /// used at `now_ms`.
    pub fn read_copy(&mut self, hash: u64, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        if self.copy(hash, key, now_ms).is_some() {
            self.hits += 1;
        }
        self.copy(hash, key, now_ms)
    }

    /// [`read_copy`](Self::read_copy) without counting a read.
    pub fn copy(&self, hash: u64, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        let copy = self.copies.get(&hash)?;
        if *copy.key != *key
            || (copy.deadline != 0 && now_ms.saturating_add(DEADLINE_MARGIN_MS) >= copy.deadline)
        {
            return None;
        }
        Some(&copy.value)
    }

    pub fn has_copies(&self) -> bool {
        !self.copies.is_empty()
    }

    /// Makes the copy of `key` hold `value` and `deadline` (0: none).
    pub fn store_copy(&mut self, hash: u64, key: &[u8], value: &[u8], deadline: u64) {
        let copy = Copy {
            key: key.into(),
            value: value.into(),
            deadline,
        };
        self.copy_bytes += copy.key.len() + copy.value.len();
        // Another key with the same hash loses its copy; reads of it go to
        // its owner.
        if let Some(old) = self.copies.insert(hash, copy) {
            self.copy_bytes -= old.key.len() + old.value.len();
        }
    }

    /// Removes the copy of `key`, if this thread has one.
    pub fn remove_copy(&mut self, hash: u64, key: &[u8]) {
        if self.copies.get(&hash).is_some_and(|copy| *copy.key == *key)
            && let Some(old) = self.copies.remove(&hash)
        {
            self.copy_bytes -= old.key.len() + old.value.len();
        }
    }
}

/// The message that sets a copy: deadline, key length, key, value.
pub fn encode_copy(out: &mut Vec<u8>, key: &[u8], value: &[u8], deadline: u64) {
    out.extend_from_slice(&deadline.to_le_bytes());
    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
    out.extend_from_slice(key);
    out.extend_from_slice(value);
}

/// The parts of a message written by [`encode_copy`]: key, value, deadline.
pub fn decode_copy(bytes: &[u8]) -> Option<(&[u8], &[u8], u64)> {
    let deadline = u64::from_le_bytes(bytes.get(..8)?.try_into().ok()?);
    let klen = u32::from_le_bytes(bytes.get(8..12)?.try_into().ok()?) as usize;
    let rest = bytes.get(12..)?;
    let key = rest.get(..klen)?;
    let value = rest.get(klen..)?;
    Some((key, value, deadline))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sketch_finds_a_key_that_is_read_far_more_than_others() {
        let config = HotConfig::default();
        let mut hot = HotKeys::new(config, 4);
        let mut promoted = None;
        for i in 0u64..200_000 {
            // One read in ten is of key 7, and so is one sample in ten (the
            // eighth read of every eight is sampled); the rest are spread over a
            // million keys.
            let hash = if i % 10 == 3 {
                7u64.wrapping_mul(0x1234_5678_9abc_def1)
            } else {
                (i * 2_654_435_761) % 1_000_000
            };
            if hot.observe_read(hash, b"k", true).promote {
                promoted = Some(hash);
                break;
            }
        }
        assert_eq!(promoted, Some(7u64.wrapping_mul(0x1234_5678_9abc_def1)));
    }

    #[test]
    fn uniform_reads_promote_nothing() {
        let mut hot = HotKeys::new(HotConfig::default(), 4);
        let mut state = 1u64;
        for _ in 0..2_000_000 {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            let hash = (state >> 11) % 250_000;
            assert!(!hot.observe_read(hash, b"k", true).promote);
        }
    }

    #[test]
    fn a_key_written_too_often_is_given_up_and_not_copied_again_for_a_while() {
        let config = HotConfig {
            sample: 1,
            window: 16,
            promote: 4,
            keep: 1,
            max_keys: 4,
            max_value: 64,
            write_share: 32,
            cooldown: 3,
        };
        let mut hot = HotKeys::new(config, 2);
        assert!(hot.add_replicated(7, b"k"));
        // 16 reads seen by the owner: about 32 over both threads. One write
        // is within the share.
        hot.note_write(7);
        let mut ended = false;
        for _ in 0..16 {
            ended |= hot.observe_read(7, b"k", true).window_ended;
        }
        assert!(ended);
        assert!(hot.cold_keys().is_empty());
        // Two are not.
        hot.note_write(7);
        hot.note_write(7);
        for _ in 0..16 {
            hot.observe_read(7, b"k", true);
        }
        let cold = hot.cold_keys();
        assert_eq!(cold.len(), 1);
        let round = hot.begin_round(vec![7], Vec::new());
        let mut released = Vec::new();
        let mut gone = Vec::new();
        hot.acknowledge(round, &mut released, |key| gone.push(key.to_vec()));
        assert_eq!(gone, [b"k"]);
        assert!(!hot.has_replicated());
        // Read as much as ever, it is not copied for 3 windows.
        let mut promoted_in = None;
        for read in 0..16 * 5 {
            if hot.observe_read(7, b"k", true).promote {
                promoted_in = Some(read / 16);
                break;
            }
        }
        assert_eq!(promoted_in, Some(3));
    }

    /// A key whose copies are taken back before every write is judged by
    /// all the writes of a window, not by those since it was copied last.
    #[test]
    fn a_key_whose_copies_are_taken_back_too_often_is_not_copied_for_a_while() {
        let config = HotConfig {
            sample: 1,
            window: 64,
            promote: 2,
            keep: 1,
            max_keys: 4,
            max_value: 64,
            write_share: 32,
            cooldown: 3,
        };
        // On two threads each read stands for two: 8 or 24 reads per write
        // against a share of 32.
        for (reads, copied_on) in [(8, false), (24, true)] {
            let mut hot = HotKeys::new(config, 2);
            let mut rounds_in_window = Vec::new();
            for _window in 0..3 {
                let mut rounds = 0;
                let mut ended = false;
                for read in 0.. {
                    let observed = hot.observe_read(7, b"k", true);
                    if observed.promote {
                        assert!(hot.add_replicated(7, b"k"));
                        let round = hot.begin_round(vec![7], Vec::new());
                        hot.acknowledge(round, &mut Vec::new(), |_| {});
                    }
                    if observed.window_ended {
                        ended = true;
                        for (hash, _) in hot.cold_keys() {
                            let round = hot.begin_round(vec![hash], Vec::new());
                            hot.acknowledge(round, &mut Vec::new(), |_| {});
                        }
                    }
                    if read % reads == reads - 1 && hot.is_replicated(7, b"k") {
                        hot.take_back(7);
                        let round = hot.begin_round(vec![7], Vec::new());
                        hot.acknowledge(round, &mut Vec::new(), |_| {});
                        assert!(!hot.is_replicated(7, b"k"));
                        rounds += 1;
                    }
                    if read == 63 {
                        break;
                    }
                }
                assert!(ended || rounds == 0);
                rounds_in_window.push(rounds);
            }
            assert!(rounds_in_window[0] > 0);
            assert_eq!(rounds_in_window[1] > 0, copied_on, "{rounds_in_window:?}");
        }
    }

    #[test]
    fn rounds_release_their_replies_in_order_once_acknowledged() {
        let mut hot = HotKeys::new(HotConfig::default(), 3);
        assert!(hot.add_replicated(1, b"a"));
        let reply = |n: u8| Held::Local {
            ticket: crate::dispatch::Ticket {
                conn: 0,
                slot: u64::from(n),
            },
            body: HeldBody::Count { found: 1, keys: 1 },
        };
        let first = hot.begin_round(vec![1], vec![reply(1)]);
        let second = hot.begin_round(vec![1], vec![reply(2)]);
        hot.mark_dropping(1);
        let mut released = Vec::new();
        let mut gone = Vec::new();
        // Two other threads per round.
        hot.acknowledge(second, &mut released, |key| gone.push(key.to_vec()));
        hot.acknowledge(second, &mut released, |key| gone.push(key.to_vec()));
        assert!(released.is_empty(), "the first round is not complete");
        hot.acknowledge(first, &mut released, |key| gone.push(key.to_vec()));
        assert!(hot.is_replicated(1, b"a"));
        assert!(gone.is_empty());
        hot.acknowledge(first, &mut released, |key| gone.push(key.to_vec()));
        assert_eq!(released.len(), 2);
        assert_eq!(gone, [b"a"]);
        assert!(
            !hot.is_replicated(1, b"a"),
            "dropped once nothing is in flight"
        );
    }

    #[test]
    fn copies_are_not_used_near_their_deadline() {
        let mut hot = HotKeys::new(HotConfig::default(), 2);
        hot.store_copy(5, b"k", b"v", 0);
        assert_eq!(hot.read_copy(5, b"k", 10), Some(&b"v"[..]));
        assert_eq!(hot.read_copy(5, b"other", 10), None);
        hot.store_copy(5, b"k", b"w", 5000);
        assert_eq!(hot.read_copy(5, b"k", 3999), Some(&b"w"[..]));
        assert_eq!(hot.read_copy(5, b"k", 4000), None);
        assert_eq!(hot.stats().copy_bytes, 2);
        hot.remove_copy(5, b"k");
        assert_eq!(hot.stats().copies, 0);
        assert_eq!(hot.stats().copy_bytes, 0);
    }

    #[test]
    fn copy_messages_round_trip() {
        let mut out = Vec::new();
        encode_copy(&mut out, b"key", b"value", 42);
        assert_eq!(decode_copy(&out), Some((&b"key"[..], &b"value"[..], 42)));
        assert_eq!(decode_copy(&out[..10]), None);
    }
}
