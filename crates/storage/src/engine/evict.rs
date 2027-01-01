//! Eviction: a full engine removes keys that are used little instead of
//! refusing writes, if it has been told to
//! ([`Engine::set_eviction`]).
//!
//! # The policy
//!
//! A clock over the order of the log, with a class on probation. Eviction is
//! part of the cleaner: an *evicting walk* goes through a segment like a
//! cleaning one, but copies only the items that have been used since a walk
//! last saw them, takes their mark of use off, and removes the others. The
//! mark is one bit of the item's header, so nothing is kept per key, and
//! there is no list to maintain when a key is read or written. Segments
//! filled with new keys go first while they are a certain share of the log
//! (`log/evict.rs`), so a key that is written and never used again is gone
//! before it has pushed out much else.
//!
//! The idea of a small queue for new keys in front of the main one is that
//! of S3-FIFO (Yang, Zhang, Qiu, Yue and Rashmi, *FIFO Queues are All You
//! Need for Cache Eviction*, SOSP 2023); that an evicting merge of log
//! segments needs no order among the items, that of Segcache (Yang, Yue and
//! Rashmi, NSDI 2021). `tests/eviction_sim.rs` compares them.
//!
//! # What is a use
//!
//! A read of the value ([`ShardStore::get`](crate::ShardStore::get),
//! [`get_string`](crate::CollectionStore::get_string)), and
//! every write that finds the key: a new value, a new deadline, and a `set`
//! whose condition does not hold because the key exists. A key that is new
//! starts without the mark. [`expiry`](crate::ShardStore::expiry) (`TTL`,
//! `EXISTS`) and [`peek`](Engine::peek) are no use.
//!
//! # Where the work is done
//!
//! * [`Engine::clean`], the step of the event loop, runs an evicting walk
//!   while the head of the log could not open another segment.
//! * [`Engine::set`](crate::ShardStore::set) and `set_expiry` first walk a
//!   few entries themselves in that state ([`PACE`]), so that writers cannot
//!   get far ahead of the walk.
//! * A write that finds no room all the same fails with
//!   [`StoreError::OutOfMemory`], and its caller asks for room with
//!   [`Engine::evict_step`] until there is some. That is the one place where
//!   items go that carry the mark.
//!
//! None of it does anything on an engine without a policy.
//!
//! # What is never evicted
//!
//! A key that is held ([`Engine::hold`]), the key of the write that needs
//! the room, the keys an unfinished batch has written
//! ([`Engine::begin_batch`]), and with [`EvictionPolicy::VolatileClock`]
//! every key without a deadline.
//!
//! Nor is a collection (a hash), whatever its form: a large one is many
//! entries, and one of them must not go without the others. The walk copies
//! them all, and the log counts their bytes, so that it does not look for
//! room where there are only collections.

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

use super::{CLEAN_ENTRY_COST, CleanStep, Engine, hash_key};
use crate::item::{Item, Tag};
use crate::log::{Bytes, DEFAULT_SEGMENT_SIZE, Evicts, ItemRef, MAX_ITEM};
use crate::{SetCondition, SetExpiry, SetOptions, SetOutcome, ShardStore, StoreError, is_expired};

/// While the log is short of room, a write walks this many times the size of
/// its item before it stores it. The walk keeps up with the writes as long
/// as it frees more than one byte in this many.
const PACE: usize = 8;

/// The least such a walk looks at, in bytes: four small entries.
const MIN_PACE: usize = 4 * CLEAN_ENTRY_COST;

/// The most it looks at. With [`EvictionPolicy::VolatileClock`] few keys may
/// have a deadline; then a walk has to look at more to free a byte, and it
/// does so ahead of every write instead of for one write in many.
const MAX_PACE: usize = 1024 * 1024;

/// The most segments a write walks for the sake of the items that carry
/// the mark of use, before it takes what comes.
const MOST_SPARING: usize = 16;

/// The most bytes of the log one write looks at beyond what it needs
/// itself. If a large item is expected to need more, it is refused.
const MOST_WALKED: usize = 256 * 1024 * 1024;

/// How many entries ahead a walk starts loading their place in the index.
const AHEAD: usize = 16;

/// The table of held keys and the list of a batch give back what they have
/// grown to beyond this many entries.
const KEPT_ENTRIES: usize = 1024;

/// Bytes of the log one [`Engine::evict_step`] looks at.
const EVICT_STEP: usize = 64 * 1024;

/// Which keys a full engine evicts; see [`Engine::set_eviction`].
///
/// The names are those of Redis' `maxmemory-policy` where the meaning is
/// the same. `clock` stands for what Redis has no name for: the policy keeps
/// neither the order of the last uses (LRU) nor a count of them (LFU), but
/// one bit per key that says whether it has been used lately.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EvictionPolicy {
    /// None: a write that finds no room is refused.
    #[default]
    NoEviction,
    /// Any key, chosen by a clock with a class on probation.
    AllKeysClock,
    /// Only keys with a deadline, chosen the same way.
    VolatileClock,
}

impl EvictionPolicy {
    /// All policies.
    pub const ALL: [Self; 3] = [Self::NoEviction, Self::AllKeysClock, Self::VolatileClock];

    /// The name of the policy.
    pub const fn name(self) -> &'static str {
        match self {
            Self::NoEviction => "noeviction",
            Self::AllKeysClock => "allkeys-clock",
            Self::VolatileClock => "volatile-clock",
        }
    }

    /// The policy called `name`.
    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|policy| policy.name() == name)
    }

    /// `false` for [`NoEviction`](Self::NoEviction).
    pub const fn evicts(self) -> bool {
        !matches!(self, Self::NoEviction)
    }
}

/// What eviction has done since the engine was created; see
/// [`Engine::eviction_stats`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EvictionStats {
    /// Keys evicted.
    pub evicted_keys: u64,
    /// Bytes of their items.
    pub evicted_bytes: u64,
    /// Of the keys, those that carried the mark of use and went because a
    /// write could not wait.
    pub evicted_used_keys: u64,
}

/// What an [`Engine::evict_step`] has come to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Room {
    /// There may be room now: try the write again.
    Made,
    /// The step has used up its budget: call again.
    Working,
    /// Nothing more can be evicted for this write.
    Full,
}

/// The state of one write's demand for room, from its first refusal to the
/// end; see [`Engine::evict_step`]. Start each write with a new one.
#[derive(Debug, Default)]
pub struct Demand {
    begun: bool,
    /// For an item that gets a block of its own, or for free bytes: what
    /// stays has to end up in as few segments as possible.
    compact: bool,
    /// Segments walked for the write.
    walks: usize,
    /// While the walks, and the large items looked at in segments' worth,
    /// are fewer than this, they spare the items that carry the mark.
    sparing: usize,
    /// [`Eviction::passed`] when the demand began.
    passed: usize,
    /// The most it may walk: after that, everything has been looked at.
    limit: usize,
    /// The open segments have been closed so that a walk can have them.
    closed_open: bool,
    /// The segment opened last when the walks began to spare nothing: they
    /// take none that was opened later.
    until: Option<u64>,
    /// A segment has been released since the write was last tried.
    released: bool,
}

/// What a demand is for.
#[derive(Clone, Copy, Debug)]
enum Goal {
    /// Room for an item of this size.
    Item(usize),
    /// This many [free bytes](Engine::free_bytes).
    Free(usize),
}

/// How a walk treats the live items of its segment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Walk {
    /// It copies them: the segment was taken for its dead bytes.
    #[default]
    Clean,
    /// It evicts those without the mark of use, and takes the mark off the
    /// others.
    Evict,
    /// It evicts whatever may go, used or not.
    Force,
}

/// What a walk does with one live item.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    /// Keep it as it is.
    Keep,
    /// Keep it this time, and take the mark of use off.
    Spare,
    Evict,
}

/// A hasher for keys that are hashes already.
#[derive(Default)]
pub(super) struct Identity(u64);

impl Hasher for Identity {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _: &[u8]) {
        unreachable!("only hashes are looked up");
    }

    fn write_u64(&mut self, hash: u64) {
        self.0 = hash;
    }
}

/// What an [`Engine`] keeps for eviction: a fixed number of words, and the
/// hashes of the keys held.
#[derive(Default)]
pub(super) struct Eviction {
    /// There is a policy, and it evicts.
    pub(super) on: bool,
    policy: EvictionPolicy,
    /// The hash of the key of the last write: it is not evicted to make
    /// room for that write, which may go on from what the key holds
    /// (`KEEPTTL`, `XX`, a counter). It stays set until the next write.
    writing: u64,
    /// That write replaces whatever is there, and the old value could be in
    /// its way: it is one of a large item or of a batch. Once it is certain
    /// that there can be room, the old value may go for it.
    replaces: bool,
    /// How often each key is held, by hash. Two keys with one hash are held
    /// together, which costs an eviction and nothing else.
    held: HashMap<u64, u32, BuildHasherDefault<Identity>>,
    /// The keys written by the batch in progress, all of them held.
    batch: Vec<u64>,
    in_batch: bool,
    /// How the segment being cleaned is walked.
    walk: Walk,
    /// The clock's hand over the table of large items, and the bytes of
    /// them it has yet to pass to keep up with the hand over the log.
    hand: usize,
    credit: usize,
    /// Bytes of large items the hand has passed since the engine was
    /// created.
    passed: usize,
    /// Walks in a row that have evicted nothing.
    vain: usize,
    stats: EvictionStats,
}

impl Engine {
    /// The smallest [limit](Engine::with_memory_limit) an engine that evicts
    /// works well with: eight segments. With fewer, the two open segments
    /// and the one kept for the cleaner are so much of the log that the keys
    /// do not stay long enough to show whether they are used (see
    /// `tests/eviction_sim.rs`).
    pub const MIN_EVICTION_LIMIT: usize = 8 * DEFAULT_SEGMENT_SIZE;

    /// Says what the engine does when a write finds it full; the default is
    /// [`EvictionPolicy::NoEviction`]. Only on an engine that is empty.
    ///
    /// With a policy that evicts, a write that needs room gets it by
    /// removing keys that are used little; see [`evict_step`] for the part
    /// of the caller. On an engine without a
    /// [memory limit](Engine::with_memory_limit) that only happens at what
    /// an item reference can address.
    ///
    /// Not for a shard whose contents have to be the same as those of other
    /// copies ([*Replicated apply*](crate#replicated-apply)): what is
    /// evicted depends on the reads and on the timing.
    ///
    /// ```
    /// use shardcoredb_storage::{Engine, EvictionPolicy, SetOptions, ShardStore};
    ///
    /// let mut shard = Engine::with_memory_limit(8 << 20);
    /// shard.set_eviction(EvictionPolicy::AllKeysClock);
    /// for i in 0..500u32 {
    ///     shard.set_evicting(&i.to_le_bytes(), &[0; 50_000], SetOptions::new(), 0).unwrap();
    /// }
    /// assert!(shard.eviction_stats().evicted_keys > 0);
    /// assert_eq!(shard.len() as u64, 500 - shard.eviction_stats().evicted_keys);
    /// ```
    ///
    /// # Panics
    ///
    /// If the engine holds a key.
    ///
    /// [`evict_step`]: Engine::evict_step
    pub fn set_eviction(&mut self, policy: EvictionPolicy) {
        self.log.set_evicts(match policy {
            EvictionPolicy::NoEviction => Evicts::Nothing,
            EvictionPolicy::AllKeysClock => Evicts::All,
            EvictionPolicy::VolatileClock => Evicts::Volatile,
        });
        self.eviction.policy = policy;
        self.eviction.on = policy.evicts();
    }

    /// Switches eviction off for good, whatever the engine holds: from here
    /// on nothing is evicted, by no call.
    pub fn disable_eviction(&mut self) {
        self.log.stop_evicting();
        self.eviction = Eviction {
            stats: self.eviction.stats,
            ..Eviction::default()
        };
    }

    /// `true` if the engine has a policy that evicts.
    #[inline]
    pub fn evicts(&self) -> bool {
        self.eviction.on
    }

    /// The policy given with [`set_eviction`](Self::set_eviction).
    #[cfg(test)]
    pub(crate) fn eviction_policy(&self) -> EvictionPolicy {
        self.eviction.policy
    }

    /// What eviction has done since the engine was created.
    pub fn eviction_stats(&self) -> EvictionStats {
        self.eviction.stats
    }

    /// Bytes of the items that eviction may remove: all strings, or those
    /// with a deadline, or none, as the policy says. Items that are held are
    /// included. [`free_bytes`](Engine::free_bytes) does not count them: it
    /// is what is free without removing a key.
    pub fn evictable_bytes(&self) -> usize {
        self.log.evictable_bytes()
    }

    // ---- Keys that must stay ----

    /// Keeps `key` from being evicted until [`unhold`](Self::unhold) has
    /// been called as often as this. It need not exist. Any number of keys
    /// can be held, and what a walk pays for it, one lookup by hash per
    /// item, does not depend on how many there are. Does nothing on an
    /// engine that does not evict.
    ///
    /// Being held does not keep a key from being deleted, replaced or
    /// expiring. If everything that could be evicted is held, a write that
    /// needs room is refused.
    pub fn hold(&mut self, key: &[u8]) {
        if self.eviction.on {
            self.eviction.hold(hash_key(key));
        }
    }

    /// Takes back one [`hold`](Self::hold) of `key`.
    pub fn unhold(&mut self, key: &[u8]) {
        if self.eviction.on {
            self.eviction.unhold(hash_key(key));
        }
    }

    /// Begins a batch: writes of which none may be undone by the eviction
    /// for a later one. Until [`end_batch`](Self::end_batch), every key that
    /// is written is held. `items` are the keys and the lengths of the
    /// values, which are written without a deadline.
    ///
    /// # Errors
    ///
    /// [`StoreError::OutOfMemory`] if there are several items, they are not
    /// certain to fit when everything else that may go has been evicted, and
    /// they take more than what they replace: then the batch has not begun,
    /// and nothing has been evicted for it. A batch that takes no more than
    /// what it replaces begins in any case, and can find no room for one of
    /// its items, which is up to the `set`. On an engine that does not evict
    /// this does nothing and does not fail.
    pub fn begin_batch<'k>(
        &mut self,
        items: impl Iterator<Item = (&'k [u8], usize)> + Clone,
    ) -> Result<(), StoreError> {
        if !self.eviction.on {
            return Ok(());
        }
        let (mut count, mut batch) = (0, Bytes::default());
        for (key, value) in items.clone() {
            count += 1;
            // Not the lengths: they have not been checked yet.
            let size = crate::item::item_size(0, 0, false)
                .saturating_add(key.len())
                .saturating_add(value);
            self.add_size(&mut batch, size);
        }
        if count > 1 && !self.could_hold_batch(batch, items) {
            return Err(StoreError::OutOfMemory);
        }
        self.eviction.in_batch = true;
        Ok(())
    }

    /// Adds an item of `size` bytes to `sum`.
    fn add_size(&self, sum: &mut Bytes, size: usize) {
        let sum = if self.log.is_large(size) {
            &mut sum.large
        } else {
            &mut sum.log
        };
        *sum = sum.saturating_add(size);
    }

    /// See [`begin_batch`](Self::begin_batch). The keys are only looked up if
    /// the batch is not certain to fit next to what they hold.
    fn could_hold_batch<'k>(
        &self,
        batch: Bytes,
        items: impl Iterator<Item = (&'k [u8], usize)>,
    ) -> bool {
        let held = if self.held_may_matter(batch.total()) {
            self.size_of_held()
        } else {
            Bytes::default()
        };
        if self.log.could_hold(batch, held, Bytes::default()) {
            return true;
        }
        let mut hashes: Vec<u64> = items.map(|(key, _)| hash_key(key)).collect();
        hashes.sort_unstable();
        hashes.dedup();
        // What the batch replaces: everything, and what would stay.
        let (mut old, mut lasting) = (0, Bytes::default());
        for hash in hashes {
            let Some((size, evictable)) = self.size_by_hash(hash) else {
                continue;
            };
            old += size;
            if !evictable {
                self.add_size(&mut lasting, size);
            }
        }
        batch.total() <= old || self.log.could_hold(batch, held, lasting)
    }

    /// Ends the batch begun last, if there is one: its keys are no longer
    /// held.
    pub fn end_batch(&mut self) {
        self.eviction.in_batch = false;
        let mut batch = std::mem::take(&mut self.eviction.batch);
        for hash in batch.drain(..) {
            self.eviction.unhold(hash);
        }
        batch.shrink_to(KEPT_ENTRIES);
        self.eviction.batch = batch;
    }

    // ---- The part of the writes and reads ----

    /// Called at the start of a `set`, or of a write to a collection, on an
    /// engine that evicts, before the key is looked up: the walk can move or
    /// remove any other item.
    #[inline(never)]
    pub(crate) fn before_set(
        &mut self,
        hash: u64,
        key: usize,
        value: usize,
        options: SetOptions,
        now_ms: u64,
    ) {
        let size = crate::item::item_size(key, value, true);
        let replaces =
            options.condition == SetCondition::Always && options.expiry != SetExpiry::Keep;
        self.log.begin_write();
        self.eviction.writing = hash;
        self.eviction.replaces = replaces && (self.eviction.in_batch || self.log.is_large(size));
        if self.log.short_of_room() {
            self.pace(size, now_ms);
        }
    }

    /// The key has been written. If that was a part of a batch it is held
    /// from here on, and not before: what it held until now may go for what
    /// it gets.
    #[inline]
    pub(super) fn after_set(&mut self, hash: u64) {
        if self.eviction.in_batch {
            self.eviction.hold(hash);
            self.eviction.batch.push(hash);
        }
    }

    /// [`before_set`](Self::before_set) for a `set_expiry`, which may have
    /// to write the item anew.
    #[inline(never)]
    pub(super) fn before_set_expiry(&mut self, hash: u64, key: &[u8], now_ms: u64) {
        self.log.begin_write();
        self.eviction.writing = hash;
        self.eviction.replaces = false;
        if self.log.short_of_room() {
            let size = self.live_item(key, now_ms).map_or(0, |item| item.size());
            self.pace(size, now_ms);
        }
    }

    /// Walks a little, in proportion to what a write of `size` bytes is
    /// going to take.
    fn pace(&mut self, size: usize, now_ms: u64) {
        // Twice what it takes on average: the marks of use come off first.
        let pace = PACE.max(2 * self.log.walk_per_byte());
        let most = MAX_PACE.max(PACE * MAX_ITEM);
        let left = pace.saturating_mul(size.min(MAX_ITEM)).min(most);
        self.walk_ahead(left.max(MIN_PACE), now_ms, false);
    }

    /// Notes a use of the item at `item_ref`.
    #[inline]
    pub(crate) fn note_use(&mut self, item_ref: ItemRef) {
        if self.eviction.on {
            self.log.note_use(item_ref);
        }
    }

    // ---- The walks ----

    /// [`Engine::clean`] of an engine that evicts.
    ///
    /// Garbage comes first, as it costs no key: over the threshold the
    /// cleaner cleans by benefit and cost. Under it, and while the log is
    /// short of room, it evicts instead of cleaning segments for the last
    /// of their garbage.
    pub(super) fn clean_evicting(&mut self, budget: usize, now_ms: u64) -> CleanStep {
        let mut left = budget.max(1);
        let released = self.release_dying(&mut left);
        let mut step = self.walk_ahead(left, now_ms, true);
        step.released_bytes += released;
        step
    }

    /// Walks about `left` bytes ahead of the writes. With `sweeping` it also
    /// looks for segments in which everything has expired.
    fn walk_ahead(&mut self, mut left: usize, now_ms: u64, sweeping: bool) -> CleanStep {
        let mut step = CleanStep::default();
        while left > 0 {
            if self.log.cleaning() {
                if !self.walk_victim(&mut left, now_ms, &mut step) {
                    break;
                }
                continue;
            }
            // A search that is under way has to go on, or to be told that
            // there is nothing left to search for, or the event loop would
            // wait for its end for ever.
            if self.log.wants_cleaning()
                || (sweeping && (self.expiring > 0 || self.log.searching()))
            {
                if self.log.select(now_ms, self.expiring > 0, &mut left) {
                    self.eviction.walk = Walk::Clean;
                    continue;
                }
                if self.log.searching() {
                    break;
                }
                // A search that has just used up the budget must not keep
                // the walk from its turn every time.
                left = left.max(1);
            }
            if !self.log.short_of_room() || self.log.is_barren() {
                break;
            }
            if self.collections.next_dying().is_some() {
                // What a removed collection takes up goes first.
                step.released_bytes += self.release_dying(&mut left);
                continue;
            }
            if !self.find_victim(&mut left, now_ms, Walk::Evict, u64::MAX, &mut step) {
                self.log.set_barren();
                break;
            }
        }
        step.pending = self.clean_pending();
        self.count(&step);
        step
    }

    /// One step towards room for a write that has just failed with
    /// [`StoreError::OutOfMemory`], on an engine that evicts. The caller
    /// starts with a new [`Demand`] for the write and calls this until it
    /// returns [`Room::Made`], then tries the write again, and so on until
    /// the write succeeds or this returns [`Room::Full`].
    ///
    /// A step looks at about 64 KiB of the log. It can copy one record per
    /// item it looks at into the buffer of a snapshot in progress, which the
    /// caller can empty between the steps.
    ///
    /// # The bound
    ///
    /// For an item the log stores, a write walks two segments at most (one
    /// of which it copies in part) unless keys are held: first the segment
    /// a walk has already begun, or the next one, sparing the items that
    /// carry the mark of use; then one more, of which it keeps nothing that
    /// may go. Held keys are copied once each at most. A larger item takes
    /// as many segments, or large items, as it needs, and up to 16 more. With
    /// [`EvictionPolicy::VolatileClock`] what a segment gives is what its
    /// items with a deadline take up, and a write walks as many segments as
    /// it takes to add up to one, but not more than 256 MiB. The same goes
    /// for strings between collections, which stay. A large item
    /// that is expected to take more than that beyond its own size is
    /// refused.
    ///
    /// # When there is none
    ///
    /// [`Room::Full`] comes at once, with nothing evicted,
    ///
    /// - if there would be no room for the item even after everything had
    ///   been evicted that may be. For a large item that is exact. For one
    ///   that the log stores there can be less room in the end than it
    ///   seemed, if all that could go is less than two segments;
    /// - if a large item is expected to take more walking than a write may
    ///   do;
    /// - if the limit has room for the item. Then it was the allocator that
    ///   refused it, and evicting keys for it would have no end.
    ///
    /// What a collection that has been removed still takes up is released
    /// before anything is evicted.
    ///
    /// Otherwise it comes after everything has been looked at once without
    /// sparing anything, or the most a write may look at. It always comes:
    /// held keys do not make this go round in circles.
    pub fn evict_step(&mut self, demand: &mut Demand, now_ms: u64) -> Room {
        if !self.eviction.on {
            return Room::Full;
        }
        let size = self.log.wanted();
        if self.log.has_room_for(size) {
            return Room::Full;
        }
        if self.collections.next_dying().is_some() {
            // What a removed collection takes up is on its way back: that
            // comes before anything that is still in use.
            self.release_dying(&mut { EVICT_STEP });
            return if self.log.has_room_for(size) {
                Room::Made
            } else {
                Room::Working
            };
        }
        if !demand.begun {
            demand.begun = true;
            // A key that the write goes on from stays while there is no room
            // for the new version next to the old one.
            let compact = self.log.is_large(size);
            let mut staying = if compact || self.held_may_matter(size) {
                self.size_of_held()
            } else {
                Bytes::default()
            };
            let writing = self.eviction.writing;
            if !self.eviction.replaces
                && !self.eviction.held.contains_key(&writing)
                && let Some((old, true)) = self.size_by_hash(writing)
            {
                self.add_size(&mut staying, old);
            }
            if !self.log.could_fit(size, staying) || !self.begin_walks(demand, size, compact) {
                return Room::Full;
            }
            self.log.search_afresh();
        }
        if self.eviction.replaces {
            self.eviction.writing = 0;
        }
        self.demand_room(demand, Goal::Item(size), now_ms)
    }

    /// One step towards [`free_bytes`](Engine::free_bytes) of at least
    /// `bytes`, for a caller that has to be certain of the room before it
    /// makes its writes. It is used like [`evict_step`](Self::evict_step):
    /// with a new [`Demand`], until the result is not [`Room::Working`].
    /// [`Room::Made`] says that the bytes are free, which they stay until
    /// something else is written.
    ///
    /// Items that carry the mark of use are spared in as many segments as
    /// the missing bytes fill, up to 16, and one more; after that whatever
    /// may go goes. Nothing is evicted beyond what is missing but for the rest of
    /// the last item.
    ///
    /// [`Room::Full`] comes at once, with nothing evicted, if evicting
    /// everything would not do (very many held keys are only counted if the
    /// answer is likely to depend on them), or if more would have to be
    /// looked at than for a large item. Otherwise it comes when nothing is
    /// left that may be evicted, and always without a policy that evicts.
    pub fn evict_until_free(&mut self, bytes: usize, demand: &mut Demand, now_ms: u64) -> Room {
        let free = self.free_bytes();
        if free >= bytes {
            return Room::Made;
        }
        if !self.eviction.on {
            return Room::Full;
        }
        if self.collections.next_dying().is_some() {
            self.release_dying(&mut { EVICT_STEP });
            return if self.log.free_bytes() >= bytes {
                Room::Made
            } else {
                Room::Working
            };
        }
        if !demand.begun {
            demand.begun = true;
            // No write is under way that the last key written has to stay
            // for.
            self.eviction.writing = 0;
            let most = self.log.free_bytes_at_most();
            if bytes > most
                || (self.held_may_matter(bytes)
                    && self.log.need_of(self.size_of_held()) > most - bytes)
                || !self.begin_walks(demand, bytes - free, true)
            {
                return Room::Full;
            }
        }
        self.demand_room(demand, Goal::Free(bytes), now_ms)
    }

    /// The walks for a demand of `size` bytes begin, unless more would have
    /// to be looked at than one write may.
    fn begin_walks(&mut self, demand: &mut Demand, size: usize, compact: bool) -> bool {
        let segment = self.log.segment_size();
        // What is free already is promised, and a batch has begun: for
        // those there is no such limit.
        let bounded = !self.eviction.in_batch && size > self.free_bytes();
        let most = if bounded {
            (size + MOST_WALKED) / segment
        } else {
            usize::MAX
        };
        demand.compact = compact;
        demand.sparing = 1 + (size / segment).min(MOST_SPARING);
        demand.passed = self.eviction.passed;
        demand.limit = demand.sparing + self.log.closed_segments() + 2;
        if !compact {
            demand.limit = demand.limit.min(most);
        } else if size.saturating_mul(self.log.walk_per_byte()) / segment > most {
            // Once it has begun it goes on to the end: what was evicted for
            // it until then would have gone for nothing.
            return false;
        }
        self.log.turn_afresh();
        self.eviction.vain = 0;
        true
    }

    /// From here on the walks spare nothing. If what stays has to end up in
    /// as few segments as possible, or nothing was found in those that are
    /// closed, they take the segments being filled as well.
    fn spare_no_more(&mut self, demand: &mut Demand, close: bool) {
        demand.sparing = 0;
        if close {
            demand.closed_open = true;
            self.log.close_open_segments();
        }
        // Every segment there is, once.
        demand.until = Some(self.log.opened_so_far());
        let all = demand.walks + self.log.closed_segments() + 1;
        demand.limit = demand.limit.max(demand.walks + 3).min(all);
        self.log.turn_afresh();
        self.eviction.vain = 0;
    }

    fn demand_room(&mut self, demand: &mut Demand, goal: Goal, now_ms: u64) -> Room {
        let mut step = CleanStep::default();
        let room = self.walk_for(demand, goal, now_ms, &mut step);
        self.count(&step);
        match goal {
            // Walks that have only made room in the log have not freed
            // anything in this sense.
            Goal::Free(bytes) if room == Room::Made && self.free_bytes() < bytes => Room::Full,
            _ => room,
        }
    }

    fn walk_for(
        &mut self,
        demand: &mut Demand,
        goal: Goal,
        now_ms: u64,
        step: &mut CleanStep,
    ) -> Room {
        let mut left = EVICT_STEP;
        loop {
            let reached = match goal {
                Goal::Item(size) => self.log.has_room_for(size),
                Goal::Free(bytes) => self.log.free_bytes() >= bytes,
            };
            if reached {
                return Room::Made;
            }
            if left == 0 {
                return Room::Working;
            }
            if self.log.cleaning() {
                let freed = step.segments_freed;
                // For free bytes no item more than that takes is looked at.
                let most = match goal {
                    Goal::Item(_) => left,
                    Goal::Free(bytes) => left.min(bytes - self.log.free_bytes()),
                };
                let mut part = most;
                let went_on = self.walk_victim(&mut part, now_ms, step);
                left -= most - part;
                if step.segments_freed > freed {
                    demand.walks += 1;
                    // Past the limit it is a walk that the write has begun
                    // when it was tried again. Everything has been looked
                    // at by then, and the next attempt would begin another.
                    demand.released |= demand.walks <= demand.limit;
                }
                if went_on {
                    continue;
                }
                // There is no memory to copy to.
                return demand.give_up();
            }
            let passed = (self.eviction.passed - demand.passed) / self.log.segment_size();
            let spare = demand.walks + passed < demand.sparing;
            if !spare && demand.until.is_none() {
                self.spare_no_more(demand, demand.compact);
            }
            // Garbage counts as free already.
            if spare && matches!(goal, Goal::Item(_)) && self.log.wants_cleaning() {
                if self.log.select(now_ms, self.expiring > 0, &mut left) {
                    self.eviction.walk = Walk::Clean;
                    continue;
                }
                if self.log.searching() {
                    continue;
                }
                left = left.max(1);
            }
            // What a walk that spares nothing has kept has to stay. It is in
            // segments opened since, and to walk those as well would keep
            // the clock from the others for as long as it is their turn.
            let (walk, until) = match demand.until {
                None => (Walk::Evict, u64::MAX),
                Some(until) => (Walk::Force, until),
            };
            if demand.walks < demand.limit && self.find_victim(&mut left, now_ms, walk, until, step)
            {
                continue;
            }
            if !demand.closed_open {
                // What is left is in the segments being filled, or carries
                // the mark of use.
                self.spare_no_more(demand, true);
                continue;
            }
            return demand.give_up();
        }
    }

    /// Finds something for a walk to go on with, when no segment is being
    /// cleaned: visits one large item if their turn has come, or makes the
    /// next segment the victim. `false` if there is nothing (more) to evict.
    /// `true` with `left` at 0 can mean that the search goes on.
    fn find_victim(
        &mut self,
        left: &mut usize,
        now_ms: u64,
        walk: Walk,
        until: u64,
        step: &mut CleanStep,
    ) -> bool {
        // Two rounds take off every mark and find every item without one.
        // More, all in vain, means that what is left is held (or used again
        // faster than the walk comes round).
        if self.eviction.vain > 2 * (self.log.closed_segments() + 1) {
            self.eviction.vain = 0;
            return false;
        }
        if self.eviction.credit > 0 && self.log.large_item_bytes() > 0 {
            self.visit_large(left, now_ms, walk, step);
            return true;
        }
        self.eviction.credit = 0;
        if self.log.take_oldest(left, until) {
            self.eviction.walk = walk;
            self.eviction.vain += 1;
            return true;
        }
        if *left == 0 {
            return true;
        }
        // No segment is worth a walk. If there are large items, the clock
        // has only them: one round.
        if self.log.large_item_bytes() > 0 {
            self.eviction.credit = self.log.large_item_bytes();
            self.eviction.vain += self.log.closed_segments() + 1;
            return true;
        }
        false
    }

    /// Walks the segment being cleaned until about `left` bytes have been
    /// looked at, and releases it when it is through. `false` if the walk
    /// cannot go on because there is no memory to copy to; the segment is
    /// given up then.
    fn walk_victim(&mut self, left: &mut usize, now_ms: u64, step: &mut CleanStep) -> bool {
        // The hashes of the next entries, whose places in the index are on
        // their way into the cache. Moving an entry out does not change the
        // segment, so they stay what they are.
        let mut hashes = [0; AHEAD];
        let (mut next, mut known) = (0, 0);
        while *left > 0 {
            let Some(entry) = self.log.victim_entry() else {
                break;
            };
            if next == known {
                next = 0;
                known = 0;
                let (mut ahead, mut cost) = (Some(entry), 0);
                while let Some(entry) = ahead
                    && known < AHEAD
                    && cost < *left
                {
                    let item = Item::parse(self.log.bytes(entry));
                    hashes[known] = hash_key(item.key());
                    self.index.prefetch(hashes[known]);
                    known += 1;
                    cost += item.size().max(CLEAN_ENTRY_COST);
                    ahead = self.log.entry_after(entry, item.size());
                }
            }
            let hash = hashes[next];
            next += 1;
            let item = Item::parse(self.log.bytes(entry));
            let size = item.size();
            if item.tag() == Tag::CHUNK {
                // No key of the index: its collection says whether it lives.
                if !self.clean_chunk(entry, step) {
                    self.log.stall();
                    self.log.set_barren();
                    return false;
                }
                self.log.victim_advance(size);
                *left = left.saturating_sub(size.max(CLEAN_ENTRY_COST));
                continue;
            }
            let deadline_ms = item.deadline_ms();
            let mut fate = self.fate(&item, hash);
            // The entry is live if the index points at it, and only then.
            if let Some(pos) = self.index.find(hash, |candidate| candidate == entry) {
                if deadline_ms.is_some_and(|d| is_expired(d, now_ms)) {
                    self.remove(pos, entry);
                    step.expired += 1;
                } else {
                    if fate != Fate::Evict {
                        match self.log.relocate(entry, size, deadline_ms) {
                            Ok(copy) => {
                                if fate == Fate::Spare {
                                    self.log.clear_use(copy);
                                }
                                self.index.set_item(pos, copy);
                                self.log.free(entry, size);
                                step.relocated += 1;
                                step.relocated_bytes += size;
                            }
                            // The allocator has no memory for a survivor
                            // segment. An item that may go goes.
                            Err(_) if fate == Fate::Spare => fate = Fate::Evict,
                            Err(_) => {
                                self.log.stall();
                                self.log.set_barren();
                                return false;
                            }
                        }
                    }
                    if fate == Fate::Evict {
                        self.evict(pos, entry);
                        step.evicted += 1;
                    }
                }
            }
            self.log.victim_advance(size);
            *left = left.saturating_sub(size.max(CLEAN_ENTRY_COST));
        }
        if self.log.finish_victim() {
            step.segments_freed += 1;
            // The hand over the large items turns as fast as the one over
            // the log: a round of the one is a round of the other.
            let round = self.log.closed_segments().max(1);
            self.eviction.credit += self.log.large_item_bytes().div_ceil(round);
        }
        true
    }

    /// What the walk does with `item`, if it is live and has not expired.
    ///
    /// This is the one place that decides about a key. Collections stay: to
    /// evict one, its bytes would have to be known here and count as freed
    /// before its chunks are.
    #[inline]
    fn fate(&self, item: &Item<'_>, hash: u64) -> Fate {
        let eviction = &self.eviction;
        if eviction.walk == Walk::Clean
            || item.tag() != Tag::STRING
            || (eviction.policy == EvictionPolicy::VolatileClock && item.deadline_ms().is_none())
            || eviction.is_held(hash)
        {
            Fate::Keep
        } else if item.used() && eviction.walk == Walk::Evict {
            Fate::Spare
        } else {
            Fate::Evict
        }
    }

    /// Moves the hand over the table of large items by one entry, and
    /// decides about the item there as a walk does about an entry of the
    /// log. Nothing is copied, except an item that goes into the buffer of a
    /// snapshot in progress: one that goes costs its size.
    fn visit_large(&mut self, left: &mut usize, now_ms: u64, walk: Walk, step: &mut CleanStep) {
        *left = left.saturating_sub(CLEAN_ENTRY_COST);
        if self.eviction.hand >= self.log.large_slots() {
            self.eviction.hand = 0;
        }
        let slot = self.eviction.hand;
        self.eviction.hand += 1;
        let Some(entry) = self.log.large_item(slot) else {
            return;
        };
        let item = Item::parse(self.log.bytes(entry));
        let hash = hash_key(item.key());
        self.eviction.credit = self.eviction.credit.saturating_sub(item.size());
        self.eviction.passed += item.size();
        self.eviction.walk = walk;
        if item.tag() == Tag::CHUNK {
            // No key of the index, and not evicted.
            return;
        }
        let expired = item.deadline_ms().is_some_and(|d| is_expired(d, now_ms));
        let fate = self.fate(&item, hash);
        if fate == Fate::Spare && !expired {
            self.log.clear_use(entry);
        } else if fate == Fate::Evict || expired {
            *left = left.saturating_sub(item.size());
            let pos = self
                .index
                .find(hash, |candidate| candidate == entry)
                .expect("a large item that no key points at");
            if expired {
                self.remove(pos, entry);
                step.expired += 1;
            } else {
                self.evict(pos, entry);
                step.evicted += 1;
            }
        }
    }

    /// Removes a key for good: like an expired one, it is serialized first
    /// if a snapshot in progress still needs it.
    fn evict(&mut self, pos: crate::index::Pos, entry: ItemRef) {
        let item = Item::parse(self.log.bytes(entry));
        let stats = &mut self.eviction.stats;
        stats.evicted_keys += 1;
        stats.evicted_bytes += item.size() as u64;
        stats.evicted_used_keys += u64::from(item.used());
        self.eviction.vain = 0;
        self.remove(pos, entry);
    }

    /// `false` if so many keys are held that looking them up costs more than
    /// the room for `bytes` bytes, and these are not so many that the held
    /// keys are likely to be in their way.
    fn held_may_matter(&self, bytes: usize) -> bool {
        let held = self.eviction.held.len();
        held <= bytes / CLEAN_ENTRY_COST + KEPT_ENTRIES || bytes > self.log.usable() / 2
    }

    /// The sizes of the items of the held keys, as far as they could be
    /// evicted if they were not held.
    fn size_of_held(&self) -> Bytes {
        let mut sum = Bytes::default();
        for &hash in self.eviction.held.keys() {
            if let Some((size, true)) = self.size_by_hash(hash) {
                self.add_size(&mut sum, size);
            }
        }
        sum
    }

    /// The size of the item of the key with this hash, and whether the
    /// policy lets it be evicted.
    fn size_by_hash(&self, hash: u64) -> Option<(usize, bool)> {
        let log = &self.log;
        let pos = self.index.find(hash, |item| {
            hash_key(Item::parse(log.bytes(item)).key()) == hash
        })?;
        let item = Item::parse(log.bytes(self.index.item(pos)));
        let evictable = item.tag() == Tag::STRING
            && (self.eviction.policy != EvictionPolicy::VolatileClock
                || item.deadline_ms().is_some());
        Some((item.size(), evictable))
    }

    fn count(&mut self, step: &CleanStep) {
        self.cleaned.segments += step.segments_freed as u64;
        self.cleaned.copied_items += step.relocated as u64;
        self.cleaned.copied_bytes += step.relocated_bytes as u64;
        self.cleaned.expired_keys += step.expired as u64;
    }

    /// [`set`](ShardStore::set) that makes room by eviction, here and now,
    /// for as long as [`evict_step`](Self::evict_step) finds something to
    /// evict: for a caller that has no buffer of a snapshot to look after.
    ///
    /// # Errors
    ///
    /// Those of `set`.
    pub fn set_evicting(
        &mut self,
        key: &[u8],
        value: &[u8],
        options: SetOptions,
        now_ms: u64,
    ) -> Result<SetOutcome, StoreError> {
        let mut demand = Demand::default();
        loop {
            match self.set(key, value, options, now_ms) {
                Err(StoreError::OutOfMemory) => loop {
                    match self.evict_step(&mut demand, now_ms) {
                        Room::Made => break,
                        Room::Working => {}
                        Room::Full => return Err(StoreError::OutOfMemory),
                    }
                },
                result => return result,
            }
        }
    }
}

impl Demand {
    /// Everything has been looked at. If a segment has been released since
    /// the last attempt, the write may find room in what the walks have left
    /// of a survivor segment, though not a segment of its own.
    fn give_up(&mut self) -> Room {
        if std::mem::take(&mut self.released) {
            Room::Made
        } else {
            Room::Full
        }
    }
}

impl Eviction {
    fn hold(&mut self, hash: u64) {
        *self.held.entry(hash).or_insert(0) += 1;
    }

    fn unhold(&mut self, hash: u64) {
        let std::collections::hash_map::Entry::Occupied(mut held) = self.held.entry(hash) else {
            debug_assert!(false, "a key is let go that is not held");
            return;
        };
        *held.get_mut() -= 1;
        if *held.get() == 0 {
            held.remove();
            // A command on very many keys must not leave its table behind.
            let kept = (4 * self.held.len()).max(KEPT_ENTRIES);
            if self.held.capacity() > 4 * kept {
                self.held.shrink_to(kept);
            }
        }
    }

    /// Bytes of what is kept on the heap. The size of an entry of the table
    /// of held keys is an estimate.
    pub(super) fn memory_bytes(&self) -> usize {
        self.held.capacity() * (size_of::<(u64, u32)>() + 1)
            + self.batch.capacity() * size_of::<u64>()
    }

    #[inline]
    fn is_held(&self, hash: u64) -> bool {
        hash == self.writing || (!self.held.is_empty() && self.held.contains_key(&hash))
    }
}

#[cfg(test)]
impl Engine {
    /// What [`free_bytes`](Engine::free_bytes) can be made at most.
    pub(crate) fn log_free_bytes_at_most(&self) -> usize {
        self.log.free_bytes_at_most()
    }

    /// Bytes of the live items that no policy lets go.
    pub(crate) fn log_lasting_bytes(&self) -> usize {
        self.log.lasting_bytes()
    }

    /// Bytes the log takes of the limit.
    pub(crate) fn log_taken(&self) -> usize {
        self.log.taken()
    }

    /// Bytes of the table of held keys and the list of the batch.
    pub(crate) fn held_bytes(&self) -> usize {
        self.eviction.memory_bytes()
    }

    /// Number of keys held.
    pub(crate) fn held_keys(&self) -> usize {
        self.eviction.held.len()
    }

    /// `true` if the item of `key` carries the mark of use.
    pub(crate) fn is_marked(&self, key: &[u8], now_ms: u64) -> bool {
        self.live_item(key, now_ms).is_some_and(|item| item.used())
    }
}
