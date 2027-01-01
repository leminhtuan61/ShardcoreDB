//! [`Engine`]: the log-and-segments implementation of [`ShardStore`].

pub(crate) mod evict;
mod watch;

use xxhash_rust::xxh3::xxh3_64;

use crate::collection::{self, Collections, Kind, Owner, Work, parse_chunk_key};
use crate::index::{Cursor, Index, IndexConfig, Pos};
use crate::item::{self, Item, Tag};
use crate::log::{ALLOC_OVERHEAD, DEFAULT_SEGMENT_SIZE, ItemRef, Log, LogStats, Target};
use crate::snapshot::{encode_packed, encode_part, encode_record, encode_split};
use crate::{
    ApplyError, KeyExpiry, SetCondition, SetExpiry, SetOptions, SetOutcome, ShardStore, StoreError,
    Sweep, check_lengths, is_expired,
};

/// A scratch buffer larger than this is not kept between operations.
const MAX_SCRATCH: usize = 64 * 1024;

/// What looking at one log entry costs the cleaner at least, in the bytes of
/// its budget: the work per entry (hashing the key, probing the index) does
/// not shrink with the entry.
const CLEAN_ENTRY_COST: usize = 64;

/// Bytes of the chunks of a split collection that count for one slot of the
/// budget of a snapshot step: what a slot of the index stands for, about.
const SNAPSHOT_SLOT_BYTES: usize = 64;

/// The least a snapshot step that has come to the split collections does, in
/// slots: as much as a segment of the index, which is never divided.
const SNAPSHOT_CHUNK_SLOTS: usize = 4096;

/// Bytes of the log one cleaner step looks at when an
/// [`apply_set`](Engine::apply_set) or
/// [`apply_set_expiry`](Engine::apply_set_expiry) has found the log full.
const APPLY_ROOM_STEP: usize = 64 * 1024;

/// The storage engine of one shard.
///
/// Items live in an append-only log; a segmented hash index maps keys to
/// them. See the [crate documentation](crate#the-engine) for the
/// design and the memory cost per key.
///
/// ```
/// use shardcoredb_storage::{Engine, SetOptions, SetOutcome, ShardStore};
///
/// let mut shard = Engine::new();
/// assert_eq!(shard.set(b"k", b"v", SetOptions::new(), 0), Ok(SetOutcome::Stored));
/// assert_eq!(shard.get(b"k", 0), Some(&b"v"[..]));
/// ```
pub struct Engine {
    pub(crate) index: Index,
    pub(crate) log: Log,
    /// Where the next [`ShardStore::sweep`] continues.
    cursor: Cursor,
    /// Number of stored keys that have a deadline. While it is zero there is
    /// nothing for a sweep to find.
    pub(crate) expiring: usize,
    /// The split collections: what is outside the log about them.
    pub(crate) collections: Collections,
    /// Buffers of the operations on collections.
    pub(crate) work: Work,
    /// Set while collections are being loaded; see [`Engine::load`].
    /// Holds a copy of a value while its item is rewritten.
    scratch: Vec<u8>,
    /// The snapshot being taken, if any.
    pub(crate) snapshot: Option<Box<Snapshot>>,
    /// Number of the last snapshot; segments carry the number of the last
    /// one that walked them, and items the number of the one during which
    /// they were last written.
    epoch: u16,
    /// The keys that are watched, if there are any; see
    /// [`watch`](Engine::watch).
    watched: Option<Box<watch::Watched>>,
    /// What the cleaner has done since the engine was created.
    cleaned: CleanerStats,
    /// What eviction keeps, switched off unless
    /// [`set_eviction`](Engine::set_eviction) says otherwise.
    eviction: evict::Eviction,
}

/// A snapshot in progress; see [`Engine::snapshot_begin`].
pub(crate) struct Snapshot {
    /// A segment whose epoch equals this has been serialized.
    pub(crate) epoch: u16,
    /// The moment the snapshot shows. Keys expired by then are left out.
    start_ms: u64,
    /// The walk has dealt with every segment below this one.
    next: u32,
    /// The walk through the chunks of split collections, which follows the
    /// one through the index: the collection and the chunk it is at. The
    /// collections from `end` on are younger than the snapshot.
    collection: u32,
    chunk: usize,
    end: u32,
    /// Records serialized and not yet taken by the caller.
    pub(crate) buffer: Vec<u8>,
    /// Records serialized so far.
    pub(crate) records: u64,
    /// Of those, the parts of split collections.
    pub(crate) parts: u64,
    /// Of the records, those written ahead of a change.
    pub(crate) copied: u64,
}

impl Snapshot {
    /// Whether the snapshot still needs a chunk of a collection: the record
    /// of its key is part of it, and the chunk has neither been serialized
    /// nor written since the snapshot began.
    pub(crate) fn needs_chunk(
        &self,
        collection: &collection::Collection,
        chunk: &Item<'_>,
    ) -> bool {
        collection.recorded == self.epoch && chunk.version() != u32::from(self.epoch)
    }
}

/// What one [`Engine::clean`] call did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CleanStep {
    /// Live items copied out of the segment being cleaned.
    pub relocated: usize,
    /// Bytes of those items.
    pub relocated_bytes: usize,
    /// Expired keys the cleaner came across and removed instead of copying.
    pub expired: usize,
    /// Keys evicted; 0 without a policy that evicts
    /// ([`Engine::set_eviction`]).
    pub evicted: usize,
    /// Segments emptied and released.
    pub segments_freed: usize,
    /// Bytes of the memory limit given back by releasing the items of
    /// collections that were removed: whole segments, and blocks of large
    /// items.
    pub released_bytes: usize,
    /// The cleaner has more to do right away: call again soon.
    pub pending: bool,
}

impl CleanStep {
    /// Whether the step has given back memory that a write can use, so that
    /// one that was refused is worth trying again.
    pub fn made_room(&self) -> bool {
        self.segments_freed > 0 || self.released_bytes > 0
    }
}

/// What the cleaner of an [`Engine`] has done since the engine was created;
/// see [`Engine::cleaner_stats`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CleanerStats {
    /// Segments the cleaner has emptied and released. A segment that is
    /// released because its last live item was deleted, replaced or swept
    /// is not counted: that takes no cleaning.
    pub segments: u64,
    /// Live items the cleaner has copied to a survivor segment, and their
    /// bytes. The bytes are what cleaning has cost.
    pub copied_items: u64,
    /// See [`copied_items`](Self::copied_items).
    pub copied_bytes: u64,
    /// Expired keys the cleaner has removed instead of copying them.
    pub expired_keys: u64,
}

/// What one [`Engine::snapshot_step`] left to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotProgress {
    /// Some segments have not been serialized yet.
    Walking,
    /// Every key of the snapshot has been serialized. What the caller has
    /// not taken yet is in the buffer.
    Complete,
}

/// Where the memory of an [`Engine`] goes, in bytes.
///
/// The figures are computed from the engine's own data structures: what it
/// has reserved from the allocator, plus an estimate of 16 bytes of allocator
/// bookkeeping per heap block. They do not depend on the process or the
/// operating system.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoryUsage {
    /// The segments of the log (all of them, with their dead and unused
    /// bytes, and the spare one) and the segment table.
    pub log: usize,
    /// Items too large for the log, which are allocated individually.
    pub large: usize,
    /// The hash index: directory and segments.
    pub index: usize,
    /// What is kept outside the log about collections too large for one
    /// item: a record of each and the table of its chunks.
    pub collections: usize,
    /// The buffer of a snapshot in progress: records serialized and not yet
    /// taken with [`Engine::snapshot_swap_buffer`]. Zero when no snapshot
    /// is being taken.
    pub snapshot: usize,
}

impl MemoryUsage {
    /// Sum of all parts.
    pub const fn total(&self) -> usize {
        self.log + self.large + self.index + self.collections + self.snapshot
    }
}

/// Construction parameters; only tests use anything but the default.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Config {
    /// Bytes of one log segment; a power of two.
    pub(crate) segment_size: usize,
    /// What the items may take up at a time, in segments. The default is
    /// what an item reference can address.
    pub(crate) max_segments: usize,
    pub(crate) index: IndexConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            segment_size: DEFAULT_SEGMENT_SIZE,
            max_segments: usize::MAX,
            index: IndexConfig::default(),
        }
    }
}

impl Default for Engine {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Engine")
            .field("len", &self.len())
            .field("memory", &self.memory_usage())
            .finish()
    }
}

#[inline]
pub(crate) fn hash_key(key: &[u8]) -> u64 {
    xxh3_64(key)
}

impl Engine {
    /// Creates an empty engine. It takes under 2 KiB; log segments are only
    /// reserved by the first write.
    pub fn new() -> Self {
        Self::with_config(Config::default())
    }

    /// Creates an empty engine whose items may take up at most
    /// `max_bytes`: the segments of the log, with their dead and unused
    /// bytes, and the items too large for the log, together. A write that
    /// would exceed it fails with [`StoreError::OutOfMemory`].
    ///
    /// The limit is rounded down to whole segments (1 MiB) and is at least
    /// [`MIN_MEMORY_LIMIT`](Self::MIN_MEMORY_LIMIT). One segment of it is
    /// kept for the cleaner, so writes are refused one segment earlier. The
    /// index is not counted: it takes about 12 bytes per key on top.
    pub fn with_memory_limit(max_bytes: usize) -> Self {
        Self::with_config(Config {
            max_segments: (max_bytes.max(Self::MIN_MEMORY_LIMIT)) / DEFAULT_SEGMENT_SIZE,
            ..Config::default()
        })
    }

    /// The smallest limit [`with_memory_limit`](Self::with_memory_limit)
    /// applies: four segments, which are the two the log fills, one being
    /// cleaned and the one kept for the cleaner.
    pub const MIN_MEMORY_LIMIT: usize = 4 * DEFAULT_SEGMENT_SIZE;

    pub(crate) fn with_config(config: Config) -> Self {
        Self {
            index: Index::new(config.index),
            log: Log::new(config.segment_size, config.max_segments),
            cursor: Cursor::default(),
            expiring: 0,
            collections: Collections::new(),
            work: Work::default(),
            scratch: Vec::new(),
            snapshot: None,
            epoch: 0,
            watched: None,
            cleaned: CleanerStats::default(),
            eviction: evict::Eviction::default(),
        }
    }

    /// What the cleaner has done since the engine was created.
    pub fn cleaner_stats(&self) -> CleanerStats {
        self.cleaned
    }

    /// Current memory footprint of the engine.
    pub fn memory_usage(&self) -> MemoryUsage {
        MemoryUsage {
            log: self.log.segment_bytes(),
            large: self.log.large_bytes(),
            index: self.index.memory_bytes()
                + size_of::<Self>()
                + self.scratch.capacity()
                + self.eviction.memory_bytes()
                + self.watched_bytes()
                + self.work.memory_bytes(),
            collections: self.collections.memory_bytes(),
            snapshot: self.snapshot.as_ref().map_or(0, |snapshot| {
                size_of::<Snapshot>() + snapshot.buffer.capacity() + 2 * ALLOC_OVERHEAD
            }),
        }
    }

    /// Live and dead bytes of the log, and the segments it holds.
    ///
    /// [`memory_usage`](Self::memory_usage) says how much memory the log
    /// holds; this says how much of it is in use. The difference between the
    /// two is what the cleaner has yet to give back, plus the unused part of
    /// the open segments.
    pub fn log_stats(&self) -> LogStats {
        self.log.stats()
    }

    /// One step of the log cleaner: reclaims the memory of deleted,
    /// replaced and expired items by copying what is still live out of a
    /// segment and releasing the segment.
    ///
    /// A step looks at about `budget` bytes of log entries (an entry counts
    /// for at least 64) and remembers where to continue, so one call does a
    /// bounded amount of work whatever the size of the store. It may exceed
    /// the budget by one item. Call it regularly, like
    /// [`sweep`](ShardStore::sweep); [`CleanStep::pending`] and
    /// [`clean_pending`](Self::clean_pending) tell whether there is work
    /// left that is worth doing now.
    ///
    /// # What it does
    ///
    /// * **When.** The cleaner picks a segment when the dead bytes in
    ///   closed segments exceed a fifth of the memory the log holds, and at
    ///   least one segment's worth; below that it leaves the log alone,
    ///   because a segment only gets cheaper to clean as more of it dies.
    ///   It also runs, whatever the amount of garbage, when the log cannot
    ///   open another segment or has refused a write since it last took
    ///   one: a caller that gets [`StoreError::OutOfMemory`] can run the
    ///   cleaner until a segment is released and try again, for as long as
    ///   [`room_pending`](Self::room_pending) holds.
    /// * **Which segment.** The closed segment with the highest
    ///   `(1 - u) * age / u`, where `u` is its live fraction and `age` the
    ///   number of segments opened since it was: the cost-benefit policy of
    ///   RAMCloud. A segment in which every item has expired at `now_ms`
    ///   (each segment keeps the latest deadline written to it) goes first,
    ///   whatever the amount of garbage: nothing has to be copied.
    /// * **How.** The segment is walked entry by entry. An entry is live if
    ///   the index points at it. A live entry is copied to the *survivor
    ///   segment*, which is separate from the head of the log that new
    ///   writes go to, and its index slot is pointed at the copy; a live
    ///   entry whose deadline has passed is removed like the expiry sweep
    ///   would. When the walk is through, the segment's memory is released.
    ///
    /// # Memory while it runs
    ///
    /// The live entries of one segment exist twice at most, for the
    /// duration of that segment's cleaning: once it is released, the copy
    /// is all there is. So the cleaner needs at most one segment more than
    /// the log held when it started, and the log keeps the last segment it
    /// may ever hold for exactly this.
    ///
    /// # Snapshots
    ///
    /// Moving an entry changes neither its key, nor its value, nor its
    /// version, so a snapshot in progress does not notice. Removing an
    /// expired key is a change like any other: the snapshot copies the key
    /// first if it still needs it, which adds at most one record per entry
    /// the step looks at.
    ///
    /// # Eviction
    ///
    /// On an engine that evicts ([`set_eviction`](Self::set_eviction)) the
    /// step also evicts keys while the log could not open another segment,
    /// instead of cleaning segments below the threshold.
    ///
    /// # Collections that were removed
    ///
    /// Removing a key whose collection is in many items leaves them to the
    /// cleaner: a step first releases such items, each for the price of an
    /// entry, and looks at the log with what is left of the budget.
    pub fn clean(&mut self, budget: usize, now_ms: u64) -> CleanStep {
        if self.eviction.on {
            return self.clean_evicting(budget, now_ms);
        }
        let mut step = CleanStep::default();
        let mut left = budget.max(1);
        step.released_bytes = self.release_dying(&mut left);
        'step: while left > 0 {
            if !self.log.cleaning() && !self.log.select(now_ms, self.expiring > 0, &mut left) {
                break;
            }
            while left > 0 {
                let Some(entry) = self.log.victim_entry() else {
                    break;
                };
                let item = Item::parse(self.log.bytes(entry));
                let size = item.size();
                if item.tag() == Tag::CHUNK {
                    if !self.clean_chunk(entry, &mut step) {
                        self.log.stall();
                        break 'step;
                    }
                    self.log.victim_advance(size);
                    left = left.saturating_sub(size.max(CLEAN_ENTRY_COST));
                    continue;
                }
                let deadline_ms = item.deadline_ms();
                let hash = hash_key(item.key());
                // The entry is live if the index points at it, and only then.
                if let Some(pos) = self.index.find(hash, |candidate| candidate == entry) {
                    if deadline_ms.is_some_and(|d| is_expired(d, now_ms)) {
                        self.remove(pos, entry);
                        step.expired += 1;
                    } else {
                        let Ok(copy) = self.log.relocate(entry, size, deadline_ms) else {
                            // No memory for a survivor segment: leave the
                            // rest where it is and wait for something to be
                            // freed.
                            self.log.stall();
                            break 'step;
                        };
                        self.index.set_item(pos, copy);
                        self.log.free(entry, size);
                        step.relocated += 1;
                        step.relocated_bytes += size;
                    }
                }
                self.log.victim_advance(size);
                left = left.saturating_sub(size.max(CLEAN_ENTRY_COST));
            }
            if !self.log.finish_victim() {
                break;
            }
            step.segments_freed += 1;
        }
        step.pending = self.clean_pending();
        self.cleaned.segments += step.segments_freed as u64;
        self.cleaned.copied_items += step.relocated as u64;
        self.cleaned.copied_bytes += step.relocated_bytes as u64;
        self.cleaned.expired_keys += step.expired as u64;
        step
    }

    /// Deals with an entry of the segment being cleaned that is a chunk of a
    /// collection. It is live if the chunk table points at it. Returns
    /// `false`, with nothing changed, if there is no memory to copy it to.
    fn clean_chunk(&mut self, entry: ItemRef, step: &mut CleanStep) -> bool {
        let item = Item::parse(self.log.bytes(entry));
        let size = item.size();
        let (id, chunk) = parse_chunk_key(item.key());
        match self.collections.owner(id, chunk, entry) {
            Owner::Nobody => {}
            Owner::Dying => self.release_chunk(id, chunk),
            Owner::Key => {
                let Ok(copy) = self.log.relocate(entry, size, None) else {
                    return false;
                };
                self.collections.move_chunk(id, chunk, copy);
                self.log.free(entry, size);
                step.relocated += 1;
                step.relocated_bytes += size;
            }
        }
        true
    }

    /// Releases chunks of collections whose key is gone, as many as
    /// `budget` allows, and returns by how much that has lowered what the
    /// log takes of the memory limit.
    fn release_dying(&mut self, budget: &mut usize) -> usize {
        let before = self.log.taken();
        while *budget > 0
            && let Some(id) = self.collections.next_dying()
        {
            match self.collections.get(id).last() {
                None => self.collections.finish_dying(),
                Some(last) => {
                    self.release_chunk(id, last);
                    self.collections.drop_released(id);
                }
            }
            *budget = budget.saturating_sub(CLEAN_ENTRY_COST);
        }
        before - self.log.taken()
    }

    /// Releases a chunk of a dying collection, if that has not been done.
    /// A snapshot in progress gets it first if it still needs it.
    fn release_chunk(&mut self, id: u32, chunk: usize) {
        let collection = self.collections.get(id);
        let Some(item_ref) = collection.chunk(chunk) else {
            return;
        };
        let item = Item::parse(self.log.bytes(item_ref));
        if let Some(snapshot) = &mut self.snapshot
            && snapshot.needs_chunk(collection, &item)
        {
            snapshot.records += 1;
            snapshot.parts += 1;
            snapshot.copied += 1;
            let key = collection.key.as_deref();
            encode_part(
                &mut snapshot.buffer,
                collection.kind,
                key.expect("the key is kept for the snapshot"),
                chunk,
                collection::used(item.value()),
            );
        }
        let size = item.size();
        self.log.free(item_ref, size);
        self.collections.chunk_released(id, chunk, size);
    }

    /// Bytes of the items of collections that have been removed and that
    /// the cleaner has yet to release. They count as live bytes of the log
    /// until then.
    pub fn dying_bytes(&self) -> usize {
        self.collections.dying_bytes()
    }

    /// `true` if the cleaner has work that is worth doing now: it is in the
    /// middle of a segment or of a search for one, or there is enough
    /// garbage to pick one, or a collection that was removed is yet to be
    /// released. Cheap.
    ///
    /// Segments whose items have all expired are found by
    /// [`clean`](Self::clean) when it goes over the segment table, which it
    /// starts to do whenever it is called while keys with a deadline exist;
    /// they do not make this `true` before the search has begun. So call
    /// `clean` from time to time even while this is `false`.
    pub fn clean_pending(&self) -> bool {
        self.log.pending() || self.collections.next_dying().is_some()
    }

    /// `true` if the cleaner can still make room for a write that has just
    /// failed with [`StoreError::OutOfMemory`] at `now_ms`: it has work
    /// ([`clean_pending`](Self::clean_pending)), or a segment of the log
    /// holds nothing but expired items, which [`clean`](Self::clean) drops
    /// when its search comes to it. Looks at every segment of the log if
    /// keys with a deadline exist, so it is for the write that was refused,
    /// not for every write.
    ///
    /// The caller of a refused write runs `clean` while this is `true` and
    /// until a step has released a segment, and then tries the write again;
    /// when this is `false`, the write is refused for good. What is left in
    /// the log then that is not live data:
    ///
    /// * less than one item's worth (the largest the log stores, 4096
    ///   bytes) in every segment: a segment with less is not worth
    ///   cleaning, since moving its live items can lose as much at the end
    ///   of a survivor segment;
    /// * expired items that share their segment with items that have not
    ///   expired, until a read or the sweep removes them;
    /// * if the write was of an item too large for the log: whatever is
    ///   dead or unwritten in the two open segments, which is no room for
    ///   such an item.
    pub fn room_pending(&self, now_ms: u64) -> bool {
        self.clean_pending() || (self.expiring > 0 && self.log.has_expired_segment(now_ms))
    }

    /// Whether there is room now for what the last write that was refused
    /// with [`StoreError::OutOfMemory`] asked for. A write of many items
    /// asks for all of them at once, and prepares all before it asks: while
    /// this is `false` it is better not tried again. It can be `false` for a
    /// write that would just fit.
    pub fn refused_fits(&self) -> bool {
        self.log.has_room_for(self.log.wanted())
    }

    /// Starts a snapshot: a consistent image of every key that is live at
    /// `now_ms`, produced a piece at a time while the engine stays in use.
    ///
    /// # How it works
    ///
    /// The image is a stream of records (see [`snapshot`](crate::snapshot))
    /// that the engine appends to a buffer. Most of it comes from the
    /// *walk*: [`snapshot_step`](Self::snapshot_step) goes through the index
    /// one segment at a time and serializes the keys it finds. Every
    /// segment remembers the number of the last snapshot that walked it.
    ///
    /// The rest comes from the operations. Before any operation changes or
    /// removes a key in a segment that the walk has not reached yet
    /// (writing, overwriting or deleting it, changing its deadline, removing
    /// it because it has expired, on a read, in a sweep or in the cleaner),
    /// the key is serialized as it is, **one record, not the segment**, and
    /// every item written while the snapshot is in progress carries the
    /// snapshot's number in its `version` field. The walk leaves out the
    /// items that carry it: those keys were either serialized just before
    /// their first change, or did not exist when the snapshot began. Moving
    /// an item in the log (the cleaner) or an entry in the index (growth,
    /// shrinking, splits) changes neither, so the walk sees every other key
    /// exactly once, wherever it has moved to. So the stream holds **exactly
    /// the keys that were live at `now_ms`, each once, with the value and
    /// deadline it had at that moment**, whatever happens to them while the
    /// snapshot is under way. A key whose deadline had passed at `now_ms` is
    /// left out.
    ///
    /// A collection too large for one item is a record of its key and one
    /// *part* for each of its items. The rule is the same: before one of
    /// them is changed, moved into another, or released because the key is
    /// gone, it is serialized as it is, after the record of the key. The
    /// walk goes through these items after it has been through the index.
    ///
    /// Nothing is kept on the side for this: the numbers live in the
    /// padding of the segment header and in the reserved field of the item
    /// header.
    ///
    /// # Memory
    ///
    /// The only memory a snapshot needs is the buffer, reported as
    /// [`MemoryUsage::snapshot`]. A walk step adds whole segments until its
    /// budget is used up, and one operation adds at most the record of the
    /// key it changes (a sweep step or a cleaner step: one record per key it
    /// removes). The caller keeps the buffer small by taking its contents
    /// with [`snapshot_swap_buffer`](Self::snapshot_swap_buffer), and by not
    /// calling `snapshot_step` while it holds more than it wants to. What
    /// the operations add then grows with the number of writes, not with
    /// the size of the store: a write load can no longer make the engine
    /// serialize whole segments faster than they can be stored.
    ///
    /// # Protocol
    ///
    /// 1. `snapshot_begin(now_ms)`.
    /// 2. Call `snapshot_step` until it returns
    ///    [`SnapshotProgress::Complete`], taking the buffer whenever it
    ///    suits. Operations on the engine may be freely interleaved.
    /// 3. Take the rest of the buffer, then
    ///    [`snapshot_end`](Self::snapshot_end).
    ///
    /// Calling `snapshot_end` earlier abandons the snapshot.
    ///
    /// Snapshot numbers are 16 bits wide. Once every 65,535 snapshots they
    /// wrap around, and this call then resets the number of every segment
    /// and every item, which visits every key.
    ///
    /// # Panics
    ///
    /// If a snapshot is already in progress.
    pub fn snapshot_begin(&mut self, now_ms: u64) {
        assert!(self.snapshot.is_none(), "a snapshot is already in progress");
        self.epoch = self.epoch.wrapping_add(1);
        if self.epoch == 0 {
            // The numbers have wrapped around: a segment walked or an item
            // written 65536 snapshots ago must not pass for one of this
            // snapshot.
            self.index.reset_epochs(0);
            self.reset_versions();
            self.collections.reset_recorded();
            self.epoch = 1;
        }
        self.snapshot = Some(Box::new(Snapshot {
            epoch: self.epoch,
            start_ms: now_ms,
            next: 0,
            collection: 0,
            chunk: 0,
            end: self.collections.end(),
            buffer: Vec::new(),
            records: 0,
            parts: 0,
            copied: 0,
        }));
    }

    /// Sets the version of every item to 0.
    fn reset_versions(&mut self) {
        let Self {
            index,
            log,
            collections,
            ..
        } = self;
        for item_ref in collections.chunk_items() {
            log.set_version(item_ref, 0);
        }
        for segment in 0..index.segment_count() as u32 {
            for item_ref in index.segment_items(segment) {
                log.set_version(item_ref, 0);
            }
        }
    }

    /// `true` between [`snapshot_begin`](Self::snapshot_begin) and
    /// [`snapshot_end`](Self::snapshot_end).
    pub fn snapshot_active(&self) -> bool {
        self.snapshot.is_some()
    }

    /// Walks segments the snapshot has not walked yet, in index order,
    /// until about `budget` slots have been dealt with, and serializes the
    /// keys in them that the snapshot still needs. At least one segment is
    /// walked per call, and a segment is never split between calls, so a
    /// call can exceed the budget by one segment (4096 slots with the
    /// default configuration). After the index it goes on with the items of
    /// large collections, at least 4096 slots' worth (256 KiB) per call.
    ///
    /// # Panics
    ///
    /// If no snapshot is in progress.
    pub fn snapshot_step(&mut self, budget: usize) -> SnapshotProgress {
        let Self {
            index,
            log,
            snapshot,
            collections,
            ..
        } = self;
        let snapshot = snapshot.as_mut().expect("no snapshot is in progress");
        let mut left = budget.max(1);
        while left > 0 && (snapshot.next as usize) < index.segment_count() {
            let segment = snapshot.next;
            if index.segment_epoch(segment) == snapshot.epoch {
                // Walked earlier, as part of the segment it was split from.
                // Skipping still counts, so that a call is bounded even then.
                left -= 1;
            } else {
                left = left.saturating_sub(index.segment_slots(segment));
                serialize_segment(index, log, collections, snapshot, segment);
            }
            snapshot.next += 1;
        }
        // Segments are only ever added by a split, at the end, and inherit
        // the number of the segment they were split from: a segment split
        // off one that has been walked is skipped, one split off a segment
        // that has not is walked when the walk gets to the end.
        if (snapshot.next as usize) < index.segment_count() {
            return SnapshotProgress::Walking;
        }
        // Every key that the snapshot holds has its record now, so its
        // parts can follow. A split of the index from here on adds only
        // segments that have been walked.
        if snapshot.collection < snapshot.end {
            serialize_chunks(
                index,
                log,
                collections,
                snapshot,
                left.max(SNAPSHOT_CHUNK_SLOTS),
            );
        }
        if snapshot.collection < snapshot.end {
            SnapshotProgress::Walking
        } else {
            SnapshotProgress::Complete
        }
    }

    /// Number of bytes in the snapshot buffer; 0 if no snapshot is in
    /// progress.
    #[inline]
    pub fn snapshot_buffered(&self) -> usize {
        self.snapshot
            .as_ref()
            .map_or(0, |snapshot| snapshot.buffer.len())
    }

    /// Number of records serialized since the snapshot began; 0 if no
    /// snapshot is in progress.
    pub fn snapshot_records(&self) -> u64 {
        self.snapshot
            .as_ref()
            .map_or(0, |snapshot| snapshot.records)
    }

    /// Of [`snapshot_records`](Self::snapshot_records), those that are not
    /// the record of a key but a part of a large collection.
    pub fn snapshot_parts(&self) -> u64 {
        self.snapshot.as_ref().map_or(0, |snapshot| snapshot.parts)
    }

    /// Of [`snapshot_records`](Self::snapshot_records), those that were
    /// serialized ahead of a change rather than by the walk.
    pub fn snapshot_copied(&self) -> u64 {
        self.snapshot.as_ref().map_or(0, |snapshot| snapshot.copied)
    }

    /// Exchanges the snapshot buffer with `buffer`: the caller gets the
    /// records serialized since the last exchange, and the engine goes on
    /// appending to what it was given.
    ///
    /// The buffer always holds whole records. Bytes that are already in the
    /// buffer handed in are left alone and stay in front of the records
    /// appended later, which lets the caller reserve room for a header of
    /// its own; they count towards
    /// [`snapshot_buffered`](Self::snapshot_buffered).
    ///
    /// # Panics
    ///
    /// If no snapshot is in progress.
    pub fn snapshot_swap_buffer(&mut self, buffer: &mut Vec<u8>) {
        let snapshot = self.snapshot.as_mut().expect("no snapshot is in progress");
        std::mem::swap(&mut snapshot.buffer, buffer);
    }

    /// Ends the snapshot and frees its buffer, whether the walk is complete
    /// or not. Does nothing if no snapshot is in progress.
    pub fn snapshot_end(&mut self) {
        self.snapshot = None;
    }

    /// Called before the item at `item_ref`, whose entry is in index
    /// segment `segment`, is changed or removed: serializes it if a snapshot
    /// is in progress and still needs it. See
    /// [`snapshot_begin`](Self::snapshot_begin).
    #[inline]
    pub(crate) fn preserve(&mut self, segment: u32, item_ref: ItemRef) {
        if let Some(snapshot) = &mut self.snapshot
            && self.index.segment_epoch(segment) != snapshot.epoch
        {
            preserve_item(&self.log, &mut self.collections, snapshot, item_ref);
        }
    }

    /// Called after the item at `item_ref` has been written or changed:
    /// marks it as written during the snapshot in progress, if there is
    /// one, so that the walk leaves it out, and notes the change if its key
    /// is watched.
    #[inline]
    pub(crate) fn mark(&mut self, item_ref: ItemRef) {
        self.note_change(item_ref);
        if let Some(snapshot) = &self.snapshot {
            self.log.set_version(item_ref, u32::from(snapshot.epoch));
        }
    }

    /// Removes the entry at `pos` and releases its item. The items of a
    /// split collection are released by the cleaner.
    pub(crate) fn remove(&mut self, pos: Pos, item_ref: ItemRef) {
        self.note_change(item_ref);
        self.preserve(pos.segment(), item_ref);
        let item = Item::parse(self.log.bytes(item_ref));
        if item.tag().is_split() {
            retire(&mut self.collections, self.snapshot.as_deref(), &item);
        }
        let size = item.size();
        self.expiring -= usize::from(item.deadline_ms().is_some());
        self.index.remove(pos);
        self.log.free(item_ref, size);
    }

    /// Writes `key` and `value` over the item at `pos`: in place if the new
    /// item has exactly the size of the old one, at the head of the log
    /// otherwise, which leaves the old entry dead.
    ///
    /// # Errors
    ///
    /// [`StoreError::OutOfMemory`] if the item has to be appended and the
    /// log has no room. Nothing has changed in that case.
    ///
    /// The item is a string afterwards. If it was a collection the caller
    /// gives it its tag back, or has to deal with what a split one leaves
    /// behind.
    pub(crate) fn rewrite(
        &mut self,
        pos: Pos,
        old_ref: ItemRef,
        key: &[u8],
        value: &[u8],
        deadline_ms: Option<u64>,
    ) -> Result<(), StoreError> {
        let old = Item::parse(self.log.bytes(old_ref));
        let old_size = old.size();
        let had_deadline = old.deadline_ms().is_some();
        let size = item::item_size(key.len(), value.len(), deadline_ms.is_some());
        if size == old_size {
            // The entry is reused and the index slot stays as it is. An
            // update that keeps its size, like a counter that keeps its
            // number of digits, leaves no garbage behind.
            self.preserve(pos.segment(), old_ref);
            self.log.write_in_place(old_ref, key, value, deadline_ms);
            self.mark(old_ref);
            self.note_use(old_ref);
        } else {
            // The new entry is written before the old one is released, so
            // that a failure leaves the old one in place, and a segment that
            // holds nothing else is not given back in between. Only then is
            // the old one serialized for a snapshot, so that a write that
            // fails and is tried again does not serialize it twice.
            let new_ref = self.log.append(Target::Head, key, value, deadline_ms)?;
            self.preserve(pos.segment(), old_ref);
            self.mark(new_ref);
            self.note_use(new_ref);
            self.index.set_item(pos, new_ref);
            self.log.free(old_ref, old_size);
        }
        self.expiring -= usize::from(had_deadline);
        self.expiring += usize::from(deadline_ms.is_some());
        Ok(())
    }

    /// Finds the live item stored under `key`. An expired item is removed on
    /// the way (lazy expiry) and reported as absent.
    #[inline]
    pub(crate) fn lookup(&mut self, key: &[u8], hash: u64, now_ms: u64) -> Option<(Pos, ItemRef)> {
        let log = &self.log;
        let pos = self
            .index
            .find(hash, |item| Item::parse(log.bytes(item)).key() == key)?;
        let item_ref = self.index.item(pos);
        let item = Item::parse(self.log.bytes(item_ref));
        if item.deadline_ms().is_some_and(|d| is_expired(d, now_ms)) {
            self.remove(pos, item_ref);
            return None;
        }
        Some((pos, item_ref))
    }
}

impl ShardStore for Engine {
    fn get(&mut self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        let (_, item_ref) = self.lookup(key, hash_key(key), now_ms)?;
        self.note_use(item_ref);
        let item = Item::parse(self.log.bytes(item_ref));
        (item.tag() == Tag::STRING).then(|| item.value())
    }

    fn set(
        &mut self,
        key: &[u8],
        value: &[u8],
        options: SetOptions,
        now_ms: u64,
    ) -> Result<SetOutcome, StoreError> {
        check_lengths(key, value)?;
        let hash = hash_key(key);
        if self.eviction.on {
            self.before_set(hash, key.len(), value.len(), options, now_ms);
        }
        let existing = self.lookup(key, hash, now_ms);

        let allowed = match options.condition {
            SetCondition::Always => true,
            SetCondition::IfAbsent => existing.is_none(),
            SetCondition::IfPresent => existing.is_some(),
        };
        if !allowed {
            if let Some((_, item_ref)) = existing {
                self.note_use(item_ref);
            }
            self.after_set(hash);
            return Ok(SetOutcome::ConditionNotMet);
        }

        let deadline_ms = match (options.expiry, existing) {
            (SetExpiry::Never, _) | (SetExpiry::Keep, None) => None,
            (SetExpiry::At(deadline_ms), _) => Some(deadline_ms),
            (SetExpiry::Keep, Some((_, old_ref))) => {
                Item::parse(self.log.bytes(old_ref)).deadline_ms()
            }
        };

        match existing {
            Some((pos, old_ref)) => {
                let old = Item::parse(self.log.bytes(old_ref));
                let split = old.tag().is_split().then(|| collection::split_id(&old));
                self.rewrite(pos, old_ref, key, value, deadline_ms)?;
                if let Some(id) = split {
                    self.collections
                        .retire_from(id, key, self.snapshot.as_deref());
                }
            }
            // The key was missing and still is, so for who watches it nothing
            // has changed.
            None if deadline_ms.is_some_and(|deadline| is_expired(deadline, now_ms)) => {}
            None => {
                let new_ref = self.log.append(Target::Head, key, value, deadline_ms)?;
                self.expiring += usize::from(deadline_ms.is_some());
                // A snapshot in progress must not see the new key.
                self.mark(new_ref);
                let log = &self.log;
                self.index.insert(hash, new_ref, |item| {
                    hash_key(Item::parse(log.bytes(item)).key())
                });
            }
        }
        self.after_set(hash);
        Ok(SetOutcome::Stored)
    }

    fn del(&mut self, key: &[u8], now_ms: u64) -> bool {
        let Some((pos, item_ref)) = self.lookup(key, hash_key(key), now_ms) else {
            return false;
        };
        self.remove(pos, item_ref);
        true
    }

    fn set_expiry(
        &mut self,
        key: &[u8],
        expiry: SetExpiry,
        now_ms: u64,
    ) -> Result<bool, StoreError> {
        let hash = hash_key(key);
        if self.eviction.on {
            self.before_set_expiry(hash, key, now_ms);
        }
        let Some((pos, item_ref)) = self.lookup(key, hash, now_ms) else {
            return Ok(false);
        };
        let item = Item::parse(self.log.bytes(item_ref));
        let deadline_ms = match expiry {
            SetExpiry::Keep => return Ok(true),
            SetExpiry::Never => None,
            SetExpiry::At(deadline_ms) => Some(deadline_ms),
        };
        match (item.deadline_ms(), deadline_ms) {
            (None, None) => {}
            (Some(_), Some(deadline_ms)) => {
                // The field is there already: only its eight bytes change.
                self.preserve(pos.segment(), item_ref);
                self.log.set_deadline(item_ref, deadline_ms);
                self.mark(item_ref);
                self.note_use(item_ref);
            }
            _ => {
                // The deadline field appears or goes away, which changes the
                // size of the item: write it anew from a copy.
                let tag = item.tag();
                let mut scratch = std::mem::take(&mut self.scratch);
                scratch.clear();
                scratch.extend_from_slice(item.key());
                scratch.extend_from_slice(item.value());
                let (key, value) = scratch.split_at(item.key().len());
                let result = self.rewrite(pos, item_ref, key, value, deadline_ms);
                if scratch.capacity() <= MAX_SCRATCH {
                    self.scratch = scratch;
                }
                result?;
                if tag != Tag::STRING {
                    self.log.set_tag(self.index.item(pos), tag);
                }
            }
        }
        Ok(true)
    }

    fn sweep(&mut self, budget: usize, now_ms: u64) -> Sweep {
        if self.expiring == 0 {
            // No key has a deadline: nothing to look for.
            return Sweep {
                removed: 0,
                pass_completed: true,
            };
        }
        // While a snapshot is being taken the sweep goes one segment at a
        // time, so that it knows whether the walk has been through the
        // segment, and if not, serializes the keys it removes. Otherwise the
        // first round takes the whole budget.
        let by_segment = self.snapshot.is_some();
        let mut swept = Sweep::default();
        let mut left = budget.max(1);
        while left > 0 && !swept.pass_completed {
            let Self {
                index,
                log,
                cursor,
                expiring,
                snapshot,
                collections,
                watched,
                ..
            } = self;
            let mut snapshot = snapshot.as_deref_mut();
            let segment = index.sweep_segment(cursor);
            let preserving = snapshot
                .as_ref()
                .is_some_and(|snapshot| index.segment_epoch(segment) != snapshot.epoch);
            let step = index.sweep(cursor, left, by_segment, |item_ref| {
                let item = Item::parse(log.bytes(item_ref));
                let expired = item.deadline_ms().is_some_and(|d| is_expired(d, now_ms));
                if expired {
                    if let Some(snapshot) = snapshot.as_mut()
                        && preserving
                    {
                        preserve_item(log, collections, snapshot, item_ref);
                    }
                    if item.tag().is_split() {
                        retire(collections, snapshot.as_deref(), &item);
                    }
                    if let Some(watched) = watched {
                        watched.note_change(&item);
                    }
                    let size = item.size();
                    log.free(item_ref, size);
                    *expiring -= 1;
                }
                expired
            });
            swept.removed += step.removed;
            swept.pass_completed = step.wrapped;
            left = if by_segment {
                left.saturating_sub(step.visited)
            } else {
                0
            };
        }
        swept
    }

    fn expiring(&self) -> usize {
        self.expiring
    }

    fn expiry(&mut self, key: &[u8], now_ms: u64) -> KeyExpiry {
        let Some((_, item_ref)) = self.lookup(key, hash_key(key), now_ms) else {
            return KeyExpiry::Missing;
        };
        match Item::parse(self.log.bytes(item_ref)).deadline_ms() {
            None => KeyExpiry::Never,
            Some(deadline_ms) => KeyExpiry::At(deadline_ms),
        }
    }

    fn len(&self) -> usize {
        self.index.len()
    }

    #[inline]
    fn prefetch_index(&self, key: &[u8]) {
        self.index.prefetch(hash_key(key));
    }

    #[inline]
    fn prefetch_item(&self, key: &[u8]) {
        if let Some(item) = self.index.candidate(hash_key(key)) {
            self.log.prefetch(item);
        }
    }
}

/// Reads that remove nothing, writes that are not refused for the memory
/// limit, and the estimate that goes with them: see
/// [*Replicated apply*](crate#replicated-apply).
impl Engine {
    /// The value of `key`, or `None` if it is missing or expired at
    /// `now_ms`, like [`get`](ShardStore::get), but without removing
    /// anything: an expired key reads as missing and stays where it is,
    /// for [`sweep`](ShardStore::sweep), [`clean`](Self::clean) or a write
    /// to find. Nothing else changes either, which is why this takes
    /// `&self`; a snapshot in progress is not affected.
    ///
    /// This is the read for a shard whose contents must be a function of
    /// the writes applied to it alone; see
    /// [*Replicated apply*](crate#replicated-apply). The
    /// [prefetch hints](ShardStore::prefetch_index) serve it as they serve
    /// `get`.
    ///
    /// ```
    /// use shardcoredb_storage::{Engine, SetOptions, ShardStore};
    ///
    /// let mut shard = Engine::new();
    /// shard.set(b"k", b"v", SetOptions::new().expire_at(10), 0).unwrap();
    /// assert_eq!(shard.peek(b"k", 11), None);
    /// // The key is still there for an operation with an earlier time.
    /// assert_eq!(shard.len(), 1);
    /// assert_eq!(shard.peek(b"k", 10), Some(&b"v"[..]));
    /// ```
    pub fn peek(&self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        let item = self.live_item(key, now_ms)?;
        (item.tag() == Tag::STRING).then(|| item.value())
    }

    /// Reports whether `key` exists at `now_ms` and, if so, when it
    /// expires, like [`expiry`](ShardStore::expiry), but without removing
    /// anything; see [`peek`](Self::peek).
    pub fn peek_expiry(&self, key: &[u8], now_ms: u64) -> KeyExpiry {
        match self.live_item(key, now_ms) {
            None => KeyExpiry::Missing,
            Some(item) => match item.deadline_ms() {
                None => KeyExpiry::Never,
                Some(deadline_ms) => KeyExpiry::At(deadline_ms),
            },
        }
    }

    /// [`set`](ShardStore::set) for a write that must not be refused for
    /// want of memory, because it has been decided elsewhere that it
    /// happens: see [*Replicated apply*](crate#replicated-apply).
    ///
    /// It stores what `set` would store and returns what `set` would
    /// return on a shard without a memory limit. Where `set` would fail
    /// with [`StoreError::OutOfMemory`], this
    ///
    /// 1. runs the cleaner, here and now, in steps of 64 KiB of log, until
    ///    a step has released a segment, and tries again, for as long as
    ///    the cleaner has something to reclaim
    ///    ([`room_pending`](Self::room_pending), after a search of the
    ///    whole log that starts with this write);
    /// 2. and when there is nothing left to reclaim, stores the item
    ///    beyond the limit given to
    ///    [`with_memory_limit`](Self::with_memory_limit): in a segment, or
    ///    for an item too large for the log a block, that the limit does
    ///    not allow. [`over_limit`](Self::over_limit) tells.
    ///
    /// `relieve` is called before every cleaner step of (1), and not at
    /// all otherwise. A step removes the expired keys it comes across,
    /// and each of those can add a record to the buffer of a snapshot in
    /// progress; a caller that bounds that buffer empties it there. Pass
    /// `|_| {}` if there is nothing to do.
    ///
    /// # Beyond the limit
    ///
    /// A shard that holds more than its limit keeps working. Further
    /// `apply_set` calls go beyond the limit one segment at a time,
    /// `set` goes on being refused, and the cleaner may itself take a
    /// segment beyond the limit to copy to, so that it can reclaim what
    /// dies and bring the shard back under the limit; once it is, the
    /// limit holds again as if nothing had happened.
    ///
    /// # Errors
    ///
    /// [`ApplyError::KeyTooLong`] or [`ApplyError::ValueTooLong`], which
    /// depend on nothing but the arguments, and
    /// [`ApplyError::Exhausted`] if the item cannot be stored at all: the
    /// allocator has refused the memory, or the log holds as many
    /// segments as an item reference can address (512 GiB). Nothing is
    /// modified in either case, except that an expired `key` may have been
    /// removed, as by any write.
    pub fn apply_set(
        &mut self,
        key: &[u8],
        value: &[u8],
        options: SetOptions,
        now_ms: u64,
        mut relieve: impl FnMut(&mut Self),
    ) -> Result<SetOutcome, ApplyError> {
        loop {
            match self.set(key, value, options, now_ms) {
                Err(StoreError::OutOfMemory) => {
                    if !self.apply_room(now_ms, &mut relieve) {
                        return self
                            .beyond_limit(|engine| engine.set(key, value, options, now_ms))
                            .map_err(ApplyError::from_store);
                    }
                }
                result => return result.map_err(ApplyError::from_store),
            }
        }
    }

    /// [`set_expiry`](ShardStore::set_expiry) for a write that must not be
    /// refused for want of memory: it does what `set_expiry` does, and
    /// where that would fail with [`StoreError::OutOfMemory`] (adding or
    /// dropping a deadline writes the item anew) it makes room, or goes
    /// beyond the limit, exactly as [`apply_set`](Self::apply_set) does.
    ///
    /// # Errors
    ///
    /// [`ApplyError::Exhausted`], as for [`apply_set`](Self::apply_set).
    pub fn apply_set_expiry(
        &mut self,
        key: &[u8],
        expiry: SetExpiry,
        now_ms: u64,
        mut relieve: impl FnMut(&mut Self),
    ) -> Result<bool, ApplyError> {
        loop {
            match self.set_expiry(key, expiry, now_ms) {
                Err(StoreError::OutOfMemory) => {
                    if !self.apply_room(now_ms, &mut relieve) {
                        return self
                            .beyond_limit(|engine| engine.set_expiry(key, expiry, now_ms))
                            .map_err(ApplyError::from_store);
                    }
                }
                result => return result.map_err(ApplyError::from_store),
            }
        }
    }

    /// `true` if the shard holds more than a [`set`](ShardStore::set)
    /// could have brought it to: [`apply_set`](Self::apply_set) or
    /// [`apply_set_expiry`](Self::apply_set_expiry) has stored a write
    /// beyond the memory limit, and what has been deleted and cleaned
    /// since has not made up for it yet. Cheap.
    pub fn over_limit(&self) -> bool {
        self.log.over_limit()
    }

    /// A lower bound on what the shard can still take under its memory
    /// limit, for deciding whether to accept a write before it is certain
    /// to be applied: writes whose needs ([`set_need`](Self::set_need),
    /// [`set_expiry_need`](Self::set_expiry_need)) add up to no more than
    /// this are stored by [`apply_set`](Self::apply_set) and
    /// [`apply_set_expiry`](Self::apply_set_expiry), in any order and
    /// with any other operations in between, without going beyond the
    /// limit. Garbage that the cleaner can reclaim counts as free. The
    /// unit is bytes of items, scaled as described below. Three
    /// subtractions and a division; nothing is walked.
    ///
    /// A caller keeps a reservation: the sum of the needs of the writes it
    /// has accepted and that have not been applied yet. It accepts a write
    /// if `reservation + need <= free_bytes()`, and takes the need off the
    /// reservation when the write has been applied (by then `free_bytes`
    /// has gone down by no more than that).
    ///
    /// # What it computes
    ///
    /// ```text
    /// free_bytes = (limit - 3 segments) - large items - need(live bytes in the log)
    /// need(n)    = n * segment / (segment - 4095), rounded up
    /// ```
    ///
    /// with the limit rounded down to whole segments as
    /// [`with_memory_limit`](Self::with_memory_limit) does, and 0 if that
    /// is negative. Live bytes include expired keys that nothing has
    /// removed yet.
    ///
    /// # Why it is a lower bound
    ///
    /// A write is only stored beyond the limit after the cleaner has
    /// searched the whole log and found nothing to reclaim. At that
    /// moment every closed segment has less than one item's worth (4096
    /// bytes, the largest item the log stores) of dead or unwritten bytes,
    /// or the cleaner would have taken it. So the live bytes of the log
    /// then fill at most `need(live bytes)` worth of closed segments. On
    /// top of those the log holds the two open segments, of which nothing
    /// is known (a write of an item too large for the log does not close
    /// them, however empty they are), and keeps one segment back for the
    /// cleaner. If that sum, plus the large items, plus the new item,
    /// is within the limit, the write had room. The bound does not cover
    /// the allocator refusing memory.
    ///
    /// # How far below the truth it is
    ///
    /// * **Two segments** (2 MiB): the open segments are counted as full
    ///   of garbage. In the common case the head is where the write goes.
    /// * **1/256 of the live bytes of the log** (0.39%): every segment is
    ///   counted as having lost 4095 bytes. Segments that the cleaner has
    ///   not had to touch lose less than one item at their end.
    /// * **What the write replaces.** A need is that of a new item. A
    ///   write that replaces an item needs both for a moment, which is
    ///   what is reserved, and frees the old one, which shows in
    ///   `free_bytes` once it has been applied. A write that turns out to
    ///   change an item in place (same size), or to store nothing (`NX`
    ///   on an existing key, `XX` or an expiry change on a missing one),
    ///   needed nothing.
    /// * **Expired keys** count as live until something removes them.
    ///
    /// The third segment subtracted, the cleaner's, is not part of this:
    /// [`set`](ShardStore::set) cannot use it either.
    pub fn free_bytes(&self) -> usize {
        self.log.free_bytes()
    }

    /// What a [`set`](ShardStore::set) of a key and a value of these
    /// lengths takes from [`free_bytes`](Self::free_bytes) at most: the
    /// size of the item (the key, the value and a header of 8 to 24
    /// bytes), scaled up by 1/256 like the live bytes there. It depends
    /// on nothing but the arguments. With [`SetExpiry::Keep`] the item is
    /// taken to have a deadline.
    pub fn set_need(&self, key_len: usize, value_len: usize, expiry: SetExpiry) -> usize {
        let has_deadline = !matches!(expiry, SetExpiry::Never);
        self.log
            .need(item::item_size(key_len, value_len, has_deadline))
    }

    /// What a [`set_expiry`](ShardStore::set_expiry) of `key` takes from
    /// [`free_bytes`](Self::free_bytes) at most, given the item the key
    /// holds at `now_ms`: nothing if the key is missing or expired, if the
    /// deadline is only replaced or stays as it is; the need of the whole
    /// item if a deadline is added or dropped, which writes the item anew.
    /// Removes nothing, like [`peek`](Self::peek).
    ///
    /// This looks at the item as it is now. If a write to the same key
    /// has been accepted and not applied yet, the item will be another
    /// one by the time the expiry change is applied: use
    /// [`set_need`](Self::set_need) with the lengths of that write
    /// instead.
    pub fn set_expiry_need(&self, key: &[u8], expiry: SetExpiry, now_ms: u64) -> usize {
        let Some(item) = self.live_item(key, now_ms) else {
            return 0;
        };
        let has_deadline = match expiry {
            SetExpiry::Keep => return 0,
            SetExpiry::Never => false,
            SetExpiry::At(_) => true,
        };
        if item.deadline_ms().is_some() == has_deadline {
            return 0;
        }
        self.log.need(item::item_size(
            item.key().len(),
            item.value().len(),
            has_deadline,
        ))
    }

    /// The item stored under `key`, if it is live at `now_ms`. Unlike
    /// [`lookup`](Self::lookup) it changes nothing: an expired item stays.
    pub(crate) fn live_item(&self, key: &[u8], now_ms: u64) -> Option<Item<'_>> {
        let log = &self.log;
        let pos = self.index.find(hash_key(key), |item| {
            Item::parse(log.bytes(item)).key() == key
        })?;
        let item = Item::parse(self.log.bytes(self.index.item(pos)));
        if item.deadline_ms().is_some_and(|d| is_expired(d, now_ms)) {
            return None;
        }
        Some(item)
    }

    /// The cleaner's part of [`apply_set`](Self::apply_set) and
    /// [`apply_set_expiry`](Self::apply_set_expiry), after a write has
    /// found the log full at `now_ms`: runs cleaner steps, `relieve` before
    /// each, until one has released a segment (`true`: the write is worth
    /// trying again) or there is nothing left to reclaim (`false`).
    ///
    /// The cleaner's search for a segment starts afresh first. A search
    /// that began before the write, in steps, could otherwise end without
    /// a segment although one it had already passed has garbage by now,
    /// and the write would go beyond the limit with room still to be made.
    #[cold]
    pub(crate) fn apply_room(&mut self, now_ms: u64, relieve: &mut dyn FnMut(&mut Self)) -> bool {
        self.log.search_afresh();
        loop {
            if !self.room_pending(now_ms) {
                return false;
            }
            relieve(self);
            if self.clean(APPLY_ROOM_STEP, now_ms).made_room() {
                return true;
            }
        }
    }

    /// Runs `write`, a write that has just been refused for want of room,
    /// with the memory limit lifted: what it appends goes beyond the
    /// limit. The only [`StoreError::OutOfMemory`] it can still fail with
    /// is that there is nothing to be had beyond the limit either.
    #[cold]
    fn beyond_limit<T>(
        &mut self,
        write: impl FnOnce(&mut Self) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        self.log.lift_limit(true);
        let result = write(self);
        self.log.lift_limit(false);
        result
    }
}

/// Appends the keys of `segment` that the snapshot still needs to its
/// buffer and marks the segment as walked.
fn serialize_segment(
    index: &mut Index,
    log: &Log,
    collections: &mut Collections,
    snapshot: &mut Snapshot,
    segment: u32,
) {
    for item_ref in index.segment_items(segment) {
        if let Some(record) = needed(log, snapshot, item_ref) {
            encode_item(collections, snapshot, record);
        }
    }
    index.set_segment_epoch(segment, snapshot.epoch);
}

/// Appends the item at `item_ref` to the snapshot's buffer if the snapshot
/// still needs it, ahead of a change. Its index segment has not been
/// walked yet.
fn preserve_item(
    log: &Log,
    collections: &mut Collections,
    snapshot: &mut Snapshot,
    item_ref: ItemRef,
) {
    if let Some(record) = needed(log, snapshot, item_ref) {
        snapshot.copied += 1;
        encode_item(collections, snapshot, record);
    }
}

/// Appends the record of a key. From then on the snapshot needs the chunks
/// of the collection it holds, if it is a split one.
fn encode_item(collections: &mut Collections, snapshot: &mut Snapshot, item: Item<'_>) {
    snapshot.records += 1;
    let buffer = &mut snapshot.buffer;
    let (key, deadline_ms) = (item.key(), item.deadline_ms());
    match Kind::of(item.tag()) {
        Some(kind) if item.tag().is_split() => {
            let collection = collections.get_mut(collection::split_id(&item));
            collection.recorded = snapshot.epoch;
            let counts = (collection.totals.entries as u64, collection.len() as u64);
            let field_key = collection.field_key.to_bytes();
            encode_split(buffer, kind, key, counts, field_key, deadline_ms);
        }
        Some(kind) => {
            let elements = collection::used(item.value());
            encode_packed(buffer, kind, key, elements, deadline_ms);
        }
        None => encode_record(buffer, key, item.value(), deadline_ms),
    }
}

/// Goes on with the walk through the chunks of split collections for about
/// `budget` slots' worth.
fn serialize_chunks(
    index: &Index,
    log: &mut Log,
    collections: &Collections,
    snapshot: &mut Snapshot,
    budget: usize,
) {
    let mut left = budget;
    while left > 0 && snapshot.collection < snapshot.end {
        left -= 1;
        let id = snapshot.collection;
        let collection = collections
            .find(id)
            .filter(|collection| collection.recorded == snapshot.epoch);
        let Some(collection) = collection.filter(|collection| snapshot.chunk < collection.len())
        else {
            snapshot.collection += 1;
            snapshot.chunk = 0;
            continue;
        };
        let chunk = snapshot.chunk;
        snapshot.chunk += 1;
        // The chunks of a collection that is dying may have been released,
        // and serialized before that.
        let Some(item_ref) = collection.chunk(chunk) else {
            continue;
        };
        let item = Item::parse(log.bytes(item_ref));
        if !snapshot.needs_chunk(collection, &item) {
            continue;
        }
        let key = match &collection.key {
            Some(key) => key,
            None => {
                let pos = index.find(collection.key_hash, |candidate| {
                    let item = Item::parse(log.bytes(candidate));
                    item.tag().is_split() && collection::split_id(&item) == id
                });
                let pos = pos.expect("a split collection has a key");
                Item::parse(log.bytes(index.item(pos))).key()
            }
        };
        let elements = collection::used(item.value());
        left = left.saturating_sub(elements.len() / SNAPSHOT_SLOT_BYTES);
        encode_part(&mut snapshot.buffer, collection.kind, key, chunk, elements);
        snapshot.records += 1;
        snapshot.parts += 1;
        log.set_version(item_ref, u32::from(snapshot.epoch));
    }
}

/// Leaves the chunks of the split collection that `item` holds to the
/// cleaner; the key is about to go.
fn retire(collections: &mut Collections, snapshot: Option<&Snapshot>, item: &Item<'_>) {
    collections.retire_from(collection::split_id(item), item.key(), snapshot);
}

/// The item at `item_ref`, if the snapshot needs it: it has not been
/// written since the snapshot began (then it is new, or was serialized
/// before that write), and it had not expired when the snapshot began.
#[inline]
fn needed<'a>(log: &'a Log, snapshot: &Snapshot, item_ref: ItemRef) -> Option<Item<'a>> {
    let item = Item::parse(log.bytes(item_ref));
    let fresh = item.version() == u32::from(snapshot.epoch);
    let expired = item
        .deadline_ms()
        .is_some_and(|d| is_expired(d, snapshot.start_ms));
    (!fresh && !expired).then_some(item)
}

#[cfg(test)]
impl Engine {
    /// The number of the last snapshot, so that tests can bring it close to
    /// the point where it wraps around.
    pub(crate) fn set_snapshot_epoch(&mut self, epoch: u16) {
        assert!(self.snapshot.is_none());
        self.epoch = epoch;
    }

    /// Verifies the invariants that tie the index and the log together, on
    /// top of the index's own: every index entry points at a well-formed
    /// entry of the log, no two at the same one, and the live bytes counted
    /// per log segment equal a recount from the index.
    pub(crate) fn check_invariants(&self) {
        let log = &self.log;
        let items = self
            .index
            .check(|item| hash_key(Item::parse(log.bytes(item)).key()));
        let mut all = items.clone();
        all.extend(self.collections.chunk_items());
        self.log.check(&all);
        self.check_collections(&items);
        let expiring = items
            .iter()
            .filter(|&&item| Item::parse(log.bytes(item)).deadline_ms().is_some())
            .count();
        assert_eq!(expiring, self.expiring, "count of keys with a deadline");
    }

    /// What `key` holds at `now_ms`, without removing it if it has expired
    /// and without changing anything else: the value and the deadline.
    pub(crate) fn peek_entry(&self, key: &[u8], now_ms: u64) -> Option<(&[u8], Option<u64>)> {
        let item = self.live_item(key, now_ms)?;
        Some((item.value(), item.deadline_ms()))
    }

    /// Lowers what an item reference can address to `segments` of the log,
    /// so that a test can reach that limit.
    pub(crate) fn set_addressable_segments(&mut self, segments: usize) {
        self.log.set_addressable(segments);
    }

    /// Number of writes stored beyond the memory limit.
    pub(crate) fn exceeding_writes(&self) -> u64 {
        self.log.exceeding()
    }

    /// Runs the cleaner until it has nothing left that is worth doing.
    /// Returns the sum of what the steps did.
    pub(crate) fn clean_to_quiescence(&mut self, budget: usize, now_ms: u64) -> CleanStep {
        let mut total = CleanStep::default();
        loop {
            let step = self.clean(budget, now_ms);
            total.relocated += step.relocated;
            total.relocated_bytes += step.relocated_bytes;
            total.expired += step.expired;
            total.segments_freed += step.segments_freed;
            total.released_bytes += step.released_bytes;
            if !step.pending {
                return total;
            }
        }
    }

    /// Segments the log holds, not counting the spare one.
    pub(crate) fn log_segments(&self) -> usize {
        self.log.held_segments()
    }

    /// The live bytes of every segment the log holds.
    pub(crate) fn log_live_per_segment(&self) -> Vec<usize> {
        self.log.live_per_segment()
    }

    pub(crate) fn segment_count(&self) -> usize {
        self.index.segment_count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    crate::conformance::conformance_tests!(Engine::new());

    /// Small log segments (4 KiB, so items over 512 bytes are large items)
    /// and tiny index segments, so a few hundred keys exercise segment
    /// turnover, the cleaner, splits, rebases and the depth limit.
    pub(crate) const TINY: Config = Config {
        segment_size: 4096,
        max_segments: usize::MAX,
        index: IndexConfig {
            min_groups: 1,
            max_groups: 2,
            max_depth: 7,
            max_rel_depth: 2,
        },
    };

    mod tiny {
        use super::*;
        crate::conformance::conformance_tests!(Engine::with_config(TINY));
    }

    fn key(i: u32) -> [u8; 16] {
        let mut key = *b"key:000000000000";
        key[4..].copy_from_slice(format!("{i:012}").as_bytes());
        key
    }

    #[test]
    fn many_keys_roundtrip() {
        let n = if cfg!(miri) { 150 } else { 50_000 };
        for config in [Config::default(), TINY] {
            let mut engine = Engine::with_config(config);
            for i in 0..n {
                let opts = SetOptions::new().expire_at(1_000 + u64::from(i % 7));
                assert_eq!(
                    engine.set(&key(i), &i.to_le_bytes(), opts, 0),
                    Ok(SetOutcome::Stored)
                );
            }
            assert_eq!(engine.len(), n as usize);
            engine.check_invariants();
            for i in 0..n {
                assert_eq!(engine.get(&key(i), 1_000), Some(&i.to_le_bytes()[..]));
            }
            // At t = 1004 the keys with deadline 1000..=1003 are expired.
            for i in 0..n {
                let expected = (i % 7 >= 4).then_some(i.to_le_bytes());
                assert_eq!(
                    engine.get(&key(i), 1_004),
                    expected.as_ref().map(|v| &v[..])
                );
            }
            engine.check_invariants();
            for i in 0..n {
                assert_eq!(engine.del(&key(i), 1_004), i % 7 >= 4);
            }
            assert!(engine.is_empty());
            engine.check_invariants();
        }
    }

    #[test]
    fn overwrite_with_values_of_every_kind_of_size() {
        for config in [Config::default(), TINY] {
            overwrite_with_sizes(config);
        }
    }

    fn overwrite_with_sizes(config: Config) {
        let mut engine = Engine::with_config(config);
        let mut expected = Vec::new();
        // Value sizes chosen to repeat, to change, to cross into large items
        // (over 512 bytes with tiny segments, over 4096 by default), to
        // become wide, and to come back.
        let sizes = [
            0usize, 1, 1, 8, 9, 9, 40, 41, 490, 500, 520, 520, 3_000, 4_070, 4_090, 5_000, 70_000,
            70_000, 5_000, 2, 0,
        ];
        for round in 0..3 {
            for (i, &size) in sizes.iter().enumerate() {
                let value = vec![(i + round) as u8; size];
                let opts = if (i + round) % 2 == 0 {
                    SetOptions::new()
                } else {
                    SetOptions::new().expire_at(50)
                };
                assert_eq!(engine.set(b"k", &value, opts, 0), Ok(SetOutcome::Stored));
                assert_eq!(engine.get(b"k", 0), Some(&value[..]));
                assert_eq!(engine.len(), 1);
                engine.check_invariants();
                expected = value;
            }
        }
        assert_eq!(engine.get(b"k", 0), Some(&expected[..]));
    }

    #[test]
    fn long_keys() {
        let mut engine = Engine::with_config(TINY);
        let keys: Vec<Vec<u8>> = [0usize, 1, 255, 256, 257, 1_000, 5_000, 70_000]
            .iter()
            .map(|&len| vec![b'k'; len])
            .collect();
        for (i, key) in keys.iter().enumerate() {
            let opts = SetOptions::if_absent().expire_at(10);
            assert_eq!(engine.set(key, &[i as u8], opts, 0), Ok(SetOutcome::Stored));
        }
        engine.check_invariants();
        for (i, key) in keys.iter().enumerate() {
            assert_eq!(engine.get(key, 10), Some(&[i as u8][..]));
            assert_eq!(engine.expiry(key, 10), KeyExpiry::At(10));
        }
        for key in &keys {
            assert!(engine.del(key, 10));
        }
        assert!(engine.is_empty());
        engine.check_invariants();
    }

    #[test]
    fn memory_of_expired_keys_is_released_and_reused() {
        let n = if cfg!(miri) { 200 } else { 20_000 };
        let mut engine = Engine::with_config(TINY);
        let baseline = engine.memory_usage();
        for i in 0..n {
            engine
                .set(&key(i), &[0; 32], SetOptions::new().expire_at(5), 0)
                .unwrap();
        }
        let full = engine.memory_usage();
        // Everything expires; reading each key collects it.
        for i in 0..n {
            assert_eq!(engine.get(&key(i), 6), None);
        }
        assert!(engine.is_empty());
        assert_eq!(engine.expiring(), 0);
        let empty = engine.memory_usage();
        // Every segment went back to the allocator but the spare one. What
        // else is left of the log is the (vacant) segment table.
        assert!(
            empty.log <= baseline.log + TINY.segment_size + full.log / 25 + 256,
            "{empty:?} after {full:?}"
        );
        assert_eq!(engine.log_stats().live_bytes, 0);
        assert_eq!(engine.log_stats().dead_bytes, 0);
        // (With the handful of keys Miri gets, the segments are already minimal.)
        if !cfg!(miri) {
            assert!(empty.index < full.index / 4, "segments shrink when emptied");
        }

        // A second, different generation of keys needs no more than the
        // first one did.
        for i in n..2 * n {
            engine
                .set(&key(i), &[0; 32], SetOptions::new().expire_at(50), 6)
                .unwrap();
        }
        let again = engine.memory_usage();
        assert!(again.log <= full.log + full.log / 50, "{again:?}");
        engine.check_invariants();
    }

    #[test]
    fn keep_and_set_expiry() {
        for config in [Config::default(), TINY] {
            let mut engine = Engine::with_config(config);
            // Small values, values around the largest item the log stores
            // (where adding or dropping the 8-byte deadline moves an item
            // into or out of the log), and one large and one wide item.
            for len in [
                0usize, 1, 31, 32, 33, 39, 40, 41, 480, 490, 500, 4_070, 4_080, 5_000, 70_000,
            ] {
                let value = vec![len as u8; len];
                let k = format!("k{len}");
                let k = k.as_bytes();
                engine.set(k, &value, SetOptions::new(), 0).unwrap();
                assert_eq!(engine.set_expiry(k, SetExpiry::At(100), 0), Ok(true));
                assert_eq!(engine.expiry(k, 0), KeyExpiry::At(100));
                assert_eq!(engine.get(k, 0), Some(&value[..]));
                assert_eq!(engine.set_expiry(k, SetExpiry::At(200), 0), Ok(true));
                assert_eq!(engine.expiry(k, 0), KeyExpiry::At(200));
                assert_eq!(engine.set_expiry(k, SetExpiry::Keep, 0), Ok(true));
                assert_eq!(engine.expiry(k, 0), KeyExpiry::At(200));
                engine.check_invariants();

                // KEEPTTL carries the deadline over to a value of any size.
                let keep = SetOptions {
                    expiry: SetExpiry::Keep,
                    ..SetOptions::new()
                };
                engine.set(k, b"short", keep, 0).unwrap();
                assert_eq!(engine.expiry(k, 0), KeyExpiry::At(200));
                engine.set(k, &value, keep, 0).unwrap();
                assert_eq!(engine.expiry(k, 0), KeyExpiry::At(200));
                assert_eq!(engine.get(k, 200), Some(&value[..]));

                assert_eq!(engine.set_expiry(k, SetExpiry::Never, 0), Ok(true));
                assert_eq!(engine.expiry(k, u64::MAX), KeyExpiry::Never);
                assert_eq!(engine.get(k, u64::MAX), Some(&value[..]));
                engine.set(k, &value, keep, 0).unwrap();
                assert_eq!(engine.expiry(k, 0), KeyExpiry::Never);
                engine.check_invariants();
            }
            assert_eq!(engine.expiring(), 0);
            assert_eq!(
                engine.set_expiry(b"missing", SetExpiry::At(1), 0),
                Ok(false)
            );
        }
    }

    /// Runs sweep steps of `budget` slots until a pass is complete.
    fn sweep_pass(engine: &mut Engine, budget: usize, now_ms: u64) -> usize {
        let mut removed = 0;
        loop {
            let step = engine.sweep(budget, now_ms);
            removed += step.removed;
            if step.pass_completed {
                return removed;
            }
        }
    }

    #[test]
    fn sweep_collects_expired_keys_nobody_reads() {
        let n = if cfg!(miri) { 300 } else { 30_000 };
        for config in [Config::default(), TINY] {
            let mut engine = Engine::with_config(config);
            for i in 0..n {
                // A third never expires, a third at 10, a third at 20.
                let opts = match i % 3 {
                    0 => SetOptions::new(),
                    1 => SetOptions::new().expire_at(10),
                    _ => SetOptions::new().expire_at(20),
                };
                engine.set(&key(i), &i.to_le_bytes(), opts, 0).unwrap();
            }
            let third = (n / 3) as usize;
            assert_eq!(engine.expiring(), 2 * third);

            // Nothing has expired yet: a pass removes nothing.
            assert_eq!(sweep_pass(&mut engine, 64, 10), 0);
            assert_eq!(engine.len(), n as usize);

            assert_eq!(sweep_pass(&mut engine, 64, 11), third);
            assert_eq!(engine.len(), 2 * third);
            assert_eq!(engine.expiring(), third);
            engine.check_invariants();

            assert_eq!(sweep_pass(&mut engine, 1, 21), third);
            assert_eq!(engine.len(), third);
            assert_eq!(engine.expiring(), 0);
            engine.check_invariants();
            for i in 0..n {
                let expected = (i % 3 == 0).then_some(i.to_le_bytes());
                assert_eq!(engine.get(&key(i), 21), expected.as_ref().map(|v| &v[..]));
            }

            // With no deadline left, a sweep does not even look.
            assert_eq!(
                engine.sweep(1, u64::MAX),
                Sweep {
                    removed: 0,
                    pass_completed: true
                }
            );
        }
    }

    #[test]
    fn sweep_step_is_bounded_by_its_budget() {
        let n = if cfg!(miri) { 400 } else { 20_000 };
        let mut engine = Engine::new();
        for i in 0..n {
            engine
                .set(&key(i), b"v", SetOptions::new().expire_at(1), 0)
                .unwrap();
        }
        // Every key is expired, yet one step removes no more than the slots
        // it is allowed to visit.
        for budget in [8usize, 64, 256] {
            let step = engine.sweep(budget, 2);
            assert!(step.removed <= budget, "{step:?} with budget {budget}");
            assert!(step.removed > 0);
        }
        sweep_pass(&mut engine, 256, 2);
        assert!(engine.is_empty());
    }

    #[test]
    fn empty_engine_is_small() {
        let engine = Engine::new();
        let usage = engine.memory_usage();
        assert_eq!(usage.large, 0);
        assert!(usage.log < 64, "{usage:?}");
        assert!(usage.total() < 2048, "{usage:?}");
    }
}
