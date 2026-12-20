//! [`Engine`]: the slab-and-segments implementation of [`ShardStore`].

use xxhash_rust::xxh3::xxh3_64;

use crate::index::{Cursor, Index, IndexConfig, Pos};
use crate::item::{self, Item};
use crate::slab::{ALLOC_OVERHEAD, DEFAULT_PAGE_SIZE, ItemRef, Slab};
use crate::snapshot::encode_record;
use crate::{
    KeyExpiry, SetCondition, SetExpiry, SetOptions, SetOutcome, ShardStore, StoreError, Sweep,
    check_lengths, is_expired,
};

/// A scratch buffer larger than this is not kept between operations.
const MAX_SCRATCH: usize = 64 * 1024;

/// The storage engine of one shard.
///
/// Items live in a slab arena with size classes; a segmented hash index maps
/// keys to them. See the [crate documentation](crate#the-engine) for the
/// design and the memory cost per key.
///
/// ```
/// use overkilldb_storage::{Engine, SetOptions, SetOutcome, ShardStore};
///
/// let mut shard = Engine::new();
/// assert_eq!(shard.set(b"k", b"v", SetOptions::new(), 0), Ok(SetOutcome::Stored));
/// assert_eq!(shard.get(b"k", 0), Some(&b"v"[..]));
/// ```
pub struct Engine {
    index: Index,
    slab: Slab,
    /// Where the next [`ShardStore::sweep`] continues.
    cursor: Cursor,
    /// Number of stored keys that have a deadline. While it is zero there is
    /// nothing for a sweep to find.
    expiring: usize,
    /// Holds a copy of a value while its item is rewritten.
    scratch: Vec<u8>,
    /// The snapshot being taken, if any.
    snapshot: Option<Box<Snapshot>>,
    /// Number of the last snapshot; segments carry the number of the last
    /// one that serialized them.
    epoch: u16,
}

/// A snapshot in progress; see [`Engine::snapshot_begin`].
struct Snapshot {
    /// A segment whose epoch equals this has been serialized.
    epoch: u16,
    /// The moment the snapshot shows. Keys expired by then are left out.
    start_ms: u64,
    /// The walk has dealt with every segment below this one.
    next: u32,
    /// Records serialized and not yet taken by the caller.
    buffer: Vec<u8>,
    /// Records serialized so far.
    records: u64,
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
    /// Slab pages (all of them, including chunks that are currently free) and
    /// the page table.
    pub slab: usize,
    /// Items too large for the slab, which are allocated individually.
    pub large: usize,
    /// The hash index: directory and segments.
    pub index: usize,
    /// The buffer of a snapshot in progress: records serialized and not yet
    /// taken with [`Engine::snapshot_swap_buffer`]. Zero when no snapshot
    /// is being taken.
    pub snapshot: usize,
}

impl MemoryUsage {
    /// Sum of all parts.
    pub const fn total(&self) -> usize {
        self.slab + self.large + self.index + self.snapshot
    }
}

/// Construction parameters; only tests use anything but the default.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Config {
    pub(crate) page_size: usize,
    pub(crate) index: IndexConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            page_size: DEFAULT_PAGE_SIZE,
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
fn hash_key(key: &[u8]) -> u64 {
    xxh3_64(key)
}

impl Engine {
    /// Creates an empty engine. It takes under 2 KiB; slab pages are only
    /// reserved by the first write.
    pub fn new() -> Self {
        Self::with_config(Config::default())
    }

    pub(crate) fn with_config(config: Config) -> Self {
        Self {
            index: Index::new(config.index),
            slab: Slab::new(config.page_size),
            cursor: Cursor::default(),
            expiring: 0,
            scratch: Vec::new(),
            snapshot: None,
            epoch: 0,
        }
    }

    /// Current memory footprint of the engine.
    pub fn memory_usage(&self) -> MemoryUsage {
        MemoryUsage {
            slab: self.slab.page_bytes(),
            large: self.slab.large_bytes(),
            index: self.index.memory_bytes() + size_of::<Self>() + self.scratch.capacity(),
            snapshot: self.snapshot.as_ref().map_or(0, |snapshot| {
                size_of::<Snapshot>() + snapshot.buffer.capacity() + 2 * ALLOC_OVERHEAD
            }),
        }
    }

    /// Starts a snapshot: a consistent image of every key that is live at
    /// `now_ms`, produced a piece at a time while the engine stays in use.
    ///
    /// # How it works
    ///
    /// The image is a stream of records (see [`snapshot`](crate::snapshot))
    /// that the engine appends to a buffer. The index is walked one segment
    /// at a time by [`snapshot_step`](Self::snapshot_step). Every segment
    /// remembers the number of the last snapshot that serialized it, and
    /// before any operation changes a segment that this snapshot has not
    /// serialized yet (writing, overwriting or deleting a key, changing its
    /// deadline, removing an expired key on a read or in a sweep, and with
    /// them the growth, shrinking or split of the segment), the whole
    /// segment is serialized first. Then the operation proceeds. So every
    /// segment is serialized exactly once, in the state it had when the
    /// snapshot began, and the stream holds **exactly the keys that were
    /// live at `now_ms`, each once, with the value and deadline it had at
    /// that moment**, whatever happens to them while the snapshot is under
    /// way. A key whose deadline had passed at `now_ms` is left out.
    ///
    /// Nothing is copied aside for this and no key pays for it: the number
    /// lives in the padding of the segment header.
    ///
    /// # Memory
    ///
    /// The only memory a snapshot needs is the buffer, reported as
    /// [`MemoryUsage::snapshot`]. A walk step adds whole segments until its
    /// budget is used up, and one operation adds at most the segment it is
    /// about to change (a sweep step: the segments it visits). The caller
    /// keeps the buffer small by taking its contents with
    /// [`snapshot_swap_buffer`](Self::snapshot_swap_buffer): if it does so
    /// whenever [`snapshot_buffered`](Self::snapshot_buffered) exceeds some
    /// limit, before the next operation, the buffer never holds more than
    /// that limit plus the records of the segments one operation touches,
    /// however large the store is.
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
    /// # Panics
    ///
    /// If a snapshot is already in progress.
    pub fn snapshot_begin(&mut self, now_ms: u64) {
        assert!(self.snapshot.is_none(), "a snapshot is already in progress");
        self.epoch = self.epoch.wrapping_add(1);
        if self.epoch == 0 {
            // The numbers have wrapped around: a segment last serialized
            // 65536 snapshots ago must not pass for one of this snapshot.
            self.index.reset_epochs(0);
            self.epoch = 1;
        }
        self.snapshot = Some(Box::new(Snapshot {
            epoch: self.epoch,
            start_ms: now_ms,
            next: 0,
            buffer: Vec::new(),
            records: 0,
        }));
    }

    /// `true` between [`snapshot_begin`](Self::snapshot_begin) and
    /// [`snapshot_end`](Self::snapshot_end).
    pub fn snapshot_active(&self) -> bool {
        self.snapshot.is_some()
    }

    /// Serializes segments the snapshot has not serialized yet, in index
    /// order, until about `budget` slots have been dealt with. At least one
    /// segment is serialized per call, and a segment is never split between
    /// calls, so a call can exceed the budget by one segment (4096 slots
    /// with the default configuration).
    ///
    /// # Panics
    ///
    /// If no snapshot is in progress.
    pub fn snapshot_step(&mut self, budget: usize) -> SnapshotProgress {
        let Self {
            index,
            slab,
            snapshot,
            ..
        } = self;
        let snapshot = snapshot.as_mut().expect("no snapshot is in progress");
        let mut left = budget.max(1);
        while left > 0 && (snapshot.next as usize) < index.segment_count() {
            let segment = snapshot.next;
            if index.segment_epoch(segment) == snapshot.epoch {
                // Serialized earlier, ahead of a change. Skipping still
                // counts, so that a call is bounded even then.
                left -= 1;
            } else {
                left = left.saturating_sub(index.segment_slots(segment));
                serialize_segment(index, slab, snapshot, segment);
            }
            snapshot.next += 1;
        }
        // Segments are only ever added by a split, at the end, and inherit
        // the number of the segment they were split from. A split is part of
        // an insertion, which serializes that segment first, so a segment
        // that appears behind the walk never needs serializing.
        if snapshot.next as usize == index.segment_count() {
            SnapshotProgress::Complete
        } else {
            SnapshotProgress::Walking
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

    /// Serializes `segment` if a snapshot is in progress and has not done so
    /// yet. Called before every change to a segment.
    #[inline]
    fn touch(&mut self, segment: u32) {
        if let Some(snapshot) = &mut self.snapshot
            && self.index.segment_epoch(segment) != snapshot.epoch
        {
            serialize_segment(&mut self.index, &self.slab, snapshot, segment);
        }
    }

    /// Removes the entry at `pos` and releases its item.
    fn remove(&mut self, pos: Pos, item_ref: ItemRef) {
        self.touch(pos.segment());
        let item = Item::parse(self.slab.bytes(item_ref));
        let size = item.size();
        self.expiring -= usize::from(item.deadline_ms().is_some());
        self.index.remove(pos);
        self.slab.free(item_ref, size);
    }

    /// Writes `key` and `value` over the item at `pos`, in its chunk if the
    /// new item fits the same size class and in a new one otherwise.
    fn rewrite(
        &mut self,
        pos: Pos,
        old_ref: ItemRef,
        key: &[u8],
        value: &[u8],
        deadline_ms: Option<u64>,
    ) {
        self.touch(pos.segment());
        let old = Item::parse(self.slab.bytes(old_ref));
        let old_size = old.size();
        self.expiring -= usize::from(old.deadline_ms().is_some());
        self.expiring += usize::from(deadline_ms.is_some());
        let size = item::item_size(key.len(), value.len(), deadline_ms.is_some());
        if Slab::fits_in_place(old_size, size) {
            // Same size class: overwrite the chunk, the index entry stays as
            // it is.
            item::write(self.slab.bytes_mut(old_ref), key, value, deadline_ms);
        } else {
            // The new chunk is taken before the old one is released, so a
            // page that holds nothing else is not given back in between.
            let new_ref = self.slab.alloc(size);
            item::write(self.slab.bytes_mut(new_ref), key, value, deadline_ms);
            self.index.set_item(pos, new_ref);
            self.slab.free(old_ref, old_size);
        }
    }

    /// Finds the live item stored under `key`. An expired item is removed on
    /// the way (lazy expiry) and reported as absent.
    fn lookup(&mut self, key: &[u8], hash: u64, now_ms: u64) -> Option<(Pos, ItemRef)> {
        let slab = &self.slab;
        let pos = self
            .index
            .find(hash, |item| Item::parse(slab.bytes(item)).key() == key)?;
        let item_ref = self.index.item(pos);
        let item = Item::parse(self.slab.bytes(item_ref));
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
        Some(Item::parse(self.slab.bytes(item_ref)).value())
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
        let existing = self.lookup(key, hash, now_ms);

        let allowed = match options.condition {
            SetCondition::Always => true,
            SetCondition::IfAbsent => existing.is_none(),
            SetCondition::IfPresent => existing.is_some(),
        };
        if !allowed {
            return Ok(SetOutcome::ConditionNotMet);
        }

        let deadline_ms = match (options.expiry, existing) {
            (SetExpiry::Never, _) | (SetExpiry::Keep, None) => None,
            (SetExpiry::At(deadline_ms), _) => Some(deadline_ms),
            (SetExpiry::Keep, Some((_, old_ref))) => {
                Item::parse(self.slab.bytes(old_ref)).deadline_ms()
            }
        };

        match existing {
            Some((pos, old_ref)) => self.rewrite(pos, old_ref, key, value, deadline_ms),
            None => {
                let size = item::item_size(key.len(), value.len(), deadline_ms.is_some());
                let new_ref = self.slab.alloc(size);
                item::write(self.slab.bytes_mut(new_ref), key, value, deadline_ms);
                self.expiring += usize::from(deadline_ms.is_some());
                // The new item is not in the index yet, so a snapshot that
                // serializes the segment now does not see it.
                self.touch(self.index.segment_for(hash));
                let slab = &self.slab;
                self.index.insert(hash, new_ref, |item| {
                    hash_key(Item::parse(slab.bytes(item)).key())
                });
            }
        }
        Ok(SetOutcome::Stored)
    }

    fn del(&mut self, key: &[u8], now_ms: u64) -> bool {
        let Some((pos, item_ref)) = self.lookup(key, hash_key(key), now_ms) else {
            return false;
        };
        self.remove(pos, item_ref);
        true
    }

    fn set_expiry(&mut self, key: &[u8], expiry: SetExpiry, now_ms: u64) -> bool {
        let Some((pos, item_ref)) = self.lookup(key, hash_key(key), now_ms) else {
            return false;
        };
        let item = Item::parse(self.slab.bytes(item_ref));
        let deadline_ms = match expiry {
            SetExpiry::Keep => return true,
            SetExpiry::Never => None,
            SetExpiry::At(deadline_ms) => Some(deadline_ms),
        };
        match (item.deadline_ms(), deadline_ms) {
            (None, None) => {}
            (Some(_), Some(deadline_ms)) => {
                self.touch(pos.segment());
                item::set_deadline(self.slab.bytes_mut(item_ref), deadline_ms);
            }
            _ => {
                // The deadline field appears or goes away, which moves the
                // key and the value: write the item anew from a copy.
                let mut scratch = std::mem::take(&mut self.scratch);
                scratch.clear();
                scratch.extend_from_slice(item.key());
                scratch.extend_from_slice(item.value());
                let (key, value) = scratch.split_at(item.key().len());
                self.rewrite(pos, item_ref, key, value, deadline_ms);
                if scratch.capacity() <= MAX_SCRATCH {
                    self.scratch = scratch;
                }
            }
        }
        true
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
        // time, so that each can be serialized before keys are removed from
        // it. Otherwise the first round takes the whole budget.
        let by_segment = self.snapshot.is_some();
        let mut swept = Sweep::default();
        let mut left = budget.max(1);
        while left > 0 && !swept.pass_completed {
            if by_segment {
                self.touch(self.index.sweep_segment(&self.cursor));
            }
            let Self {
                index,
                slab,
                cursor,
                expiring,
                ..
            } = self;
            let step = index.sweep(cursor, left, by_segment, |item_ref| {
                let item = Item::parse(slab.bytes(item_ref));
                let expired = item.deadline_ms().is_some_and(|d| is_expired(d, now_ms));
                if expired {
                    let size = item.size();
                    slab.free(item_ref, size);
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
        match Item::parse(self.slab.bytes(item_ref)).deadline_ms() {
            None => KeyExpiry::Never,
            Some(deadline_ms) => KeyExpiry::At(deadline_ms),
        }
    }

    fn len(&self) -> usize {
        self.index.len()
    }
}

/// Appends the keys of `segment` that are live at the snapshot's start to
/// its buffer and marks the segment as serialized.
fn serialize_segment(index: &mut Index, slab: &Slab, snapshot: &mut Snapshot, segment: u32) {
    for item_ref in index.segment_items(segment) {
        let item = Item::parse(slab.bytes(item_ref));
        let deadline_ms = item.deadline_ms();
        if deadline_ms.is_some_and(|d| is_expired(d, snapshot.start_ms)) {
            continue;
        }
        encode_record(&mut snapshot.buffer, item.key(), item.value(), deadline_ms);
        snapshot.records += 1;
    }
    index.set_segment_epoch(segment, snapshot.epoch);
}

#[cfg(test)]
impl Engine {
    /// The number of the last snapshot, so that tests can bring it close to
    /// the point where it wraps around.
    pub(crate) fn set_snapshot_epoch(&mut self, epoch: u16) {
        assert!(self.snapshot.is_none());
        self.epoch = epoch;
    }

    /// Verifies the invariants that tie the index and the slab together, on
    /// top of the index's own.
    pub(crate) fn check_invariants(&self) {
        let slab = &self.slab;
        let items = self
            .index
            .check(|item| hash_key(Item::parse(slab.bytes(item)).key()));
        // Every live allocation is referenced by exactly one index entry.
        assert_eq!(items.len(), self.slab.live());
        let mut refs: Vec<u64> = items.iter().map(|item| item.raw()).collect();
        refs.sort_unstable();
        refs.dedup();
        assert_eq!(refs.len(), items.len(), "two entries share an item");
        let expiring = items
            .iter()
            .filter(|&&item| Item::parse(slab.bytes(item)).deadline_ms().is_some())
            .count();
        assert_eq!(expiring, self.expiring, "count of keys with a deadline");
    }

    pub(crate) fn segment_count(&self) -> usize {
        self.index.segment_count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::slab::MAX_CHUNK;

    crate::conformance::conformance_tests!(Engine::new());

    /// Small pages and tiny segments, so a few hundred keys exercise page
    /// turnover, splits, rebases and the depth limit.
    pub(crate) const TINY: Config = Config {
        page_size: MAX_CHUNK,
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
    fn overwrite_in_place_and_across_classes() {
        let mut engine = Engine::with_config(TINY);
        let mut expected = Vec::new();
        // Value sizes chosen to stay in a class, cross classes, become large,
        // become wide, and come back.
        let sizes = [
            0usize, 1, 8, 9, 40, 41, 3_000, 4_070, 4_090, 5_000, 70_000, 5_000, 2, 0,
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
        // All pages but the spare one went back to the allocator. What is
        // left of the slab is that page and the (empty) page table.
        assert!(
            empty.slab <= baseline.slab + TINY.page_size + full.slab / 50 + 256,
            "{empty:?} after {full:?}"
        );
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
        assert!(again.slab <= full.slab + full.slab / 50, "{again:?}");
        engine.check_invariants();
    }

    #[test]
    fn keep_and_set_expiry() {
        for config in [Config::default(), TINY] {
            let mut engine = Engine::with_config(config);
            // Values around the 64-byte class boundary, where adding or
            // dropping the 8-byte deadline changes the size class, and one
            // large and one wide item.
            for len in [
                0usize, 1, 31, 32, 33, 39, 40, 41, 4_070, 4_080, 5_000, 70_000,
            ] {
                let value = vec![len as u8; len];
                let k = format!("k{len}");
                let k = k.as_bytes();
                engine.set(k, &value, SetOptions::new(), 0).unwrap();
                assert!(engine.set_expiry(k, SetExpiry::At(100), 0));
                assert_eq!(engine.expiry(k, 0), KeyExpiry::At(100));
                assert_eq!(engine.get(k, 0), Some(&value[..]));
                assert!(engine.set_expiry(k, SetExpiry::At(200), 0));
                assert_eq!(engine.expiry(k, 0), KeyExpiry::At(200));
                assert!(engine.set_expiry(k, SetExpiry::Keep, 0));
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

                assert!(engine.set_expiry(k, SetExpiry::Never, 0));
                assert_eq!(engine.expiry(k, u64::MAX), KeyExpiry::Never);
                assert_eq!(engine.get(k, u64::MAX), Some(&value[..]));
                engine.set(k, &value, keep, 0).unwrap();
                assert_eq!(engine.expiry(k, 0), KeyExpiry::Never);
                engine.check_invariants();
            }
            assert_eq!(engine.expiring(), 0);
            assert!(!engine.set_expiry(b"missing", SetExpiry::At(1), 0));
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
        assert!(usage.slab < 64, "{usage:?}");
        assert!(usage.total() < 2048, "{usage:?}");
    }
}
