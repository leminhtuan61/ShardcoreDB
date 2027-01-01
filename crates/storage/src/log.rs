//! The log of one shard: where items are stored.
//!
//! Memory is a set of fixed-size *segments*. A new item is appended to the
//! segment at the *head* of the log with a bump pointer, right behind the
//! item before it: there are no size classes, no rounding and no padding, so
//! an item of `n` bytes takes `n` bytes. An item is located by its byte
//! offset in the log ([`ItemRef`]), which fits in 40 bits.
//!
//! Nothing in a segment says which of its entries are still in use. The
//! index is the source of truth: **an entry is live if and only if the index
//! points at it**. Deleting a key, replacing its value with one of another
//! size, or its expiry, leaves the old entry behind as dead bytes. Every
//! segment counts the bytes of its live entries, and that is all the
//! bookkeeping there is per item: none.
//!
//! Dead bytes are reclaimed in three ways:
//!
//! * A segment whose live bytes drop to zero, open or closed, is released
//!   on the spot: its memory goes back to the allocator (one segment is
//!   kept as a spare).
//! * An entry that is replaced by one of exactly the same size is
//!   overwritten in place and never becomes garbage.
//! * The *cleaner* (driven by [`Engine::clean`](crate::Engine::clean))
//!   picks a segment, copies its live entries to a *survivor* segment and
//!   releases it. This module chooses the segment and keeps the counters;
//!   the engine walks it, because only the engine can ask the index whether
//!   an entry is live.
//!
//! # Segments
//!
//! ```text
//!              closed            closed          survivor (open)   head (open)
//!           ┌───────────┐     ┌───────────┐     ┌───────────┐     ┌───────────┐
//!           │▓▓░░▓▓▓░▓▓░│     │▓▓▓▓▓▓▓▓░▓▓│     │▓▓▓▓▓      │     │▓▓▓░▓▓▓    │
//!           └───────────┘     └───────────┘     └───────────┘     └───────────┘
//!            ▓ live  ░ dead        cleaner copies live entries ──┘   new items ┘
//! ```
//!
//! Two segments are open at a time: the head, which takes new and rewritten
//! items, and the survivor segment, which takes the entries the cleaner
//! moves. Keeping them apart separates entries that have already outlived a
//! cleaning, and are likely to stay, from fresh ones, of which many are
//! short-lived; a segment of survivors then stays nearly full and seldom
//! needs cleaning again. An open segment that cannot take the next entry is
//! closed and stays as it is until it is released. When the log has no
//! segment left for the head, the append that finds that out closes the
//! head, and the survivor segment as well if it has no room for the entry
//! and enough dead bytes to be cleaned: the cleaner only takes closed
//! segments, and then it can take these.
//!
//! A segment is a `Vec<u8>` with the capacity of a segment; its length is
//! the bump pointer. The part that has not been written is never read and,
//! with an allocator that maps large blocks lazily, not even resident.
//!
//! Items larger than [`Log::max_item`] bypass the log and get a heap block
//! each, which is freed as soon as the item is removed.
//!
//! # Choosing a segment to clean
//!
//! The cleaner runs while the dead bytes in closed segments exceed a fifth
//! of the memory the log holds (and at least one segment's worth), or while
//! the log has no segment left to open or has just refused an append for
//! want of room: then any garbage that makes room for an item is worth
//! collecting. It picks the closed segment with the
//! highest ratio of benefit to cost,
//!
//! ```text
//! benefit / cost = (1 - u) * age / u
//! ```
//!
//! where `u` is the fraction of the segment that is live and `age` is how
//! many segments have been opened since this one was. This is the
//! cost-benefit policy of RAMCloud (Rumble, Kejriwal and Ousterhout,
//! "Log-structured Memory for DRAM-based Storage", FAST '14, section 9):
//! the cost is only the live bytes to copy, as the segment is in memory, and
//! the age is that of the segment, not of its entries. Compared with always
//! taking the emptiest segment, it prefers an old segment that is still
//! mostly live to a young one that is emptying fast and will be cheaper to
//! clean a little later.
//!
//! A closed segment in which every entry has a deadline, and the latest of
//! them has passed, is taken first whatever its counters say: all of it can
//! be dropped without copying a byte. Each segment keeps the latest deadline
//! ever written to it for this.
//!
//! # Beyond the limit
//!
//! [`Log::append`] refuses an item that the limit has no room for, unless
//! the limit has been lifted ([`Log::lift_limit`]): then it opens a segment
//! (or takes a heap block) that the limit does not allow. From then until
//! the log is back under its limit, the survivor segment may be opened
//! beyond the limit as well, so that the cleaner, which needs a segment to
//! copy to, can go on and bring the log back down. What is left that cannot
//! be exceeded is what a reference can address, and the allocator.
//!
//! # Loading
//!
//! What a log holds under its limit does not always fit under that limit
//! when it is written again. The cleaner fills the segment that is kept for
//! it, which an append may not, and the same items in another order leave
//! other ends of segments unused. So while a snapshot is loaded
//! ([`Log::set_loading`]) the limit is another one:
//!
//! 1. The *live* bytes, with the large items, may be as many as the limit
//!    says. That is no more than a log can hold that keeps its limit, so
//!    everything such a log held is taken.
//! 2. What the log takes for them may go beyond the limit by one segment
//!    and by what [`Log::need`] adds to the limit for the ends of segments,
//!    which is 1/255 of it. Without garbage the first rule implies the
//!    second. A segment is only closed when an item does not fit, so it has
//!    less than one item's worth (`max_item`) unused. All segments but the
//!    open one then take at most `need` of the live bytes in them, a large
//!    item takes its size, and the open segment is the one that is added.
//!
//! A log that has gone beyond its limit in this way appends nothing that
//! would break the first rule until it is back under the limit. So the first
//! rule holds for every log whose limit is never lifted, however it came to
//! its contents, and what it holds can be loaded again.
//!
//! The log belongs to one shard and one thread, so nothing here is locked or
//! atomic.

mod evict;

use crate::StoreError;
use crate::item;

pub(crate) use evict::{Bytes, Evicts};

/// Default segment size: 1 MiB.
///
/// A segment is the unit in which memory is taken from and returned to the
/// allocator, and the most the cleaner copies before it can release
/// something. 1 MiB keeps the cost of the two open segments and the spare
/// one small even for a small shard, and is large enough for the allocator
/// to serve each segment with a mapping of its own.
pub(crate) const DEFAULT_SEGMENT_SIZE: usize = 1 << 20;

/// Largest item stored in the log with default-size segments. Anything
/// bigger is a large item with a heap block of its own.
pub(crate) const MAX_ITEM: usize = 4096;

/// A segment holds at least this many items of the largest size, which
/// bounds the space lost at the end of a segment to 1/8 of it. With the
/// default sizes the bound is 1/256.
const MIN_ITEMS_PER_SEGMENT: usize = 8;

/// The cleaner starts when the dead bytes in closed segments exceed
/// `1 / DEAD_FRACTION` of the bytes the log holds.
const DEAD_FRACTION: usize = 5;

/// Estimated bookkeeping cost of one heap allocation made through the global
/// allocator. Used only for memory accounting.
pub(crate) const ALLOC_OVERHEAD: usize = 16;

/// What looking at one entry of the segment table costs the cleaner, in the
/// bytes of its budget.
const SCAN_COST: usize = 16;

/// Where an item lives. Only the low [`ItemRef::BITS`] bits are ever set, so
/// the index can pack a reference together with hash bits into one `u64`.
///
/// * Item in the log: its byte offset (bit 39 clear), which is
///   `segment * segment_size + offset_in_segment`. That addresses 512 GiB
///   per shard.
/// * Large item: bit 39 set, the rest is an index into the large-item table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ItemRef(u64);

impl ItemRef {
    /// Number of significant bits in a reference.
    pub(crate) const BITS: u32 = 40;
    const LARGE: u64 = 1 << (Self::BITS - 1);

    #[inline]
    pub(crate) const fn from_raw(raw: u64) -> Self {
        debug_assert!(raw >> Self::BITS == 0);
        Self(raw)
    }

    #[inline]
    pub(crate) const fn raw(self) -> u64 {
        self.0
    }

    #[inline]
    const fn is_large(self) -> bool {
        self.0 & Self::LARGE != 0
    }
}

/// "No segment".
const NONE: u32 = u32::MAX;

/// Which open segment an entry is appended to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Target {
    /// New and rewritten items.
    Head = 0,
    /// Entries moved by the cleaner.
    Survivor = 1,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    /// An unused entry of the segment table, without memory.
    Vacant,
    /// The head or the survivor segment: entries are appended to it.
    Open,
    /// Full. Stays until its live bytes drop to zero or the cleaner takes it.
    Closed,
    /// Being emptied by the cleaner, which releases it when it is done.
    Cleaning,
}

/// One segment of the log, or a vacant entry of the segment table.
struct Segment {
    /// The entries, one after the other; the length is the bump pointer and
    /// the capacity is the segment size. Empty, without capacity, while the
    /// entry is vacant.
    mem: Vec<u8>,
    /// Bytes of the entries the index points at.
    live: u32,
    /// Of those, the bytes of entries with a deadline. Only counted if
    /// nothing else may be evicted ([`Evicts::Volatile`]).
    volatile: u32,
    /// Of the live bytes, those of collections, which are never evicted.
    /// Only counted if something else may be.
    kept: u32,
    /// It was opened to take the entries the cleaner moves. Decides which
    /// of its two queues eviction finds the segment in.
    survivor: bool,
    state: State,
    /// The value of [`Log::opened`] when the segment was opened: its age is
    /// the difference to the current one.
    opened: u64,
    /// The latest deadline of any item ever written to the segment;
    /// `u64::MAX` once it has taken an item without one. Once it has passed,
    /// every live entry of the segment is expired.
    max_deadline: u64,
}

/// Figures about the log; see [`Engine::log_stats`](crate::Engine::log_stats).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LogStats {
    /// Bytes of the items in the log that the index points at. Items too
    /// large for the log are not included.
    pub live_bytes: usize,
    /// Bytes of the log that hold no live item: the sum of
    /// [`dead_closed_bytes`](Self::dead_closed_bytes),
    /// [`dead_tail_bytes`](Self::dead_tail_bytes) and
    /// [`dead_open_bytes`](Self::dead_open_bytes).
    pub dead_bytes: usize,
    /// Bytes of entries in closed segments that were deleted, replaced or
    /// expired. This is what the cleaner is there to get back.
    pub dead_closed_bytes: usize,
    /// Bytes at the ends of closed segments that were never written,
    /// because the next entry did not fit. Less than one item per segment;
    /// they go when the segment does.
    pub dead_tail_bytes: usize,
    /// Bytes of dead entries in the open segments (the head and the
    /// survivor segment). The cleaner does not touch a segment before it is
    /// closed.
    pub dead_open_bytes: usize,
    /// Segments that hold memory, the spare one included.
    pub segments: usize,
    /// Bytes of one segment.
    pub segment_size: usize,
}

pub(crate) struct Log {
    segment_size: usize,
    shift: u32,
    max_item: usize,
    /// What the items of the shard may take up at a time, in segments: the
    /// segments held and the large items together. The last segment's worth
    /// is only ever used by the cleaner, so that it can always make room.
    max_segments: usize,
    /// The segment table. An [`ItemRef`] names a segment by its index here,
    /// so an entry keeps its index for as long as the segment holds memory.
    segments: Vec<Segment>,
    /// Indices of vacant entries in `segments`.
    vacant: Vec<u32>,
    /// The memory of a released segment, kept for the next one to open. One
    /// is enough to keep a workload that fills and empties a segment over
    /// and over from allocating and releasing memory every time.
    spare: Option<Vec<u8>>,
    /// The open segments, by [`Target`]; [`NONE`] before the first append.
    open: [u32; 2],
    /// Segments that have memory, not counting the spare one.
    held: usize,
    /// Closed segments, including the one being cleaned.
    closed: usize,
    /// Bytes written to the closed segments, live or dead: what lies below
    /// their bump pointers.
    closed_used: usize,
    /// Live bytes in all segments, and in the closed ones.
    live: usize,
    live_closed: usize,
    /// Segments opened so far.
    opened: u64,

    /// The segment being cleaned, and how far the walk has got in it.
    victim: u32,
    victim_at: usize,
    /// Where the search for the next segment to clean continues in the
    /// table, and the best candidate so far.
    scan_next: u32,
    best: Option<(f64, u32)>,
    /// The last search found nothing to clean, or the cleaner could not get
    /// memory. Cleared when an entry dies, a segment is closed or an append
    /// is refused.
    futile: bool,
    /// The last append was refused for lack of room. Until one succeeds,
    /// the cleaner goes after whatever garbage there is, as it does when
    /// the log is out of segments: a large item can be refused while the
    /// log could still open a segment.
    starved: bool,
    /// What an append may do that the limit has no room for.
    limit: Limit,
    /// Whether an append has taken memory that the limit did not allow.
    beyond: Beyond,

    large: Vec<Option<Box<[u8]>>>,
    /// Indices of vacant entries in `large`.
    large_vacant: Vec<u32>,
    large_bytes: usize,
    large_count: usize,

    /// What is kept for eviction; nothing in it changes without it.
    turn: evict::Turn,

    /// What tests have set up and what they count.
    #[cfg(test)]
    probe: Probe,
}

/// What becomes of an append at the head that the limit has no room for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Limit {
    /// It is refused.
    Kept,
    /// It may go beyond the limit by a fixed amount; see
    /// [`Log::set_loading`].
    Loading,
    /// It goes beyond the limit; see [`Log::lift_limit`].
    Lifted,
}

/// Whether the log has gone beyond its limit, and how. From then until it is
/// found back under what the head may use, the survivor segment may be
/// opened beyond the limit too.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Beyond {
    /// It has not, or it has been found back since.
    No,
    /// By loading. Found back by the next append.
    Loaded,
    /// With the limit lifted. Found back when it is next lifted.
    Lifted,
}

/// See [`Log::set_addressable`] and [`Log::exceeding`].
#[cfg(test)]
#[derive(Default)]
struct Probe {
    addressable: Option<usize>,
    exceeding: u64,
}

impl Log {
    /// `segment_size` must be a power of two of at least 64 bytes;
    /// `max_segments` is clamped to what an [`ItemRef`] can address.
    pub(crate) fn new(segment_size: usize, max_segments: usize) -> Self {
        assert!(segment_size.is_power_of_two() && segment_size >= 64);
        assert!(segment_size <= u32::MAX as usize);
        let shift = segment_size.trailing_zeros();
        let addressable = (ItemRef::LARGE >> shift) as usize;
        let max_segments = max_segments.min(addressable);
        assert!(max_segments >= 4, "the log needs at least four segments");
        Self {
            segment_size,
            shift,
            max_item: Self::max_item_for(segment_size),
            max_segments,
            segments: Vec::new(),
            vacant: Vec::new(),
            spare: None,
            open: [NONE; 2],
            held: 0,
            closed: 0,
            closed_used: 0,
            live: 0,
            live_closed: 0,
            opened: 0,
            victim: NONE,
            victim_at: 0,
            scan_next: 0,
            best: None,
            futile: false,
            starved: false,
            limit: Limit::Kept,
            beyond: Beyond::No,
            large: Vec::new(),
            large_vacant: Vec::new(),
            large_bytes: 0,
            large_count: 0,
            turn: evict::Turn::default(),
            #[cfg(test)]
            probe: Probe::default(),
        }
    }

    /// The largest item a log with segments of this size stores itself.
    pub(crate) const fn max_item_for(segment_size: usize) -> usize {
        let fraction = segment_size / MIN_ITEMS_PER_SEGMENT;
        if fraction < MAX_ITEM {
            fraction
        } else {
            MAX_ITEM
        }
    }

    /// The largest item stored in the log; larger ones get a heap block.
    #[cfg(test)]
    pub(crate) fn max_item(&self) -> usize {
        self.max_item
    }

    /// Appends an item and returns where it is.
    ///
    /// # Errors
    ///
    /// [`StoreError::OutOfMemory`] if the item needs a new segment (or, for
    /// a large item, a heap block) and there is none to be had: the log
    /// holds what it may, or the allocator refuses. No entry has been added
    /// or changed in that case.
    pub(crate) fn append(
        &mut self,
        target: Target,
        key: &[u8],
        value: &[u8],
        deadline_ms: Option<u64>,
    ) -> Result<ItemRef, StoreError> {
        let size = item::item_size(key.len(), value.len(), deadline_ms.is_some());
        let result = if self.may_hold(size) {
            self.append_to(target, size, key, value, deadline_ms)
        } else {
            Err(StoreError::OutOfMemory)
        };
        self.starved = result.is_err();
        if self.starved {
            self.turn.wanted = size;
            self.refused();
        }
        result
    }

    /// An append has just been refused. The caller may run the cleaner to
    /// make room and try again, until the cleaner has nothing left to
    /// reclaim, so what the cleaner concludes from here on must hold for
    /// the log as it is now: its search for a segment starts afresh.
    #[cold]
    fn refused(&mut self) {
        self.search_afresh();
    }

    /// Lifts the memory limit for the appends at the head that follow
    /// (`true`), or puts it back (`false`). While it is lifted, an append
    /// that the limit has no room for is not refused: it gets a new
    /// segment, or a heap block for a large item, that the log may not
    /// hold. The only [`StoreError::OutOfMemory`] left is then that the
    /// allocator refuses, or that the segment table has as many segments
    /// as a reference can address.
    pub(crate) fn lift_limit(&mut self, lifted: bool) {
        self.limit = if lifted { Limit::Lifted } else { Limit::Kept };
        if lifted && self.beyond != Beyond::No && self.has_room(0, 1) {
            // Back under what the head may use since the log last went
            // beyond the limit: the cleaner has its segment again.
            self.beyond = Beyond::No;
        }
    }

    /// Says whether the appends that follow load a snapshot. While they do,
    /// the limit is the one described under [Loading](self#loading): what a
    /// log with the limit of this one has held is not refused. Neither is
    /// the log ever [short of room](Self::short_of_room) then.
    pub(crate) fn set_loading(&mut self, loading: bool) {
        self.limit = if loading { Limit::Loading } else { Limit::Kept };
    }

    /// `true` if the log holds memory that an append under the limit could
    /// not have taken: more than the limit less the segment kept for the
    /// cleaner.
    pub(crate) fn over_limit(&self) -> bool {
        self.beyond != Beyond::No && !self.has_room(0, 1)
    }

    /// `false` if items of `size` bytes together would break the first rule
    /// of [loading](self#loading).
    #[inline]
    fn may_hold(&mut self, size: usize) -> bool {
        // A log within its limit keeps the rule: no more is live than is
        // taken. With the limit lifted there is no such rule.
        match (self.limit, self.beyond) {
            (Limit::Kept, Beyond::Loaded) | (Limit::Loading, _) => self.holds(size),
            _ => true,
        }
    }

    #[cold]
    fn holds(&mut self, size: usize) -> bool {
        if self.beyond == Beyond::Loaded && self.has_room(0, 1) {
            self.beyond = Beyond::No;
        }
        self.live + self.large_bytes + size <= self.max_segments * self.segment_size
    }

    /// Whether appends of items of these sizes, one after the other, keep to
    /// the first rule of [loading](self#loading). If not, the answer is as
    /// that of [`takes`](Self::takes), which does not look at this.
    pub(crate) fn may_hold_all(&mut self, sizes: impl Iterator<Item = usize>) -> Result<(), usize> {
        let sum = sizes.sum();
        if self.may_hold(sum) {
            Ok(())
        } else if sum <= self.segment_size {
            Err(sum.min(self.max_item))
        } else {
            Err(sum)
        }
    }

    /// Called when the limit has no room for `bytes`, a segment or a large
    /// item: `true` if they are to be taken all the same.
    #[cold]
    fn may_exceed(&mut self, bytes: usize) -> bool {
        match self.limit {
            Limit::Kept => false,
            Limit::Loading => {
                let within = self.loads(bytes);
                if within {
                    self.beyond = Beyond::Loaded;
                }
                within
            }
            Limit::Lifted => {
                self.beyond = Beyond::Lifted;
                #[cfg(test)]
                {
                    self.probe.exceeding += 1;
                }
                true
            }
        }
    }

    /// Whether the log may take `bytes` more by the second rule of
    /// [loading](self#loading).
    fn loads(&self, bytes: usize) -> bool {
        self.taken() + bytes <= self.most_loaded()
    }

    /// The most that the log takes while it is loaded.
    pub(crate) fn most_loaded(&self) -> usize {
        self.need(self.max_segments * self.segment_size) + self.segment_size
    }

    /// Called when the limit has no room for a new segment: `true` if the
    /// segment is to be opened all the same. For the head that is while
    /// the limit is lifted, or a snapshot is loaded. For the survivor
    /// segment it is from then until the log is back under its limit: the
    /// segment kept for the cleaner is in use, and without another the
    /// cleaner could not bring the log back down. Never beyond what a
    /// reference can address.
    #[cold]
    fn may_exceed_with_segment(&mut self, target: Target) -> bool {
        self.can_address_another()
            && match target {
                Target::Head => self.may_exceed(self.segment_size),
                Target::Survivor => self.beyond != Beyond::No,
            }
    }

    /// `true` if the segment table can take one more segment without
    /// growing past what a reference can address.
    fn can_address_another(&self) -> bool {
        !self.vacant.is_empty() || self.segments.len() < self.addressable()
    }

    /// How many segments a reference can address: the segment table never
    /// grows past this, whatever the limit.
    fn addressable(&self) -> usize {
        #[cfg(test)]
        if let Some(segments) = self.probe.addressable {
            return segments;
        }
        (ItemRef::LARGE >> self.shift) as usize
    }

    fn append_to(
        &mut self,
        target: Target,
        size: usize,
        key: &[u8],
        value: &[u8],
        deadline_ms: Option<u64>,
    ) -> Result<ItemRef, StoreError> {
        if size > self.max_item {
            return self.append_large(size, key, value, deadline_ms);
        }
        let id = self.room_for(target, size)?;
        let segment = &mut self.segments[id as usize];
        let at = segment.mem.len();
        item::append(&mut segment.mem, key, value, deadline_ms);
        debug_assert_eq!(segment.mem.len(), at + size);
        debug_assert_eq!(segment.mem.capacity(), self.segment_size);
        segment.live += size as u32;
        segment.max_deadline = segment.max_deadline.max(deadline_ms.unwrap_or(u64::MAX));
        self.live += size;
        self.volatile_born(Some(id), size, deadline_ms.is_some());
        Ok(ItemRef((u64::from(id) << self.shift) | at as u64))
    }

    /// Copies the entry at `from`, of `size` bytes, to the survivor segment
    /// and returns where the copy is. The original stays as it is: the
    /// caller points the index at the copy and then releases the original
    /// with [`free`](Self::free).
    ///
    /// # Errors
    ///
    /// [`StoreError::OutOfMemory`] if there is no memory for a new survivor
    /// segment. Nothing has changed in that case.
    pub(crate) fn relocate(
        &mut self,
        from: ItemRef,
        size: usize,
        deadline_ms: Option<u64>,
    ) -> Result<ItemRef, StoreError> {
        debug_assert!(!from.is_large() && size <= self.max_item);
        let id = self.room_for(Target::Survivor, size)?;
        let from_id = (from.0 >> self.shift) as usize;
        let from_at = from.0 as usize & (self.segment_size - 1);
        // The survivor segment is open and the entry is in a segment that is
        // being cleaned, so the two are never the same.
        let [source, survivor] = self
            .segments
            .get_disjoint_mut([from_id, id as usize])
            .expect("an entry is moved within its own segment");
        let at = survivor.mem.len();
        survivor
            .mem
            .extend_from_slice(&source.mem[from_at..from_at + size]);
        survivor.live += size as u32;
        survivor.max_deadline = survivor.max_deadline.max(deadline_ms.unwrap_or(u64::MAX));
        self.live += size;
        let copy = ItemRef((u64::from(id) << self.shift) | at as u64);
        if self.turn.evicts != Evicts::Nothing {
            self.turn_born(copy);
        }
        Ok(copy)
    }

    /// The open segment of `target`, with room for `size` more bytes; a new
    /// one if the current one is full.
    fn room_for(&mut self, target: Target, size: usize) -> Result<u32, StoreError> {
        let current = self.open[target as usize];
        if current != NONE && self.fits(current, size) {
            return Ok(current);
        }
        // The new segment is opened before the full one is closed, so that a
        // failure leaves every entry where it was.
        match self.open_segment(target) {
            Ok(id) => {
                if current != NONE {
                    self.close(current);
                }
                self.open[target as usize] = id;
                Ok(id)
            }
            Err(error) if target == Target::Head => {
                // No segment for the head. Close the full one all the same,
                // so that the cleaner can get at the dead entries in it...
                if current != NONE {
                    self.close(current);
                    self.open[Target::Head as usize] = NONE;
                }
                // ...and use the room the cleaner has made in the survivor
                // segment, unless it is in the middle of a segment: then the
                // room is spoken for.
                let survivor = self.open[Target::Survivor as usize];
                if self.victim == NONE && survivor != NONE {
                    if self.fits(survivor, size) {
                        return Ok(survivor);
                    }
                    // No room there either. Entries that have died in the
                    // survivor segment are as far out of the cleaner's
                    // reach as those in the head were, so close it too if
                    // that makes it a segment the cleaner takes (see
                    // `score`). What a refused append leaves behind is then
                    // only what no segment has enough of to be cleaned.
                    let live = self.segments[survivor as usize].live as usize;
                    if self.segment_size - live >= self.max_item {
                        self.close(survivor);
                        self.open[Target::Survivor as usize] = NONE;
                    }
                }
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    fn fits(&self, id: u32, size: usize) -> bool {
        self.segments[id as usize].mem.len() + size <= self.segment_size
    }

    /// `true` if the log may take `bytes` more and still leave `reserve`
    /// segments' worth unused.
    fn has_room(&self, bytes: usize, reserve: usize) -> bool {
        let used = self.held * self.segment_size + self.large_bytes;
        // `max_segments` is at most what a reference can address, so the
        // product cannot overflow.
        used + bytes + reserve * self.segment_size <= self.max_segments * self.segment_size
    }

    /// Whether items of these sizes can be appended at the head, one after
    /// the other, within the limit. If so, they can until the next write
    /// begins, each large item included (see
    /// [`large_reserve`](Self::large_reserve)). If not, the size of an item
    /// that has [room](Self::has_room_for) as soon as these have: of one that
    /// the log stores if they take no more than a segment, and otherwise of a
    /// large one. What it leaves out of account is what a single
    /// [`append`](Self::append) falls back to when it finds no segment: the
    /// rest of the survivor segment.
    ///
    /// In a log that evicts, the large one is no larger than what these items
    /// [need](Self::need_of) from [`free_bytes`](Self::free_bytes). Whoever
    /// has been promised as much would otherwise be told later that there can
    /// never be enough.
    pub(crate) fn takes(&mut self, sizes: impl Iterator<Item = usize>) -> Result<(), usize> {
        let mut left = match self.open[Target::Head as usize] {
            NONE => 0,
            head => self.segment_size - self.segments[head as usize].mem.len(),
        };
        // `fresh` counts the segments for a head that is closed until then,
        // so that nothing is left in it.
        let (mut segments, mut fresh, mut fresh_left) = (0, 0, 0);
        let (mut small, mut large) = (0, 0);
        for size in sizes {
            if size > self.max_item {
                large += size;
                continue;
            }
            small += size;
            for (count, left) in [(&mut segments, &mut left), (&mut fresh, &mut fresh_left)] {
                if size > *left {
                    *count += 1;
                    *left = self.segment_size;
                }
                *left -= size;
            }
        }
        let bytes = large + segments * self.segment_size;
        if bytes == 0 || self.has_room(bytes, 1) {
            self.turn.admitted = true;
            Ok(())
        } else if large == 0 && small <= self.segment_size {
            // One new segment holds them all, whatever becomes of the head
            // until then.
            Err(small.min(self.max_item))
        } else if self.turn.evicts == Evicts::Nothing {
            Err(bytes)
        } else {
            // A large item leaves a segment for the head as well, and that is
            // the last of these. The others are as full as `need` assumes at
            // the least: an item that did not fit was the reason to go on to
            // the next.
            Err(large + fresh.saturating_sub(1) * self.segment_size)
        }
    }

    /// Does what an append that is refused does for the cleaner, for a
    /// caller that has asked [`takes`](Self::takes) and not tried. `bytes`
    /// is what that has answered.
    #[cold]
    pub(crate) fn refuse(&mut self, bytes: usize) {
        self.starved = true;
        self.turn.wanted = bytes;
        self.turn.admitted = false;
        self.refused();
        let head = self.open[Target::Head as usize];
        if head != NONE {
            let live = self.segments[head as usize].live as usize;
            if self.segment_size - live >= self.max_item {
                self.close(head);
                self.open[Target::Head as usize] = NONE;
            }
        }
    }

    fn open_segment(&mut self, target: Target) -> Result<u32, StoreError> {
        // The last segment is reserved for the cleaner: with it, the cleaner
        // can always empty one more segment, which gives the reserve back.
        let reserve = match target {
            Target::Head => 1,
            Target::Survivor => 0,
        };
        if !self.has_room(self.segment_size, reserve) && !self.may_exceed_with_segment(target) {
            return Err(StoreError::OutOfMemory);
        }
        let mem = match self.spare.take() {
            Some(mem) => mem,
            None => {
                let mut mem = Vec::new();
                mem.try_reserve_exact(self.segment_size)
                    .map_err(|_| StoreError::OutOfMemory)?;
                mem
            }
        };
        self.opened += 1;
        let segment = Segment {
            mem,
            live: 0,
            volatile: 0,
            kept: 0,
            survivor: target == Target::Survivor,
            state: State::Open,
            opened: self.opened,
            max_deadline: 0,
        };
        let id = match self.vacant.pop() {
            Some(id) => {
                self.segments[id as usize] = segment;
                id
            }
            None => {
                // `max_segments` keeps every offset below the large-item bit.
                self.segments.push(segment);
                self.segments.len() as u32 - 1
            }
        };
        self.held += 1;
        Ok(id)
    }

    /// Closes an open segment: nothing is appended to it any more.
    fn close(&mut self, id: u32) {
        let segment = &mut self.segments[id as usize];
        debug_assert_eq!(segment.state, State::Open);
        segment.state = State::Closed;
        let live = segment.live as usize;
        self.closed += 1;
        self.closed_used += segment.mem.len();
        self.live_closed += live;
        self.futile = false;
        // A segment that is released at once enters and leaves.
        self.turn_enter(id);
        if live == 0 {
            self.release(id);
        }
    }

    /// Gives the memory of a segment without live entries back: to the
    /// spare if there is none, to the allocator otherwise.
    fn release(&mut self, id: u32) {
        if self.segments[id as usize].state == State::Closed {
            self.turn_leave(id);
        }
        let segment = &mut self.segments[id as usize];
        debug_assert_eq!(segment.live, 0);
        match segment.state {
            State::Open => {
                for open in &mut self.open {
                    if *open == id {
                        *open = NONE;
                    }
                }
            }
            State::Closed | State::Cleaning => {
                self.closed -= 1;
                self.closed_used -= segment.mem.len();
            }
            State::Vacant => unreachable!("a vacant segment was released"),
        }
        segment.state = State::Vacant;
        let mut mem = std::mem::take(&mut segment.mem);
        mem.clear();
        if self.spare.is_none() {
            self.spare = Some(mem);
        }
        self.vacant.push(id);
        self.held -= 1;
    }

    fn append_large(
        &mut self,
        size: usize,
        key: &[u8],
        value: &[u8],
        deadline_ms: Option<u64>,
    ) -> Result<ItemRef, StoreError> {
        // Large items count towards what the log may hold like segments do,
        // and leave the cleaner its segment.
        if !self.has_room(size, self.large_reserve()) && !self.may_exceed(size) {
            return Err(StoreError::OutOfMemory);
        }
        let mut block = Vec::new();
        block
            .try_reserve_exact(size)
            .map_err(|_| StoreError::OutOfMemory)?;
        item::append(&mut block, key, value, deadline_ms);
        let block = block.into_boxed_slice();
        self.large_bytes += size;
        self.large_count += 1;
        self.volatile_born(None, size, deadline_ms.is_some());
        let index = match self.large_vacant.pop() {
            Some(index) => {
                self.large[index as usize] = Some(block);
                u64::from(index)
            }
            None => {
                self.large.push(Some(block));
                self.large.len() as u64 - 1
            }
        };
        assert!(index < ItemRef::LARGE, "too many large items");
        Ok(ItemRef(ItemRef::LARGE | index))
    }

    /// Declares the entry at `item`, of `size` bytes, dead: the index no
    /// longer points at it.
    pub(crate) fn free(&mut self, item: ItemRef, size: usize) {
        if self.turn.evicts != Evicts::Nothing {
            self.turn.barren = false;
            self.turn_died(item);
        }
        if item.is_large() {
            let index = (item.0 & !ItemRef::LARGE) as usize;
            let block = self.large[index].take().expect("large item freed twice");
            debug_assert_eq!(block.len(), size);
            self.large_bytes -= block.len();
            self.large_count -= 1;
            self.large_vacant.push(index as u32);
            return;
        }
        let id = (item.0 >> self.shift) as u32;
        let segment = &mut self.segments[id as usize];
        debug_assert!(segment.live as usize >= size);
        segment.live -= size as u32;
        self.live -= size;
        self.futile = false;
        match segment.state {
            // Nothing in it is in use: give it up instead of letting it
            // fill with dead entries. The next append opens a new one, from
            // the spare memory this one leaves behind.
            State::Open => {
                if segment.live == 0 {
                    self.release(id);
                }
            }
            State::Closed => {
                self.live_closed -= size;
                if segment.live == 0 {
                    self.release(id);
                }
            }
            // The cleaner releases it, so that it does not lose its place.
            State::Cleaning => self.live_closed -= size,
            State::Vacant => unreachable!("an entry of a vacant segment was freed"),
        }
    }

    /// The bytes of an item. The slice starts at the item and may extend
    /// past its end (up to the last byte written to its segment).
    #[inline]
    pub(crate) fn bytes(&self, item: ItemRef) -> &[u8] {
        if item.is_large() {
            let index = (item.0 & !ItemRef::LARGE) as usize;
            return self.large[index].as_deref().expect("dangling large item");
        }
        let segment = &self.segments[(item.0 >> self.shift) as usize];
        &segment.mem[item.0 as usize & (self.segment_size - 1)..]
    }

    /// Starts loading the first two cache lines of an item: all of an item
    /// of up to 64 bytes wherever it starts. Reading an item reads its
    /// header first and finds the key and the value from it, so the second
    /// line would otherwise only be requested once the first has arrived.
    #[inline]
    pub(crate) fn prefetch(&self, item: ItemRef) {
        let bytes = self.bytes(item);
        crate::touch(bytes[0]);
        if let Some(&byte) = bytes.get(63) {
            crate::touch(byte);
        }
    }

    /// Writes an item over the one at `item`, which must have exactly the
    /// same size.
    pub(crate) fn write_in_place(
        &mut self,
        item: ItemRef,
        key: &[u8],
        value: &[u8],
        deadline_ms: Option<u64>,
    ) {
        if self.turn.evicts == Evicts::Nothing {
            item::write(self.bytes_mut(item), key, value, deadline_ms);
        } else {
            self.turn_died(item);
            item::write(self.bytes_mut(item), key, value, deadline_ms);
            self.turn_born(item);
            self.turn.barren &= self.turn.evicts == Evicts::All;
        }
        self.note_deadline(item, deadline_ms);
    }

    /// Replaces the deadline of the item at `item`, which must have one.
    pub(crate) fn set_deadline(&mut self, item: ItemRef, deadline_ms: u64) {
        item::set_deadline(self.bytes_mut(item), deadline_ms);
        self.note_deadline(item, Some(deadline_ms));
    }

    /// Sets the version of the item at `item`; see [`item::set_version`].
    #[inline]
    pub(crate) fn set_version(&mut self, item: ItemRef, version: u32) {
        item::set_version(self.bytes_mut(item), version);
    }

    /// Sets the tag of the item at `item`; see [`item::Tag`]. An item is a
    /// string when it has been written.
    #[inline]
    pub(crate) fn set_tag(&mut self, item: ItemRef, tag: item::Tag) {
        if self.turn.evicts == Evicts::Nothing {
            item::set_tag(self.bytes_mut(item), tag);
        } else {
            self.turn_died(item);
            item::set_tag(self.bytes_mut(item), tag);
            self.turn_born(item);
        }
    }

    /// Writes `bytes` over a part of the item at `item`, `at` bytes from
    /// its start.
    pub(crate) fn patch(&mut self, item: ItemRef, at: usize, bytes: &[u8]) {
        self.bytes_mut(item)[at..at + bytes.len()].copy_from_slice(bytes);
    }

    fn bytes_mut(&mut self, item: ItemRef) -> &mut [u8] {
        if item.is_large() {
            let index = (item.0 & !ItemRef::LARGE) as usize;
            return self.large[index]
                .as_deref_mut()
                .expect("dangling large item");
        }
        let segment = &mut self.segments[(item.0 >> self.shift) as usize];
        &mut segment.mem[item.0 as usize & (self.segment_size - 1)..]
    }

    /// Keeps the latest deadline of a segment up to date when one of its
    /// items is changed in place.
    fn note_deadline(&mut self, item: ItemRef, deadline_ms: Option<u64>) {
        if !item.is_large() {
            let segment = &mut self.segments[(item.0 >> self.shift) as usize];
            segment.max_deadline = segment.max_deadline.max(deadline_ms.unwrap_or(u64::MAX));
        }
    }

    // ---- The cleaner's side ----

    /// Bytes in closed segments that hold no live entry, their unused ends
    /// included.
    fn dead_closed(&self) -> usize {
        self.closed * self.segment_size - self.live_closed
    }

    /// `true` if the head cannot open another segment.
    fn out_of_segments(&self) -> bool {
        !self.has_room(self.segment_size, 1)
    }

    /// `true` if there is enough garbage to be worth cleaning.
    fn over_threshold(&self) -> bool {
        let dead = self.dead_closed();
        dead > (self.held * self.segment_size / DEAD_FRACTION).max(self.segment_size)
            // A full log that may evict makes room by that instead of
            // cleaning segments for the last of their garbage.
            || (self.turn.evicts == Evicts::Nothing
                && (self.out_of_segments() || self.starved)
                && dead >= self.max_item)
    }

    /// `true` if the cleaner has something to do right now: a segment it is
    /// in the middle of, enough garbage to pick one, or a search of the
    /// segment table to finish.
    pub(crate) fn pending(&self) -> bool {
        self.victim != NONE
            || self.scan_next != 0
            || (!self.futile && self.over_threshold())
            || self.eviction_pending()
    }

    /// `true` if a closed segment holds nothing but entries that have
    /// expired at `now_ms`: [`select`](Self::select) takes it whatever the
    /// amount of garbage, once its search gets there. Looks at the whole
    /// segment table.
    pub(crate) fn has_expired_segment(&self, now_ms: u64) -> bool {
        self.segments
            .iter()
            .any(|segment| segment.state == State::Closed && segment.max_deadline < now_ms)
    }

    /// Looks for a segment to clean and makes it the one being cleaned.
    ///
    /// Examines entries of the segment table, charging `budget` for each,
    /// and continues where the previous call stopped. A segment whose
    /// entries have all expired at `now_ms` is taken as soon as it is seen
    /// (only looked for with `expiring`: there are keys with a deadline at
    /// all). Otherwise, once the whole table has been seen and there is
    /// enough garbage, the segment with the best benefit-to-cost ratio is
    /// taken.
    pub(crate) fn select(&mut self, now_ms: u64, expiring: bool, budget: &mut usize) -> bool {
        debug_assert_eq!(self.victim, NONE);
        let wanted = !self.futile && self.over_threshold();
        if !wanted && !expiring {
            self.scan_next = 0;
            self.best = None;
            return false;
        }
        while *budget > 0 && (self.scan_next as usize) < self.segments.len() {
            let id = self.scan_next;
            self.scan_next += 1;
            *budget = budget.saturating_sub(SCAN_COST);
            let segment = &self.segments[id as usize];
            if segment.state != State::Closed {
                continue;
            }
            if expiring && segment.max_deadline < now_ms {
                self.begin_cleaning(id);
                return true;
            }
            if let Some(score) = self.score(segment)
                && self.best.is_none_or(|(best, _)| score > best)
            {
                self.best = Some((score, id));
            }
        }
        if (self.scan_next as usize) < self.segments.len() {
            return false;
        }
        // The whole table has been seen.
        self.scan_next = 0;
        let best = self.best.take();
        if !wanted {
            return false;
        }
        match best {
            // The candidate may have changed since it was seen.
            Some((_, id)) if self.segments[id as usize].state == State::Closed => {
                if self.score(&self.segments[id as usize]).is_some() {
                    self.begin_cleaning(id);
                    return true;
                }
                false
            }
            Some(_) => false,
            None => {
                self.futile = true;
                false
            }
        }
    }

    /// The benefit-to-cost ratio of cleaning a closed segment, or `None` if
    /// it would free too little to be sure of making progress: the entries
    /// that are copied can lose up to one item's worth of space at the end
    /// of a survivor segment.
    fn score(&self, segment: &Segment) -> Option<f64> {
        let live = segment.live as usize;
        let dead = self.segment_size - live;
        if dead < self.max_item {
            return None;
        }
        let age = self.opened - segment.opened;
        Some(dead as f64 * age as f64 / live as f64)
    }

    fn begin_cleaning(&mut self, id: u32) {
        self.turn_leave(id);
        self.segments[id as usize].state = State::Cleaning;
        self.victim = id;
        self.victim_at = 0;
    }

    /// `true` while a segment is being cleaned.
    pub(crate) fn cleaning(&self) -> bool {
        self.victim != NONE
    }

    /// The next entry of the segment being cleaned that the walk has not
    /// looked at, or `None` if it has reached the end or no live entry is
    /// left in the segment.
    pub(crate) fn victim_entry(&self) -> Option<ItemRef> {
        let segment = &self.segments[self.victim as usize];
        if segment.live == 0 || self.victim_at >= segment.mem.len() {
            return None;
        }
        Some(ItemRef(
            (u64::from(self.victim) << self.shift) | self.victim_at as u64,
        ))
    }

    /// The entry after the one at `entry`, of `size` bytes, in the segment
    /// being cleaned, if there is one.
    pub(crate) fn entry_after(&self, entry: ItemRef, size: usize) -> Option<ItemRef> {
        let at = (entry.0 as usize & (self.segment_size - 1)) + size;
        let end = self.segments[self.victim as usize].mem.len();
        (at < end).then_some(ItemRef(entry.0 + size as u64))
    }

    /// Moves the walk past an entry of `size` bytes.
    pub(crate) fn victim_advance(&mut self, size: usize) {
        self.victim_at += size;
    }

    /// Releases the segment being cleaned once the walk is through with it.
    /// Returns `false`, and changes nothing, if entries are left to look at.
    pub(crate) fn finish_victim(&mut self) -> bool {
        if self.victim_entry().is_some() {
            return false;
        }
        let id = self.victim;
        // Every entry has been looked at, and every one the index pointed at
        // has been moved or dropped.
        assert_eq!(
            self.segments[id as usize].live, 0,
            "live entries are left in a cleaned segment"
        );
        self.victim = NONE;
        self.release(id);
        true
    }

    /// The cleaner could not get memory for a survivor segment: it is not
    /// [`pending`](Self::pending) again until something has been freed.
    pub(crate) fn stall(&mut self) {
        self.futile = true;
        if self.victim != NONE {
            // Give the segment back to the pool of candidates; the entries
            // already moved out of it are simply dead now.
            self.segments[self.victim as usize].state = State::Closed;
            let id = self.victim;
            self.victim = NONE;
            self.turn_enter(id);
            if self.segments[id as usize].live == 0 {
                self.release(id);
            }
        }
    }

    // ---- Accounting ----

    /// Figures about the segments of the log.
    pub(crate) fn stats(&self) -> LogStats {
        let open_used: usize = self
            .open
            .iter()
            .filter(|&&id| id != NONE)
            .map(|&id| self.segments[id as usize].mem.len())
            .sum();
        let dead_closed_bytes = self.closed_used - self.live_closed;
        let dead_tail_bytes = self.closed * self.segment_size - self.closed_used;
        let dead_open_bytes = open_used - (self.live - self.live_closed);
        LogStats {
            live_bytes: self.live,
            dead_bytes: dead_closed_bytes + dead_tail_bytes + dead_open_bytes,
            dead_closed_bytes,
            dead_tail_bytes,
            dead_open_bytes,
            segments: self.held + usize::from(self.spare.is_some()),
            segment_size: self.segment_size,
        }
    }

    /// How many more bytes of items the log is sure to take under its
    /// limit, in the unit of [`need`](Self::need); see
    /// [`Engine::free_bytes`](crate::Engine::free_bytes), which also says
    /// why this is a lower bound.
    pub(crate) fn free_bytes(&self) -> usize {
        self.usable()
            .saturating_sub(self.large_bytes + self.need(self.live))
    }

    /// [`free_bytes`](Self::free_bytes) of an empty log. Kept back are the
    /// segment of the cleaner and the two open segments, of which nothing is
    /// known to be usable by the next item.
    pub(crate) fn usable(&self) -> usize {
        (self.max_segments - 3).saturating_mul(self.segment_size)
    }

    /// What `size` bytes of items take from [`free_bytes`](Self::free_bytes):
    /// their share of segments in which just under one item's worth
    /// (`max_item - 1` bytes) is dead or unwritten, which is as empty as
    /// the cleaner can leave a segment. That is `size * segment_size /
    /// (segment_size - max_item + 1)`, rounded up.
    pub(crate) fn need(&self, size: usize) -> usize {
        let lost = self.max_item - 1;
        size + (size * lost).div_ceil(self.segment_size - lost)
    }

    /// Makes the cleaner's next search for a segment start from the
    /// beginning of the table, with nothing remembered from an earlier one:
    /// neither a candidate nor that there was none. A search that is spread
    /// over several calls can end without a candidate although a segment it
    /// had already looked at has since become one. Does nothing while a
    /// segment is being cleaned.
    pub(crate) fn search_afresh(&mut self) {
        if self.victim == NONE {
            self.scan_next = 0;
            self.best = None;
            self.futile = false;
        }
    }

    /// Bytes the segments and the large items take of the limit. When this
    /// goes down there is room that was not there before.
    pub(crate) fn taken(&self) -> usize {
        self.held * self.segment_size + self.large_bytes
    }

    /// Bytes held by the segments (including the spare one) and the table
    /// that describes them.
    pub(crate) fn segment_bytes(&self) -> usize {
        (self.held + usize::from(self.spare.is_some())) * (self.segment_size + ALLOC_OVERHEAD)
            + self.segments.capacity() * size_of::<Segment>()
            + self.vacant.capacity() * size_of::<u32>()
            + self.turn_bytes()
    }

    /// Bytes held by large items, including their table.
    pub(crate) fn large_bytes(&self) -> usize {
        self.large_bytes
            + self.large_count * ALLOC_OVERHEAD
            + self.large.capacity() * size_of::<Option<Box<[u8]>>>()
            + self.large_vacant.capacity() * size_of::<u32>()
    }
}

#[cfg(test)]
impl Log {
    /// Segments that hold memory, not counting the spare one.
    pub(crate) fn held_segments(&self) -> usize {
        self.held
    }

    /// Lowers what a reference can address to `segments`, so that a test can
    /// reach the point where the segment table cannot grow.
    pub(crate) fn set_addressable(&mut self, segments: usize) {
        assert!(segments >= self.segments.len() && segments >= 4);
        self.probe.addressable = Some(segments);
        self.max_segments = self.max_segments.min(segments);
    }

    /// Number of appends that the limit had no room for and that were
    /// made with the limit lifted.
    pub(crate) fn exceeding(&self) -> u64 {
        self.probe.exceeding
    }

    /// The live bytes of every segment that holds memory.
    pub(crate) fn live_per_segment(&self) -> Vec<usize> {
        self.segments
            .iter()
            .filter(|segment| segment.state != State::Vacant)
            .map(|segment| segment.live as usize)
            .collect()
    }

    /// Verifies the log against the complete list of references the index
    /// holds: every reference points at the start of a well-formed entry,
    /// no two share one, and every counter equals a recount.
    pub(crate) fn check(&self, refs: &[ItemRef]) {
        use crate::item::Item;

        // Walk every segment: the entries, dead or alive, follow each other
        // without gaps up to the bump pointer. They are in the order of
        // their references: no table to look them up in, which was most of
        // the work under Miri. With each its size, and whether it was seen.
        let mut entries: Vec<(u64, usize, bool)> = Vec::new();
        let mut held = 0;
        let mut closed = 0;
        let mut closed_used = 0;
        for (id, segment) in self.segments.iter().enumerate() {
            if segment.state == State::Vacant {
                assert!(segment.mem.is_empty() && segment.mem.capacity() == 0);
                assert!(self.vacant.contains(&(id as u32)));
                continue;
            }
            held += 1;
            closed += usize::from(segment.state != State::Open);
            if segment.state != State::Open {
                closed_used += segment.mem.len();
            }
            assert_eq!(segment.mem.capacity(), self.segment_size);
            assert_eq!(
                segment.state == State::Open,
                self.open.contains(&(id as u32)),
                "segment {id}"
            );
            assert_eq!(
                segment.state == State::Cleaning,
                self.victim == id as u32,
                "segment {id}"
            );
            let mut at = 0;
            while at < segment.mem.len() {
                let size = Item::parse(&segment.mem[at..]).size();
                assert!(size <= self.max_item, "segment {id}: entry of {size} bytes");
                assert!(
                    at + size <= segment.mem.len(),
                    "segment {id}: the entry at {at} runs past the bump pointer"
                );
                entries.push((((id as u64) << self.shift) | at as u64, size, false));
                at += size;
            }
        }
        assert_eq!(held, self.held);
        assert_eq!(closed, self.closed);
        assert_eq!(closed_used, self.closed_used);
        assert_eq!(self.vacant.len() + held, self.segments.len());
        let limit = self.max_segments * self.segment_size;
        match self.beyond {
            Beyond::No => assert!(self.taken() <= limit),
            // And a segment for the cleaner to copy to.
            Beyond::Loaded => assert!(self.taken() <= self.most_loaded() + self.segment_size),
            Beyond::Lifted => {}
        }
        if self.beyond != Beyond::Lifted {
            assert!(self.live + self.large_bytes <= limit, "too much is live");
        }
        assert!(self.segments.len() <= self.addressable());

        let mut live = vec![0usize; self.segments.len()];
        let mut seen = vec![false; self.large.len()];
        let mut large = 0;
        for &item in refs {
            if item.is_large() {
                let index = (item.0 & !ItemRef::LARGE) as usize;
                let seen = std::mem::replace(&mut seen[index], true);
                assert!(!seen, "two index entries share an item");
                let block = self.large[index].as_deref().expect("dangling large item");
                assert_eq!(Item::parse(block).size(), block.len());
                assert!(block.len() > self.max_item);
                large += 1;
                continue;
            }
            let at = entries
                .binary_search_by_key(&item.raw(), |entry| entry.0)
                .unwrap_or_else(|_| panic!("{item:?} does not point at an entry of the log"));
            let (_, size, seen) = &mut entries[at];
            assert!(!*seen, "two index entries share an item");
            *seen = true;
            live[(item.0 >> self.shift) as usize] += *size;
        }
        assert_eq!(large, self.large_count);
        assert_eq!(
            self.large.iter().filter(|block| block.is_some()).count(),
            self.large_count
        );

        let mut live_closed = 0;
        for (id, segment) in self.segments.iter().enumerate() {
            assert_eq!(
                segment.live as usize, live[id],
                "live bytes of segment {id} ({:?})",
                segment.state
            );
            match segment.state {
                State::Vacant | State::Cleaning => {}
                // An emptied segment is released at once.
                State::Open | State::Closed => {
                    assert!(segment.live > 0, "segment {id} is empty");
                }
            }
            if matches!(segment.state, State::Closed | State::Cleaning) {
                live_closed += live[id];
            }
        }
        assert_eq!(live.iter().sum::<usize>(), self.live);
        assert_eq!(live_closed, self.live_closed);

        // The parts of the dead bytes, recounted segment by segment.
        let (mut dead_closed, mut dead_tail, mut dead_open) = (0, 0, 0);
        for (id, segment) in self.segments.iter().enumerate() {
            match segment.state {
                State::Vacant => {}
                State::Open => dead_open += segment.mem.len() - live[id],
                State::Closed | State::Cleaning => {
                    dead_closed += segment.mem.len() - live[id];
                    dead_tail += self.segment_size - segment.mem.len();
                }
            }
        }
        let stats = self.stats();
        assert_eq!(
            (
                stats.dead_closed_bytes,
                stats.dead_tail_bytes,
                stats.dead_open_bytes
            ),
            (dead_closed, dead_tail, dead_open)
        );
        assert_eq!(stats.dead_bytes, dead_closed + dead_tail + dead_open);
        self.check_turn(refs);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::item::{Item, item_size};

    const SEGMENT: usize = 4096;

    fn value(len: usize, byte: u8) -> Vec<u8> {
        vec![byte; len]
    }

    /// Appends an item of exactly `size` bytes (no deadline) with a key that
    /// tells it apart.
    fn put(log: &mut Log, id: u32, size: usize) -> ItemRef {
        let key = id.to_le_bytes();
        let value = value(size - item_size(key.len(), 0, false), id as u8);
        let item = log.append(Target::Head, &key, &value, None).unwrap();
        assert_eq!(Item::parse(log.bytes(item)).size(), size);
        item
    }

    fn check_item(log: &Log, item: ItemRef, id: u32, size: usize) {
        let parsed = Item::parse(log.bytes(item));
        assert_eq!(parsed.key(), id.to_le_bytes());
        assert_eq!(parsed.size(), size);
        assert!(parsed.value().iter().all(|&b| b == id as u8));
    }

    #[test]
    fn items_are_packed_without_padding() {
        let mut log = Log::new(SEGMENT, usize::MAX);
        assert_eq!(log.max_item(), 512);
        let sizes = [13usize, 64, 65, 17, 100, 12];
        let mut expected = 0;
        for (id, &size) in sizes.iter().enumerate() {
            let item = put(&mut log, id as u32, size);
            assert_eq!(item.raw(), expected);
            expected += size as u64;
        }
        let stats = log.stats();
        assert_eq!(stats.live_bytes, expected as usize);
        assert_eq!(stats.dead_bytes, 0);
        assert_eq!(log.held_segments(), 1);
    }

    #[test]
    fn a_full_segment_is_closed_and_an_emptied_one_released() {
        let mut log = Log::new(SEGMENT, usize::MAX);
        let per_segment = SEGMENT / 64;
        let segments = 10;
        let items: Vec<ItemRef> = (0..segments * per_segment)
            .map(|id| put(&mut log, id as u32, 64))
            .collect();
        assert_eq!(log.held_segments(), segments);
        log.check(&items);
        for (id, &item) in items.iter().enumerate() {
            check_item(&log, item, id as u32, 64);
        }
        let full = log.segment_bytes();

        // Free all but one entry of every segment: nothing can be released,
        // and what was freed is counted as dead.
        let mut kept = Vec::new();
        for (id, &item) in items.iter().enumerate() {
            if id % per_segment == 0 {
                kept.push(item);
            } else {
                log.free(item, 64);
            }
        }
        assert_eq!(log.held_segments(), segments);
        assert_eq!(log.segment_bytes(), full);
        log.check(&kept);
        let stats = log.stats();
        assert_eq!(stats.live_bytes, segments * 64);
        assert_eq!(stats.dead_bytes, segments * (SEGMENT - 64));

        // The last entry of each segment releases it, the head included; one
        // is kept as a spare.
        for &item in &kept {
            log.free(item, 64);
        }
        log.check(&[]);
        assert_eq!(log.held_segments(), 0);
        let stats = log.stats();
        assert_eq!(
            (stats.live_bytes, stats.dead_bytes, stats.segments),
            (0, 0, 1)
        );

        // New segments reuse the spare memory and the vacant table entries.
        let table = log.segments.len();
        let again: Vec<ItemRef> = (0..segments * per_segment)
            .map(|id| put(&mut log, id as u32, 64))
            .collect();
        assert_eq!(log.segments.len(), table);
        log.check(&again);
    }

    /// The dead bytes are reported by where they are: entries in closed
    /// segments, the unused ends of closed segments, and entries in the
    /// open segments. The three add up to the total.
    #[test]
    fn dead_bytes_are_split_by_where_they_are() {
        let mut log = Log::new(SEGMENT, usize::MAX);
        // 40 items of 100 bytes fill a segment and leave 96 bytes unused.
        let per_segment = SEGMENT / 100;
        let tail = SEGMENT - per_segment * 100;
        let parts = |log: &Log| {
            let stats = log.stats();
            assert_eq!(
                stats.dead_bytes,
                stats.dead_closed_bytes + stats.dead_tail_bytes + stats.dead_open_bytes
            );
            (
                stats.dead_closed_bytes,
                stats.dead_tail_bytes,
                stats.dead_open_bytes,
            )
        };
        assert_eq!(parts(&log), (0, 0, 0));

        // Two full segments and ten items in a third, which is open.
        let mut items: Vec<Option<ItemRef>> = (0..2 * per_segment + 10)
            .map(|id| Some(put(&mut log, id as u32, 100)))
            .collect();
        let live = |items: &[Option<ItemRef>]| items.iter().flatten().copied().collect::<Vec<_>>();
        // Nothing was freed: the only bytes without an item are the ends
        // of the two closed segments. The unwritten rest of the open one is
        // not counted at all.
        assert_eq!(parts(&log), (0, 2 * tail, 0));
        assert_eq!(log.stats().live_bytes, (2 * per_segment + 10) * 100);

        // An entry of a closed segment dies.
        log.free(items[3].take().unwrap(), 100);
        assert_eq!(parts(&log), (100, 2 * tail, 0));
        // Two entries of the open segment die.
        for id in [2 * per_segment, 2 * per_segment + 4] {
            log.free(items[id].take().unwrap(), 100);
        }
        assert_eq!(parts(&log), (100, 2 * tail, 200));
        log.check(&live(&items));

        // The open segment fills up and is closed: its dead entries are now
        // within the cleaner's reach, and its end is one more tail.
        for id in 0..per_segment - 10 + 1 {
            items.push(Some(put(&mut log, 1_000 + id as u32, 100)));
        }
        assert_eq!(parts(&log), (300, 3 * tail, 0));
        log.check(&live(&items));

        // A closed segment that loses its last entry is released, and its
        // dead entries and its tail go with it.
        for item in &mut items[..per_segment] {
            if let Some(item) = item.take() {
                log.free(item, 100);
            }
        }
        assert_eq!(parts(&log), (200, 2 * tail, 0));
        log.check(&live(&items));

        // The segment the cleaner is emptying still counts as closed: what
        // has been moved out of it is dead there until it is released.
        let mut budget = usize::MAX;
        for item in &mut items[per_segment + 1..2 * per_segment] {
            log.free(item.take().unwrap(), 100);
        }
        assert!(log.select(0, false, &mut budget), "nothing to clean");
        let victim = log.victim_entry().unwrap();
        assert_eq!(Some(victim), items[per_segment]);
        let before = parts(&log);
        let copy = log.relocate(victim, 100, None).unwrap();
        log.free(victim, 100);
        items[per_segment] = Some(copy);
        assert_eq!(parts(&log), (before.0 + 100, before.1, 0));
        log.victim_advance(SEGMENT);
        assert!(log.finish_victim());
        // The other closed segment (two dead entries) is left, and the copy
        // sits in the survivor segment, which is open.
        assert_eq!(parts(&log), (200, tail, 0));
        log.check(&live(&items));
    }

    /// Large items count towards what the log may hold, and leave the
    /// cleaner its segment like the head does.
    #[test]
    fn large_items_count_towards_the_limit() {
        const MAX: usize = 6;
        let mut log = Log::new(SEGMENT, MAX);
        let large = |log: &mut Log, id: u32| {
            let key = id.to_le_bytes();
            let value = value(1_000 - item_size(key.len(), 0, false), id as u8);
            log.append(Target::Head, &key, &value, None)
        };
        // 1000-byte items are large here; twenty of them fit under five
        // segments' worth, the sixth being the cleaner's.
        let mut items = Vec::new();
        let refused = loop {
            match large(&mut log, items.len() as u32) {
                Ok(item) => items.push(item),
                Err(error) => break error,
            }
        };
        assert_eq!(refused, StoreError::OutOfMemory);
        assert_eq!(items.len(), (MAX - 1) * SEGMENT / 1_000);
        assert_eq!(log.held_segments(), 0);
        // No room for a segment either.
        let small = |log: &mut Log| log.append(Target::Head, b"small", b"value", None);
        assert_eq!(small(&mut log), Err(StoreError::OutOfMemory));
        log.check(&items);

        // Freeing large items makes room for a segment...
        for _ in 0..4 {
            log.free(items.pop().unwrap(), 1_000);
        }
        let item = small(&mut log).unwrap();
        assert_eq!(log.held_segments(), 1);
        // ...and what the segment took cannot be taken by large items.
        assert_eq!(large(&mut log, 100), Err(StoreError::OutOfMemory));
        items.push(item);
        log.check(&items);
    }

    /// An append that is refused sets the cleaner on whatever garbage
    /// there is, also when the log is not out of segments: a large item
    /// needs more room than one segment.
    #[test]
    fn a_refused_append_sets_the_cleaner_on_any_garbage() {
        const MAX: usize = 9;
        let mut log = Log::new(SEGMENT, MAX);
        // Seven segments, six of them closed, with 12 of their 64 items
        // dead: more than a segment's worth of garbage in all, but less
        // than a fifth of the log, so the cleaner leaves it alone.
        let mut live = sparse(&mut log, 7, 52);
        assert_eq!(log.held_segments(), 7);
        assert_eq!(log.stats().dead_closed_bytes, 6 * 12 * 64);
        assert!(!log.pending());
        // The log could open two more segments, but this item needs more
        // than one segment's worth next to the cleaner's.
        assert!(!log.out_of_segments());
        let large = |log: &mut Log| log.append(Target::Head, b"large", &value(6_000, 1), None);
        assert_eq!(large(&mut log), Err(StoreError::OutOfMemory));
        assert!(log.pending(), "the cleaner does not go after the garbage");

        let mut cleaned = 0;
        while log.pending() {
            let mut budget = usize::MAX;
            if log.select(0, false, &mut budget) {
                clean_victim(&mut log, &mut live);
                cleaned += 1;
            }
        }
        assert_eq!(cleaned, 6);
        assert_eq!(log.held_segments(), 6);
        assert_eq!(log.stats().dead_closed_bytes, 0);
        // Now it fits, and with that the cleaner is back to its threshold.
        let item = large(&mut log).unwrap();
        assert!(!log.pending());
        let mut refs: Vec<ItemRef> = live.iter().map(|&(item, _)| item).collect();
        refs.push(item);
        log.check(&refs);
    }

    #[test]
    fn large_items_have_blocks_of_their_own() {
        let mut log = Log::new(SEGMENT, usize::MAX);
        let small = put(&mut log, 1, 512);
        let a = put(&mut log, 2, 513);
        let b = put(&mut log, 3, 60_000);
        assert!(!small.is_large() && a.is_large() && b.is_large());
        assert_eq!(log.bytes(a).len(), 513);
        check_item(&log, a, 2, 513);
        check_item(&log, b, 3, 60_000);
        assert!(log.large_bytes() >= 513 + 60_000);
        log.check(&[small, a, b]);

        log.free(a, 513);
        // The vacant table entry is reused.
        let c = put(&mut log, 4, 5_000);
        assert_eq!(c, a);
        check_item(&log, b, 3, 60_000);
        log.free(b, 60_000);
        log.free(c, 5_000);
        log.free(small, 512);
        log.check(&[]);
        assert_eq!(log.large_bytes, 0);
    }

    #[test]
    fn writing_in_place_keeps_the_entry_and_raises_the_latest_deadline() {
        let mut log = Log::new(SEGMENT, usize::MAX);
        let item = log
            .append(Target::Head, b"key", b"value", Some(100))
            .unwrap();
        assert_eq!(log.segments[0].max_deadline, 100);
        log.write_in_place(item, b"key", b"other", Some(50));
        assert_eq!(log.segments[0].max_deadline, 100);
        log.set_deadline(item, 300);
        assert_eq!(log.segments[0].max_deadline, 300);
        let parsed = Item::parse(log.bytes(item));
        assert_eq!(
            (parsed.key(), parsed.value(), parsed.deadline_ms()),
            (&b"key"[..], &b"other"[..], Some(300))
        );
        // Dropping the deadline while keeping the size: 8 bytes more value.
        log.write_in_place(item, b"key", b"other-1234567", None);
        assert_eq!(log.segments[0].max_deadline, u64::MAX);
        assert_eq!(log.stats().dead_bytes, 0);
        log.check(&[item]);
    }

    /// Fills `segments` segments with 64-byte items and frees all but
    /// `keep` of the items of each. Returns what is left.
    fn sparse(log: &mut Log, segments: usize, keep: usize) -> Vec<(ItemRef, u32)> {
        let per_segment = SEGMENT / 64;
        let mut kept = Vec::new();
        for id in 0..(segments * per_segment) as u32 {
            let item = put(log, id, 64);
            if (id as usize % per_segment) < keep {
                kept.push((item, id));
            } else {
                log.free(item, 64);
            }
        }
        kept
    }

    /// Moves every live entry of the segment being cleaned, as the engine
    /// does, given what is live.
    fn clean_victim(log: &mut Log, live: &mut [(ItemRef, u32)]) {
        while let Some(entry) = log.victim_entry() {
            let size = Item::parse(log.bytes(entry)).size();
            if let Some(slot) = live.iter_mut().find(|(item, _)| *item == entry) {
                slot.0 = log.relocate(entry, size, None).unwrap();
                log.free(entry, size);
            }
            log.victim_advance(size);
        }
        assert!(log.finish_victim());
    }

    #[test]
    fn the_cleaner_starts_above_the_threshold_and_stops_below_it() {
        let mut log = Log::new(SEGMENT, usize::MAX);
        // 20 segments, one item in eight still live.
        let mut live = sparse(&mut log, 20, 8);
        assert!(log.pending());
        let before = log.held_segments();
        let mut rounds = 0;
        let mut budget = usize::MAX;
        while log.select(0, false, &mut budget) {
            clean_victim(&mut log, &mut live);
            rounds += 1;
        }
        assert!(!log.pending());
        assert!(rounds >= 14, "{rounds} segments were cleaned");
        let refs: Vec<ItemRef> = live.iter().map(|&(item, _)| item).collect();
        log.check(&refs);
        for &(item, id) in &live {
            check_item(&log, item, id, 64);
        }
        // What is left is within the threshold: dead bytes are at most a
        // fifth of what the log holds, or one segment.
        let stats = log.stats();
        let held = log.held_segments();
        assert!(held < before / 2, "{held} segments of {before}");
        assert!(stats.dead_bytes <= (held * SEGMENT / 5).max(SEGMENT) + 2 * SEGMENT);

        // Below the threshold nothing is picked.
        let mut log = Log::new(SEGMENT, usize::MAX);
        let _live = sparse(&mut log, 20, 60);
        assert!(!log.pending());
        let mut budget = usize::MAX;
        assert!(!log.select(0, false, &mut budget));
    }

    #[test]
    fn the_emptier_and_the_older_segment_is_cleaned_first() {
        let mut log = Log::new(SEGMENT, usize::MAX);
        let per_segment = (SEGMENT / 64) as u32;
        // Segment 0 keeps 40 of 64 items, segment 1 keeps 8, segments 2..8
        // keep 40 again.
        let mut live = Vec::new();
        for id in 0..8 * per_segment {
            let item = put(&mut log, id, 64);
            let keep = if id / per_segment == 1 { 8 } else { 40 };
            if id % per_segment < keep {
                live.push((item, id));
            } else {
                log.free(item, 64);
            }
        }
        let mut budget = usize::MAX;
        assert!(log.select(0, false, &mut budget));
        assert_eq!(log.victim, 1, "the emptiest segment goes first");
        clean_victim(&mut log, &mut live);
        // Of equally full segments, the oldest goes first.
        assert!(log.select(0, false, &mut budget));
        assert_eq!(log.victim, 0);
    }

    #[test]
    fn a_segment_whose_entries_have_all_expired_is_taken_first() {
        let mut log = Log::new(SEGMENT, usize::MAX);
        let mut refs = Vec::new();
        // Three full segments: deadlines up to 10, no deadline, up to 30.
        for (segment, deadline) in [Some(10u64), None, Some(30)].into_iter().enumerate() {
            for i in 0..SEGMENT / 64 {
                let key = [segment as u8, i as u8, 0, 0];
                let value = value(64 - item_size(4, 0, deadline.is_some()), 7);
                let deadline = deadline.map(|d| d - (i as u64 % 3));
                refs.push(log.append(Target::Head, &key, &value, deadline).unwrap());
            }
        }
        // Close the third segment.
        refs.push(log.append(Target::Head, b"last", b"", None).unwrap());
        log.check(&refs);
        assert!(!log.pending(), "nothing is dead");
        let mut budget = usize::MAX;
        assert!(!log.select(10, true, &mut budget), "none has expired yet");
        assert!(log.select(11, true, &mut budget));
        assert_eq!(log.victim, 0);
        // Without keys that have a deadline the table is not even looked at.
        log.stall();
        assert!(!log.select(1_000, false, &mut budget));
        assert!(log.select(31, true, &mut budget));
        assert_eq!(log.victim, 0);
        // The search goes on behind the segment it took; the one without
        // deadlines is skipped.
        log.stall();
        assert!(log.select(31, true, &mut budget));
        assert_eq!(log.victim, 2);
    }

    #[test]
    fn the_search_for_a_segment_is_spread_over_calls() {
        let mut log = Log::new(SEGMENT, usize::MAX);
        let _live = sparse(&mut log, 40, 8);
        let mut calls = 0;
        loop {
            calls += 1;
            let mut budget = 4 * SCAN_COST;
            if log.select(0, false, &mut budget) {
                break;
            }
            assert_eq!(budget, 0);
        }
        assert!(calls >= 10, "the table was seen in {calls} calls");
    }

    #[test]
    fn the_last_segment_is_kept_for_the_cleaner() {
        const MAX: usize = 6;
        let mut log = Log::new(SEGMENT, MAX);
        let per_segment = SEGMENT / 64;
        let mut live = Vec::new();
        let mut id = 0u32;
        // Fill the log until an append is refused.
        let refused = loop {
            let key = id.to_le_bytes();
            let value = value(64 - item_size(4, 0, false), id as u8);
            match log.append(Target::Head, &key, &value, None) {
                Ok(item) => live.push((item, id)),
                Err(error) => break error,
            }
            id += 1;
        };
        assert_eq!(refused, StoreError::OutOfMemory);
        assert_eq!(log.held_segments(), MAX - 1);
        assert_eq!(live.len(), (MAX - 1) * per_segment);
        let refs = |live: &[(ItemRef, u32)]| live.iter().map(|&(item, _)| item).collect::<Vec<_>>();
        log.check(&refs(&live));
        // Nothing is dead: the cleaner has nothing to do either, and says so.
        let mut budget = usize::MAX;
        assert!(!log.select(0, false, &mut budget));
        assert!(!log.pending());

        // Free an eighth of every segment: far below the usual threshold,
        // but the log is out of segments, so the cleaner goes to work, using
        // the segment that was kept for it.
        let mut kept = Vec::new();
        for (item, id) in live {
            if id as usize % per_segment < 8 {
                log.free(item, 64);
            } else {
                kept.push((item, id));
            }
        }
        let mut live = kept;
        assert!(log.pending());
        let mut rounds = 0;
        while log.pending() {
            let mut budget = usize::MAX;
            if log.select(0, false, &mut budget) {
                clean_victim(&mut log, &mut live);
                assert!(log.held_segments() <= MAX);
                rounds += 1;
            }
        }
        assert!(rounds >= 2);
        log.check(&refs(&live));
        // Appends succeed again.
        for id in 0..(per_segment / 2) as u32 {
            live.push((put(&mut log, 1_000_000 + id, 64), 1_000_000 + id));
        }
        for &(item, id) in &live {
            check_item(&log, item, id, 64);
        }
        log.check(&refs(&live));
    }

    /// Random appends and frees against a list of what is live.
    #[test]
    fn random_churn_keeps_entries_apart() {
        let mut log = Log::new(SEGMENT, usize::MAX);
        let mut live: Vec<(ItemRef, u32, usize)> = Vec::new();
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let sizes = [12usize, 13, 24, 64, 200, 511, 512, 513, 5_000];
        let rounds = if cfg!(miri) { 400 } else { 20_000 };
        for round in 0..rounds {
            // Phases of growth and of shrinking down to nothing.
            let grow = (round / 500) % 2 == 0;
            if (next() % 100 < if grow { 70 } else { 25 }) || live.is_empty() {
                let size = sizes[(next() % sizes.len() as u64) as usize];
                let item = put(&mut log, round, size);
                live.push((item, round, size));
            } else {
                let (item, id, size) = live.swap_remove((next() % live.len() as u64) as usize);
                check_item(&log, item, id, size);
                log.free(item, size);
            }
            if round % 256 == 0 {
                let refs: Vec<ItemRef> = live.iter().map(|entry| entry.0).collect();
                log.check(&refs);
            }
        }
        for &(item, id, size) in &live {
            check_item(&log, item, id, size);
        }
        for (item, _, size) in live {
            log.free(item, size);
        }
        log.check(&[]);
        assert_eq!(log.held_segments(), 0);
        assert_eq!(log.stats().dead_bytes, 0);
    }
}
