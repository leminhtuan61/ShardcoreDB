//! The hash index of one shard: a directory of small Swiss tables.
//!
//! # Structure
//!
//! ```text
//! directory (2^global_depth entries, indexed by the top bits of the hash)
//!   ├─► segment A   depth 2   covers hashes 00…
//!   ├─► segment B   depth 2   covers hashes 01…
//!   ├─► segment C   depth 1   covers hashes 1…
//!   └─► segment C
//! ```
//!
//! This is extendible hashing with a Swiss table in every segment. A segment
//! of *depth* `d` owns all hashes sharing one `d`-bit prefix and is referenced
//! by `2^(global_depth - d)` consecutive directory entries.
//!
//! A segment is a flat array of groups of 8 slots. Per slot it stores:
//!
//! * one control byte: `EMPTY`, `DELETED`, or the 7-bit tag of the hash;
//! * one 8-byte word: 40 bits of [`ItemRef`] and a 24-bit *window* of the hash.
//!
//! So an occupied slot costs 9 bytes, and 31 bits of the hash are available
//! without touching the item itself. A lookup compares tags eight at a time
//! (SWAR on the control word) and then the window, so it virtually never
//! follows a reference to the wrong item.
//!
//! The control words of a segment are kept together, apart from the slot
//! words: a lookup of a key that is not there, and the probe of an insert,
//! read only the control words, which take 1/9 of the index and are the part
//! most likely to be in a cache. A lookup that finds its key reads a control
//! word and then a slot word, one after the other. A caller with a batch of
//! keys can start loading both at once with [`Index::prefetch`], since the
//! slot words of a key's home group are known from the hash alone.
//!
//! # Growth
//!
//! A full segment never causes work outside itself (apart from the directory
//! doubling, which copies 4 bytes per segment):
//!
//! 1. Below the maximum size it is rebuilt in place, 1/8 larger. Group counts
//!    are arbitrary (not powers of two): the home group is picked by
//!    multiply-shift from the window. Growing in small steps keeps the load
//!    factor between roughly 0.75 and 0.875 at every table size, instead of
//!    the 0.44–0.875 sawtooth of doubling.
//! 2. At the maximum size it splits in two by the next hash bit, and the two
//!    halves are sized to their contents.
//!
//! Both operations redistribute entries using the stored window, without
//! reading the keys: no cache misses into the log. The window covers hash
//! bits `[base, base + 24)`. The first `depth - base` of them are the part of
//! the segment's prefix that the window overlaps, the rest position the entry
//! inside the segment. Each split consumes one bit, so after
//! [`IndexConfig::max_rel_depth`] splits the children are *rebased*: their
//! entries are re-hashed from the keys once and get a fresh window that starts
//! right after the prefix.
//!
//! # Deletion
//!
//! Probing is linear over whole groups and stops at the first group that
//! contains an `EMPTY` byte. A removed slot becomes `EMPTY` if its group
//! already has one (no probe sequence can pass through such a group) and a
//! `DELETED` tombstone otherwise. Tombstones are purged by rebuilds. A segment
//! that drops below half of its capacity is rebuilt smaller, sized to its
//! contents as the halves of a split are; segments are never merged and the
//! directory never shrinks.
//!
//! Growing and shrinking cannot alternate. A segment rebuilt smaller is about
//! 13/14 full; it grows when it is full, by 1/8, and is then about 8/9 full;
//! it shrinks again only below 1/2. So after a shrink to capacity `c` the next
//! growth is about `c / 14` inserts away, and after a growth to capacity `c`
//! the next shrink is about `c / 3` removals away, while a rebuild moves at
//! most `c` entries. Removing every entry of a segment one by one moves about
//! 1.2 entries per removal: each shrink moves half a capacity of entries into
//! a capacity 7/13 as large. Segments of a few groups round these fractions;
//! a rebuild there moves a few dozen entries at most.
//!
//! # Sweeping
//!
//! [`Index::sweep`] visits the slots of the index a bounded number at a time,
//! segment after segment, and removes the entries its caller declares dead.
//! A [`Cursor`] remembers where the next call continues. It is how expired
//! keys that nobody asks for are found, without any structure on the side.
//!
//! # Snapshots
//!
//! Every segment carries a 16-bit *snapshot epoch*: the number of the last
//! snapshot whose walk has been through it. The index only stores the
//! number and keeps it across rebuilds and splits (both halves of a split
//! inherit it); what it means is up to the engine. The field fits in the
//! padding of the segment header, so it costs no memory.

use crate::log::{ALLOC_OVERHEAD, ItemRef};

/// Slots per group: one control byte each, matched as one `u64`.
const GROUP: usize = 8;

/// A group may hold at most 7 live-or-deleted entries on average, so every
/// segment always has an `EMPTY` slot and probes terminate.
const LOAD_PER_GROUP: u32 = 7;

const EMPTY: u8 = 0xFF;
const DELETED: u8 = 0x80;

const LO: u64 = 0x0101_0101_0101_0101;
const HI: u64 = 0x8080_8080_8080_8080;

const REF_MASK: u64 = (1 << ItemRef::BITS) - 1;
const WINDOW_BITS: u32 = 64 - ItemRef::BITS;
const WINDOW_MASK: u32 = (1 << WINDOW_BITS) - 1;
/// The tag is the low 7 bits of the hash; windows must not reach them.
const TAG_BITS: u32 = 7;

/// Tuning knobs. Only the defaults are used outside of tests; tests shrink
/// them to reach deep directories and rebases with a handful of keys.
#[derive(Clone, Copy, Debug)]
pub(crate) struct IndexConfig {
    /// Size of a fresh segment, and the size a segment never shrinks below.
    pub(crate) min_groups: u32,
    /// A full segment of this size splits instead of growing.
    pub(crate) max_groups: u32,
    /// Segments at this depth do not split any more; they grow past
    /// `max_groups` instead. Bounds the directory at `2^max_depth` entries
    /// even if many keys share a long hash prefix.
    pub(crate) max_depth: u8,
    /// Number of splits a window serves before the children are rebased.
    /// The window keeps `24 - max_rel_depth` bits of in-segment resolution.
    pub(crate) max_rel_depth: u8,
}

impl Default for IndexConfig {
    fn default() -> Self {
        Self {
            min_groups: 2,
            max_groups: 512, // 4096 slots, up to 3584 entries
            max_depth: 20,
            max_rel_depth: 12,
        }
    }
}

impl IndexConfig {
    fn validate(&self) {
        assert!(self.min_groups >= 1 && self.min_groups <= self.max_groups);
        assert!(self.max_rel_depth >= 1 && u32::from(self.max_rel_depth) < WINDOW_BITS);
        // The deepest window, [max_depth, max_depth + 24), must stay clear of
        // the tag bits.
        assert!(u32::from(self.max_depth) + WINDOW_BITS + TAG_BITS <= 64);
    }
}

#[inline]
fn tag_of(hash: u64) -> u8 {
    (hash & ((1 << TAG_BITS) - 1)) as u8
}

/// Hash bits `[base, base + 24)`, counted from the most significant bit.
#[inline]
fn window_of(hash: u64, base: u8) -> u32 {
    ((hash << base) >> (64 - WINDOW_BITS)) as u32
}

#[inline]
fn dir_index(hash: u64, global_depth: u8) -> usize {
    if global_depth == 0 {
        0
    } else {
        (hash >> (64 - u32::from(global_depth))) as usize
    }
}

/// Bit 7 of every byte that equals `tag`. May also flag a byte above a real
/// match (never below), which only costs one extra window comparison.
#[inline]
fn match_tag(ctrl: u64, tag: u8) -> u64 {
    let x = ctrl ^ (LO * u64::from(tag));
    x.wrapping_sub(LO) & !x & HI
}

/// Bit 7 of every `EMPTY` byte.
#[inline]
fn match_empty(ctrl: u64) -> u64 {
    ctrl & (ctrl << 1) & HI
}

/// Bit 7 of every `EMPTY` or `DELETED` byte.
#[inline]
fn match_free(ctrl: u64) -> u64 {
    ctrl & HI
}

/// Bit 7 of every occupied byte.
#[inline]
fn match_full(ctrl: u64) -> u64 {
    !ctrl & HI
}

/// Number of groups for a segment that should hold `entries` at a load of
/// about 0.81, leaving headroom before the first growth step.
#[inline]
fn groups_for(entries: u32) -> u32 {
    entries * 2 / 13 + 1
}

struct Segment {
    /// `groups` control words followed by `groups * 8` slot words, in one
    /// allocation. Byte `i` of control word `g` (little-endian numbering)
    /// belongs to slot `g * 8 + i`.
    words: Box<[u64]>,
    groups: u32,
    items: u32,
    tombstones: u32,
    /// Length of the hash prefix this segment owns.
    depth: u8,
    /// First hash bit covered by the windows stored in this segment.
    base: u8,
    /// The last snapshot that serialized this segment; see the module
    /// documentation.
    epoch: u16,
}

impl Segment {
    fn new(groups: u32, depth: u8, base: u8, epoch: u16) -> Self {
        let groups_usize = groups as usize;
        let mut words = vec![0u64; groups_usize * (1 + GROUP)].into_boxed_slice();
        words[..groups_usize].fill(u64::MAX); // every control byte EMPTY
        Self {
            words,
            groups,
            items: 0,
            tombstones: 0,
            depth,
            base,
            epoch,
        }
    }

    #[inline]
    fn capacity(&self) -> u32 {
        self.groups * LOAD_PER_GROUP
    }

    #[inline]
    fn has_room(&self) -> bool {
        self.items + self.tombstones < self.capacity()
    }

    #[inline]
    fn ctrl_byte(&self, slot: usize) -> u8 {
        (self.words[slot / GROUP] >> (8 * (slot % GROUP))) as u8
    }

    #[inline]
    fn set_ctrl_byte(&mut self, slot: usize, byte: u8) {
        let shift = 8 * (slot % GROUP);
        let word = &mut self.words[slot / GROUP];
        *word = (*word & !(0xFF << shift)) | (u64::from(byte) << shift);
    }

    #[inline]
    fn slot_word(&self, slot: usize) -> u64 {
        self.words[self.groups as usize + slot]
    }

    #[inline]
    fn set_slot_word(&mut self, slot: usize, word: u64) {
        self.words[self.groups as usize + slot] = word;
    }

    /// The group where probing for `window` starts.
    #[inline]
    fn home(&self, window: u32) -> usize {
        // Drop the bits that belong to the segment's prefix (identical for all
        // of its entries), then scale the rest to the group count.
        let position = (window << (self.depth - self.base)) & WINDOW_MASK;
        ((u64::from(position) * u64::from(self.groups)) >> WINDOW_BITS) as usize
    }

    #[inline]
    fn next_group(&self, group: usize) -> usize {
        if group + 1 == self.groups as usize {
            0
        } else {
            group + 1
        }
    }

    fn find(&self, tag: u8, window: u32, mut eq: impl FnMut(ItemRef) -> bool) -> Option<usize> {
        let mut group = self.home(window);
        loop {
            let ctrl = self.words[group];
            let mut matches = match_tag(ctrl, tag);
            while matches != 0 {
                let slot = group * GROUP + (matches.trailing_zeros() / 8) as usize;
                let word = self.slot_word(slot);
                if (word >> ItemRef::BITS) as u32 == window
                    && eq(ItemRef::from_raw(word & REF_MASK))
                {
                    return Some(slot);
                }
                matches &= matches - 1;
            }
            if match_empty(ctrl) != 0 {
                return None;
            }
            group = self.next_group(group);
        }
    }

    /// Stores an entry. The segment must have room and must not already
    /// contain the entry's key.
    fn insert(&mut self, tag: u8, window: u32, item: u64) {
        debug_assert!(self.has_room());
        let mut group = self.home(window);
        let slot = loop {
            let free = match_free(self.words[group]);
            if free != 0 {
                break group * GROUP + (free.trailing_zeros() / 8) as usize;
            }
            group = self.next_group(group);
        };
        if self.ctrl_byte(slot) == DELETED {
            self.tombstones -= 1;
        }
        self.set_ctrl_byte(slot, tag);
        self.set_slot_word(slot, (u64::from(window) << ItemRef::BITS) | item);
        self.items += 1;
    }

    fn remove(&mut self, slot: usize) {
        debug_assert!(self.ctrl_byte(slot) & 0x80 == 0);
        // If the group already has an EMPTY slot, no probe sequence continues
        // past it, so this slot can become EMPTY too. Otherwise other entries
        // may have probed through this full group and a tombstone is needed.
        if match_empty(self.words[slot / GROUP]) != 0 {
            self.set_ctrl_byte(slot, EMPTY);
        } else {
            self.set_ctrl_byte(slot, DELETED);
            self.tombstones += 1;
        }
        self.items -= 1;
    }

    /// Occupied slots as `(tag, window, item)`.
    fn entries(&self) -> impl Iterator<Item = (u8, u32, u64)> + '_ {
        (0..self.groups as usize).flat_map(move |group| {
            let mut full = match_full(self.words[group]);
            std::iter::from_fn(move || {
                if full == 0 {
                    return None;
                }
                let slot = group * GROUP + (full.trailing_zeros() / 8) as usize;
                full &= full - 1;
                let word = self.slot_word(slot);
                Some((
                    self.ctrl_byte(slot),
                    (word >> ItemRef::BITS) as u32,
                    word & REF_MASK,
                ))
            })
        })
    }

    /// A copy of this segment with a different number of groups and no
    /// tombstones. Uses only the stored tags and windows.
    fn rebuilt(&self, groups: u32) -> Self {
        let mut new = Self::new(groups, self.depth, self.base, self.epoch);
        for (tag, window, item) in self.entries() {
            new.insert(tag, window, item);
        }
        new
    }

    fn memory_bytes(&self) -> usize {
        size_of_val(&*self.words) + ALLOC_OVERHEAD
    }
}

/// Where the next [`Index::sweep`] continues: a segment and a group in it.
///
/// The cursor stays usable whatever happens to the index between two calls.
/// Segments are only ever added at the end, so the walk reaches them later in
/// the same pass. A segment that is rebuilt between two calls (grown, split
/// or shrunk) places its entries anew, so a few of them can be visited twice
/// in a pass or not at all; they are visited in the next one.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Cursor {
    segment: u32,
    group: u32,
}

/// What one [`Index::sweep`] call did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct SweepStep {
    /// Entries removed.
    pub(crate) removed: usize,
    /// Slots looked at.
    pub(crate) visited: usize,
    /// The call reached the end of the last segment; the next one starts a
    /// new pass at the first segment.
    pub(crate) wrapped: bool,
}

/// The position of an entry, valid until the next mutation of the index.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Pos {
    segment: u32,
    slot: u32,
}

impl Pos {
    /// The segment the entry is in.
    #[inline]
    pub(crate) fn segment(&self) -> u32 {
        self.segment
    }
}

pub(crate) struct Index {
    config: IndexConfig,
    /// Segment ids, `2^global_depth` of them.
    directory: Vec<u32>,
    segments: Vec<Segment>,
    global_depth: u8,
    len: usize,
}

impl Index {
    pub(crate) fn new(config: IndexConfig) -> Self {
        config.validate();
        Self {
            config,
            directory: vec![0],
            segments: vec![Segment::new(config.min_groups, 0, 0, 0)],
            global_depth: 0,
            len: 0,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    #[inline]
    fn segment_of(&self, hash: u64) -> usize {
        self.directory[dir_index(hash, self.global_depth)] as usize
    }

    /// Finds the entry with this hash for which `eq` holds.
    #[inline]
    pub(crate) fn find(&self, hash: u64, eq: impl FnMut(ItemRef) -> bool) -> Option<Pos> {
        let segment_id = self.segment_of(hash);
        let segment = &self.segments[segment_id];
        let slot = segment.find(tag_of(hash), window_of(hash, segment.base), eq)?;
        Some(Pos {
            segment: segment_id as u32,
            slot: slot as u32,
        })
    }

    /// Starts loading the control word and the slot words of the group
    /// where probing for `hash` begins; see
    /// [`ShardStore::prefetch_index`](crate::ShardStore::prefetch_index).
    #[inline]
    pub(crate) fn prefetch(&self, hash: u64) {
        let segment = &self.segments[self.segment_of(hash)];
        let group = segment.home(window_of(hash, segment.base));
        crate::touch(segment.words[group]);
        // The 8 slot words of the group: 64 bytes, on one or two cache lines.
        let first = segment.groups as usize + group * GROUP;
        crate::touch(segment.words[first]);
        crate::touch(segment.words[first + GROUP - 1]);
    }

    /// The item of the first entry of the home group of `hash` whose tag and
    /// window match, if any: almost always the item of the key, when the key
    /// is there. Reads no item, and does not probe past the home group.
    #[inline]
    pub(crate) fn candidate(&self, hash: u64) -> Option<ItemRef> {
        let segment = &self.segments[self.segment_of(hash)];
        let window = window_of(hash, segment.base);
        let group = segment.home(window);
        let mut matches = match_tag(segment.words[group], tag_of(hash));
        while matches != 0 {
            let slot = group * GROUP + (matches.trailing_zeros() / 8) as usize;
            let word = segment.slot_word(slot);
            if (word >> ItemRef::BITS) as u32 == window {
                return Some(ItemRef::from_raw(word & REF_MASK));
            }
            matches &= matches - 1;
        }
        None
    }

    #[inline]
    pub(crate) fn item(&self, pos: Pos) -> ItemRef {
        let word = self.segments[pos.segment as usize].slot_word(pos.slot as usize);
        ItemRef::from_raw(word & REF_MASK)
    }

    /// Points an existing entry at a different item with the same key.
    #[inline]
    pub(crate) fn set_item(&mut self, pos: Pos, item: ItemRef) {
        let segment = &mut self.segments[pos.segment as usize];
        let word = segment.slot_word(pos.slot as usize);
        segment.set_slot_word(pos.slot as usize, (word & !REF_MASK) | item.raw());
    }

    /// Adds an entry for a key that is not in the index.
    ///
    /// `rehash` returns the hash of a stored item; it is only called when a
    /// split has to rebase a segment.
    pub(crate) fn insert(&mut self, hash: u64, item: ItemRef, rehash: impl Fn(ItemRef) -> u64) {
        loop {
            let segment_id = self.segment_of(hash);
            let segment = &mut self.segments[segment_id];
            if segment.has_room() {
                segment.insert(tag_of(hash), window_of(hash, segment.base), item.raw());
                self.len += 1;
                return;
            }
            self.make_room(segment_id, hash, &rehash);
        }
    }

    pub(crate) fn remove(&mut self, pos: Pos) {
        let min_groups = self.config.min_groups;
        let segment = &mut self.segments[pos.segment as usize];
        segment.remove(pos.slot as usize);
        self.len -= 1;
        Self::shrink_if_sparse(segment, min_groups);
    }

    /// Visits up to `budget` slots (rounded up to whole groups), starting at
    /// `cursor`, and removes every entry for which `dead` returns `true`.
    /// The call ends early at the end of the last segment.
    ///
    /// `dead` is called once per occupied slot visited. An entry it returns
    /// `true` for is gone from the index when the call returns, so `dead` is
    /// the place to release the item.
    ///
    /// With `one_segment` the call also ends at the end of the segment the
    /// cursor is in ([`sweep_segment`](Self::sweep_segment)), so that the
    /// caller can do something about each segment before it is swept.
    pub(crate) fn sweep(
        &mut self,
        cursor: &mut Cursor,
        budget: usize,
        one_segment: bool,
        mut dead: impl FnMut(ItemRef) -> bool,
    ) -> SweepStep {
        let mut step = SweepStep::default();
        let mut groups_left = budget.div_ceil(GROUP).max(1);
        if cursor.segment as usize >= self.segments.len() {
            *cursor = Cursor::default();
        }
        while groups_left > 0 {
            let segment = &mut self.segments[cursor.segment as usize];
            // The segment may have been rebuilt smaller since the last call.
            let first = cursor.group.min(segment.groups) as usize;
            let last = (first + groups_left).min(segment.groups as usize);
            let mut removed = 0;
            for group in first..last {
                let mut full = match_full(segment.words[group]);
                while full != 0 {
                    let slot = group * GROUP + (full.trailing_zeros() / 8) as usize;
                    full &= full - 1;
                    if dead(ItemRef::from_raw(segment.slot_word(slot) & REF_MASK)) {
                        segment.remove(slot);
                        removed += 1;
                    }
                }
            }
            groups_left -= last - first;
            step.visited += (last - first) * GROUP;
            step.removed += removed;
            self.len -= removed;

            if last < segment.groups as usize {
                cursor.group = last as u32;
                break;
            }
            // The whole segment has been visited. Only now may it be rebuilt
            // smaller: a rebuild moves the entries that are left, which
            // would lose the place in a segment still being walked.
            Self::shrink_if_sparse(segment, self.config.min_groups);
            cursor.group = 0;
            cursor.segment += 1;
            if cursor.segment as usize == self.segments.len() {
                cursor.segment = 0;
                step.wrapped = true;
                break;
            }
            if one_segment {
                break;
            }
        }
        step
    }

    /// The segment the next [`sweep`](Self::sweep) with this cursor starts
    /// in.
    pub(crate) fn sweep_segment(&self, cursor: &Cursor) -> u32 {
        if cursor.segment as usize >= self.segments.len() {
            0
        } else {
            cursor.segment
        }
    }

    /// Number of segments. Segments are the unit a background pass (expiry
    /// sweeps, snapshots) walks one at a time; new ones are only ever added
    /// at the end.
    pub(crate) fn segment_count(&self) -> usize {
        self.segments.len()
    }

    /// Number of slots of a segment, occupied or not.
    pub(crate) fn segment_slots(&self, segment: u32) -> usize {
        self.segments[segment as usize].groups as usize * GROUP
    }

    /// The snapshot epoch of a segment; see the module documentation.
    #[inline]
    pub(crate) fn segment_epoch(&self, segment: u32) -> u16 {
        self.segments[segment as usize].epoch
    }

    pub(crate) fn set_segment_epoch(&mut self, segment: u32, epoch: u16) {
        self.segments[segment as usize].epoch = epoch;
    }

    /// Sets the snapshot epoch of every segment.
    pub(crate) fn reset_epochs(&mut self, epoch: u16) {
        for segment in &mut self.segments {
            segment.epoch = epoch;
        }
    }

    /// The items of one segment, in slot order.
    pub(crate) fn segment_items(&self, segment: u32) -> impl Iterator<Item = ItemRef> + '_ {
        self.segments[segment as usize]
            .entries()
            .map(|(_, _, item)| ItemRef::from_raw(item))
    }

    /// Gives memory back when a segment is less than half full: rebuilds it
    /// at the size a split would give its entries. See the module
    /// documentation for why this cannot alternate with growth.
    fn shrink_if_sparse(segment: &mut Segment, min_groups: u32) {
        if segment.items * 2 < segment.capacity() {
            let groups = groups_for(segment.items).max(min_groups);
            if groups < segment.groups {
                *segment = segment.rebuilt(groups);
            }
        }
    }

    /// Makes progress towards a free slot for `hash` in a full segment.
    fn make_room(&mut self, segment_id: usize, hash: u64, rehash: &impl Fn(ItemRef) -> u64) {
        let config = self.config;
        let segment = &mut self.segments[segment_id];
        let grown = segment.groups + (segment.groups / 8).max(1);
        if segment.tombstones >= (segment.groups / 2).max(1) {
            // Enough tombstones to be worth purging at the same size.
            *segment = segment.rebuilt(segment.groups);
        } else if segment.groups < config.max_groups {
            *segment = segment.rebuilt(grown.min(config.max_groups));
        } else if segment.depth < config.max_depth {
            self.split(segment_id, hash, rehash);
        } else {
            *segment = segment.rebuilt(grown);
        }
    }

    /// Splits a segment in two by the hash bit that follows its prefix.
    fn split(&mut self, segment_id: usize, hash: u64, rehash: &impl Fn(ItemRef) -> u64) {
        let config = self.config;
        let old = &self.segments[segment_id];
        let old_depth = old.depth;
        let depth = old_depth + 1;
        let rebase = depth - old.base > config.max_rel_depth;
        let base = if rebase { depth } else { old.base };
        // Whatever snapshot has serialized the segment has serialized the
        // entries of both halves.
        let epoch = old.epoch;

        let mut halves: [Vec<(u8, u32, u64)>; 2] = [
            Vec::with_capacity(old.items as usize),
            Vec::with_capacity(old.items as usize),
        ];
        for (tag, window, item) in old.entries() {
            let (side, window) = if rebase {
                let hash = rehash(ItemRef::from_raw(item));
                (
                    hash >> (63 - u32::from(old_depth)) & 1,
                    window_of(hash, base),
                )
            } else {
                let bit = WINDOW_BITS - 1 - u32::from(old_depth - old.base);
                (u64::from(window >> bit & 1), window)
            };
            halves[side as usize].push((tag, window, item));
        }
        let [low, high] = halves.map(|entries| {
            let groups =
                groups_for(entries.len() as u32).clamp(config.min_groups, config.max_groups);
            let mut segment = Segment::new(groups, depth, base, epoch);
            for (tag, window, item) in entries {
                segment.insert(tag, window, item);
            }
            segment
        });

        if old_depth == self.global_depth {
            self.directory = self.directory.iter().flat_map(|&id| [id, id]).collect();
            self.global_depth += 1;
        }
        let high_id = u32::try_from(self.segments.len()).expect("too many segments");
        self.segments[segment_id] = low;
        self.segments.push(high);

        // The old segment owned `2 * span` consecutive directory entries; the
        // upper half now belongs to the new segment.
        let span = 1usize << (self.global_depth - depth);
        let first = dir_index(hash, self.global_depth) & !(2 * span - 1);
        self.directory[first + span..first + 2 * span].fill(high_id);
    }

    /// Bytes used by the directory and all segments.
    pub(crate) fn memory_bytes(&self) -> usize {
        self.directory.capacity() * size_of::<u32>()
            + self.segments.capacity() * size_of::<Segment>()
            + self
                .segments
                .iter()
                .map(Segment::memory_bytes)
                .sum::<usize>()
            + 2 * ALLOC_OVERHEAD
    }

    /// Verifies every structural invariant; `rehash` returns the hash of a
    /// stored item. Returns all items in the index.
    #[cfg(test)]
    pub(crate) fn check(&self, rehash: impl Fn(ItemRef) -> u64) -> Vec<ItemRef> {
        assert_eq!(self.directory.len(), 1 << self.global_depth);
        let mut all = Vec::new();
        let mut referenced = vec![0usize; self.segments.len()];
        // Walk the directory one segment range at a time.
        let mut first = 0;
        while first < self.directory.len() {
            let id = self.directory[first];
            let segment = &self.segments[id as usize];
            assert!(segment.depth <= self.global_depth);
            let span = 1usize << (self.global_depth - segment.depth);
            assert_eq!(first % span, 0, "segment {id} range is misaligned");
            let range = &self.directory[first..first + span];
            assert!(range.iter().all(|&other| other == id));
            referenced[id as usize] += span;
            first += span;
        }
        for (id, segment) in self.segments.iter().enumerate() {
            let span = 1usize << (self.global_depth - segment.depth);
            assert_eq!(referenced[id], span, "segment {id} directory coverage");
            assert!(segment.base <= segment.depth);
            assert!(segment.depth - segment.base <= self.config.max_rel_depth);
            assert!(segment.groups >= self.config.min_groups);
            assert_eq!(segment.words.len(), segment.groups as usize * (1 + GROUP));

            let slots = segment.groups as usize * GROUP;
            let count = |byte: u8| (0..slots).filter(|&s| segment.ctrl_byte(s) == byte).count();
            assert_eq!(count(DELETED), segment.tombstones as usize);
            assert_eq!(segment.entries().count(), segment.items as usize);
            assert!(segment.items + segment.tombstones <= segment.capacity());
            assert!(count(EMPTY) >= segment.groups as usize);

            for (tag, window, item) in segment.entries() {
                let item = ItemRef::from_raw(item);
                let hash = rehash(item);
                assert_eq!(self.segment_of(hash), id, "entry in the wrong segment");
                assert_eq!(tag, tag_of(hash));
                assert_eq!(window, window_of(hash, segment.base));
                let pos = self.find(hash, |candidate| candidate == item);
                assert!(pos.is_some(), "entry is not reachable by probing");
                all.push(item);
            }
        }
        assert_eq!(all.len(), self.len);
        all
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    /// SplitMix64: a cheap, well-mixed hash for test ids.
    fn mix(mut x: u64) -> u64 {
        x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^ (x >> 31)
    }

    const TINY: IndexConfig = IndexConfig {
        min_groups: 1,
        max_groups: 2,
        max_depth: 9,
        max_rel_depth: 2,
    };

    /// An index over items `0..n` where item `i` has hash `hash(i)`, checked
    /// against a `HashMap` after every phase.
    struct Harness<H: Fn(u64) -> u64> {
        index: Index,
        hash: H,
        model: HashMap<u64, ()>,
    }

    impl<H: Fn(u64) -> u64> Harness<H> {
        fn new(config: IndexConfig, hash: H) -> Self {
            Self {
                index: Index::new(config),
                hash,
                model: HashMap::new(),
            }
        }

        fn find(&self, id: u64) -> Option<Pos> {
            self.index.find((self.hash)(id), |item| item.raw() == id)
        }

        fn insert(&mut self, id: u64) {
            assert!(self.find(id).is_none());
            let hash = &self.hash;
            self.index
                .insert(hash(id), ItemRef::from_raw(id), |item| hash(item.raw()));
            self.model.insert(id, ());
        }

        fn remove(&mut self, id: u64) {
            let pos = self.find(id).expect("present");
            self.index.remove(pos);
            self.model.remove(&id);
        }

        fn check(&self, universe: u64) {
            let hash = &self.hash;
            let mut items: Vec<u64> = self
                .index
                .check(|item| hash(item.raw()))
                .into_iter()
                .map(ItemRef::raw)
                .collect();
            items.sort_unstable();
            let mut expected: Vec<u64> = self.model.keys().copied().collect();
            expected.sort_unstable();
            assert_eq!(items, expected);
            for id in 0..universe {
                assert_eq!(
                    self.find(id).is_some(),
                    self.model.contains_key(&id),
                    "id {id}"
                );
            }
        }
    }

    #[test]
    fn swar_matchers() {
        let ctrl = u64::from_le_bytes([0x05, EMPTY, DELETED, 0x7F, 0x05, 0x00, EMPTY, 0x06]);
        let slots = |mut mask: u64| {
            let mut out = Vec::new();
            while mask != 0 {
                out.push(mask.trailing_zeros() / 8);
                mask &= mask - 1;
            }
            out
        };
        assert_eq!(slots(match_tag(ctrl, 0x05)), [0, 4]);
        assert_eq!(slots(match_tag(ctrl, 0x7F)), [3]);
        assert_eq!(slots(match_tag(ctrl, 0x00)), [5]);
        assert_eq!(slots(match_tag(ctrl, 0x11)), []);
        assert_eq!(slots(match_empty(ctrl)), [1, 6]);
        assert_eq!(slots(match_free(ctrl)), [1, 2, 6]);
        assert_eq!(slots(match_full(ctrl)), [0, 3, 4, 5, 7]);
        // A tag match is never missed, whatever the neighbours are.
        for tag in 0..=0x7Fu8 {
            for other in [0x00, tag ^ 1, tag.wrapping_add(1) & 0x7F, EMPTY, DELETED] {
                for at in 0..8 {
                    let mut bytes = [other; 8];
                    bytes[at] = tag;
                    let found = slots(match_tag(u64::from_le_bytes(bytes), tag));
                    assert!(found.contains(&(at as u32)));
                }
            }
        }
    }

    #[test]
    fn grows_splits_and_shrinks_with_default_config() {
        let n = if cfg!(miri) { 500 } else { 60_000 };
        let mut h = Harness::new(IndexConfig::default(), mix);
        for id in 0..n {
            h.insert(id);
        }
        h.check(n + 100);
        if !cfg!(miri) {
            assert!(h.index.segment_count() > 8, "expected splits");
        }
        let before = h.index.memory_bytes();

        // Remove most entries: segments shrink in place.
        for id in 0..n {
            if id % 16 != 0 {
                h.remove(id);
            }
        }
        h.check(n);
        assert!(h.index.memory_bytes() < before / 4);

        // Reinsert into the tombstoned, shrunken table.
        for id in 0..n {
            if id % 16 != 0 {
                h.insert(id);
            }
        }
        h.check(n);
        for id in 0..n {
            h.remove(id);
        }
        h.check(n);
        assert_eq!(h.index.len(), 0);
    }

    /// Slots per entry and index bytes per entry.
    fn density(index: &Index) -> (f64, f64) {
        let slots: usize = (0..index.segment_count() as u32)
            .map(|segment| index.segment_slots(segment))
            .sum();
        let len = index.len() as f64;
        (slots as f64 / len, index.memory_bytes() as f64 / len)
    }

    /// Notices rebuilds: a rebuilt segment has a new allocation, made
    /// before the old one is released.
    struct Rebuilds {
        words: Vec<*const u64>,
    }

    impl Rebuilds {
        fn new(index: &Index) -> Self {
            Self {
                words: index.segments.iter().map(|s| s.words.as_ptr()).collect(),
            }
        }

        /// The segments rebuilt since the last call, without those a split
        /// has added.
        fn take(&mut self, index: &Index) -> Vec<usize> {
            let mut rebuilt = Vec::new();
            for (id, segment) in index.segments.iter().enumerate() {
                let words = segment.words.as_ptr();
                match self.words.get_mut(id) {
                    Some(seen) if *seen == words => {}
                    Some(seen) => {
                        *seen = words;
                        rebuilt.push(id);
                    }
                    None => self.words.push(words),
                }
            }
            rebuilt
        }
    }

    /// The case of a key set that is loaded next to the keys that stay and
    /// then deleted, or expires: the segments have grown and split for
    /// 3.4 times the keys that are left. They must come back to at most
    /// twice the slots of a fresh index (a segment is at least half full
    /// after a removal, and 13/14 full when fresh), not stay at 3.3 times.
    #[test]
    fn a_mass_removal_gives_the_slots_back() {
        let live: u64 = if cfg!(miri) { 300 } else { 50_000 };
        let all = live * 34 / 10;
        for by_sweep in [false, true] {
            let mut h = Harness::new(IndexConfig::default(), mix);
            h.index.reset_epochs(7);
            for id in 0..live {
                h.insert(id);
            }
            let (fresh_slots, fresh_bytes) = density(&h.index);
            for id in live..all {
                h.insert(id);
            }
            if by_sweep {
                let mut cursor = Cursor::default();
                sweep_pass(&mut h, &mut cursor, 1024, |id| id >= live);
            } else {
                // Not in the order of the hashes, as a client deletes.
                for id in live..all {
                    h.remove(id);
                }
            }
            h.check(all);
            assert_eq!(h.index.len() as u64, live);
            let (slots, bytes) = density(&h.index);
            println!(
                "by_sweep {by_sweep}: fresh {fresh_slots:.3} slots and {fresh_bytes:.2} bytes \
                 per entry, after the removal {slots:.3} and {bytes:.2}"
            );
            // 16/7 slots per entry is a segment at half of its capacity.
            assert!(slots <= 16.0 / 7.0 + 0.05, "{slots} slots per entry");
            assert!(slots <= fresh_slots * 2.0, "{slots} after {fresh_slots}");
            if !cfg!(miri) {
                // With few entries the directory and the segment headers
                // weigh in; with many the bytes follow the slots.
                assert!(bytes <= fresh_bytes * 2.0, "{bytes} after {fresh_bytes}");
            }
            // The rebuilds kept the snapshot epoch.
            for segment in 0..h.index.segment_count() as u32 {
                assert_eq!(h.index.segment_epoch(segment), 7);
            }
        }
    }

    /// Removing every entry moves about 1.2 entries per removal, all
    /// shrinks together.
    #[test]
    fn shrinking_moves_little_more_than_one_entry_per_removal() {
        let n: u64 = if cfg!(miri) { 3_000 } else { 100_000 };
        let mut h = Harness::new(IndexConfig::default(), mix);
        for id in 0..n {
            h.insert(id);
        }
        let mut rebuilds = Rebuilds::new(&h.index);
        let (mut moved, mut count) = (0u64, 0u64);
        for id in 0..n {
            h.remove(id);
            for segment in rebuilds.take(&h.index) {
                moved += u64::from(h.index.segments[segment].items);
                count += 1;
            }
        }
        println!("{n} removals: {count} rebuilds moved {moved} entries");
        assert!(count > 0);
        assert!(moved * 100 <= n * 125, "{moved} entries moved");
    }

    /// Growth and shrinking do not alternate: a segment that has shrunk
    /// has room for a share of its entries before it grows, and one that
    /// has grown loses a larger share before it shrinks.
    #[test]
    fn removals_and_inserts_around_the_shrink_threshold_do_not_rebuild_again() {
        // One segment: 3,000 entries do not reach a split.
        let n: u64 = if cfg!(miri) { 400 } else { 3_000 };
        let rounds: u64 = if cfg!(miri) { 300 } else { 20_000 };
        let mut h = Harness::new(IndexConfig::default(), mix);
        for id in 0..n {
            h.insert(id);
        }
        assert_eq!(h.index.segment_count(), 1);
        let mut rebuilds = Rebuilds::new(&h.index);

        // Remove until the segment shrinks.
        let mut next_removed = 0;
        while rebuilds.take(&h.index).is_empty() {
            h.remove(next_removed);
            next_removed += 1;
        }
        let groups = h.index.segments[0].groups;
        let items = h.index.segments[0].items;
        let capacity = h.index.segments[0].capacity();
        assert!(items * 14 >= capacity * 12, "{items} of {capacity}");

        // One entry in and out, right where it shrank: nothing is rebuilt
        // but for the tombstones, every `groups / 2` removals at the most,
        // and after at most one growth step the size stays.
        let mut next = n;
        let mut rebuilt = 0;
        for _ in 0..rounds {
            h.insert(next);
            h.remove(next - 1);
            next += 1;
            if !rebuilds.take(&h.index).is_empty() {
                let now = h.index.segments[0].groups;
                assert!(now >= groups, "shrank from {groups} to {now} groups");
                assert!(now <= groups + groups / 8, "grew twice, to {now} groups");
                rebuilt += 1;
            }
        }
        assert!(
            rebuilt <= rounds / u64::from(groups / 2).max(1) + 1,
            "{rebuilt} rebuilds in {rounds} rounds, {groups} groups"
        );
        h.check(next);

        // The widest swing: insert until it grows, remove until it shrinks,
        // again and again. Every rebuild is paid for by a share of the
        // capacity in inserts or removals.
        let mut h = Harness::new(IndexConfig::default(), mix);
        for id in 0..n {
            h.insert(id);
        }
        let mut rebuilds = Rebuilds::new(&h.index);
        let (mut low, mut high) = (0, n);
        for _ in 0..if cfg!(miri) { 3 } else { 30 } {
            let mut removals = 0;
            while rebuilds.take(&h.index).is_empty() {
                h.remove(low);
                low += 1;
                removals += 1;
            }
            let capacity = h.index.segments[0].capacity();
            // It was at least 6/7 full (full, less the tombstones that do
            // not yet call for a purge, less one growth step).
            assert!(removals * 4 >= capacity / 2, "{removals} of {capacity}");
            let mut inserts = 0;
            loop {
                h.insert(high);
                high += 1;
                inserts += 1;
                if !rebuilds.take(&h.index).is_empty() {
                    break;
                }
            }
            assert!(inserts * 15 >= capacity, "{inserts} of {capacity}");
        }
        h.check(high);
    }

    #[test]
    fn deep_directory_with_rebases() {
        // 2-group segments and a rebase every 2 splits: a few hundred entries
        // reach depth 9 and rebase several times; then segments at the depth
        // limit grow past `max_groups`.
        let n = if cfg!(miri) { 600 } else { 20_000 };
        let mut h = Harness::new(TINY, mix);
        for id in 0..n {
            h.insert(id);
            if id % 97 == 0 {
                h.check(id + 1);
            }
        }
        h.check(n + 50);
        assert!(
            h.index.segments.iter().any(|s| s.base > 0),
            "no rebase happened"
        );
        if !cfg!(miri) {
            assert_eq!(h.index.global_depth, TINY.max_depth);
            assert!(h.index.segments.iter().any(|s| s.groups > TINY.max_groups));
        }
        for id in (0..n).rev() {
            h.remove(id);
            if id % 97 == 0 {
                h.check(n);
            }
        }
        assert_eq!(h.index.len(), 0);
    }

    #[test]
    fn churn_reuses_tombstones() {
        // Insert/remove at a steady size: the table must not grow without
        // bound from tombstones.
        let rounds = if cfg!(miri) { 300 } else { 20_000 };
        let live = 200u64;
        let mut h = Harness::new(IndexConfig::default(), mix);
        for id in 0..live {
            h.insert(id);
        }
        let settled = h.index.memory_bytes();
        for round in 0..rounds {
            h.remove(round);
            h.insert(round + live);
        }
        h.check(rounds + live + 10);
        assert_eq!(h.index.len(), live as usize);
        assert!(h.index.memory_bytes() <= settled * 2);
    }

    /// Hash functions that defeat one part of the scheme each.
    #[test]
    fn adversarial_hashes() {
        let n: u64 = if cfg!(miri) { 40 } else { 3_000 };
        type HashFn = fn(u64) -> u64;
        let cases: [(&str, HashFn); 7] = [
            ("all hashes equal", |_| 0xDEAD_BEEF_DEAD_BEEF),
            ("identity (all high bits zero)", |id| id),
            ("only the tag differs", |id| id & 0x7F),
            ("equal prefix and window, distinct tail", |id| {
                (0xABCD_EF01_2300_0000) | (mix(id) & 0xFFFF_FFFF)
            }),
            ("only the top byte differs", |id| mix(id) << 56),
            ("two hot prefixes", |id| (id & 1) << 63 | (mix(id) >> 40)),
            ("all bits set", |_| u64::MAX),
        ];
        for (name, hash) in cases {
            for config in [TINY, IndexConfig::default()] {
                let mut h = Harness::new(config, hash);
                for id in 0..n {
                    h.insert(id);
                }
                h.check(n + 10);
                assert!(h.index.global_depth <= config.max_depth, "{name}");
                for id in (0..n).step_by(3) {
                    h.remove(id);
                }
                h.check(n);
                for id in (0..n).step_by(3) {
                    h.insert(id);
                }
                h.check(n);
            }
        }
    }

    /// Sweeps until a pass is complete; returns the ids that were visited.
    fn sweep_pass(
        h: &mut Harness<impl Fn(u64) -> u64>,
        cursor: &mut Cursor,
        budget: usize,
        dead: impl Fn(u64) -> bool,
    ) -> Vec<u64> {
        let mut visited = Vec::new();
        loop {
            let step = h.index.sweep(cursor, budget, false, |item| {
                visited.push(item.raw());
                dead(item.raw())
            });
            if step.wrapped {
                break;
            }
        }
        for &id in &visited {
            if dead(id) {
                h.model.remove(&id);
            }
        }
        visited
    }

    #[test]
    fn sweep_visits_every_entry_once_per_pass_and_removes_the_dead() {
        let n: u64 = if cfg!(miri) { 300 } else { 20_000 };
        for config in [TINY, IndexConfig::default()] {
            for budget in [1, 8, 64, 1024, usize::MAX / 2] {
                let mut h = Harness::new(config, mix);
                for id in 0..n {
                    h.insert(id);
                }
                let mut cursor = Cursor::default();

                // Nothing is dead: one pass sees every entry exactly once.
                let mut visited = sweep_pass(&mut h, &mut cursor, budget, |_| false);
                visited.sort_unstable();
                assert_eq!(visited, (0..n).collect::<Vec<_>>(), "budget {budget}");
                h.check(n);

                // Two thirds are dead: one pass removes them all, and the
                // segments shrink.
                let before = h.index.memory_bytes();
                sweep_pass(&mut h, &mut cursor, budget, |id| id % 3 != 0);
                h.check(n);
                assert_eq!(h.index.len() as u64, n.div_ceil(3));
                // Everything is dead.
                sweep_pass(&mut h, &mut cursor, budget, |_| true);
                h.check(n);
                assert_eq!(h.index.len(), 0);
                assert!(h.index.memory_bytes() < before);
            }
        }
    }

    #[test]
    fn sweep_respects_its_budget() {
        let mut h = Harness::new(IndexConfig::default(), mix);
        for id in 0..10_000 {
            h.insert(id);
        }
        let mut cursor = Cursor::default();
        for budget in [1usize, 8, 9, 100, 1024] {
            let mut seen = 0;
            h.index.sweep(&mut cursor, budget, false, |_| {
                seen += 1;
                false
            });
            assert!(seen <= budget.div_ceil(GROUP) * GROUP, "budget {budget}");
        }
    }

    #[test]
    fn sweep_survives_changes_between_calls() {
        // Inserts, removals, growth, splits and shrinking between sweep
        // calls: the cursor stays valid and the index stays consistent.
        let n: u64 = if cfg!(miri) { 400 } else { 8_000 };
        let mut h = Harness::new(TINY, mix);
        let mut cursor = Cursor::default();
        let mut passes = 0;
        for id in 0..n {
            h.insert(id);
            if id % 3 == 0 {
                // Sweep away everything below a moving threshold.
                let threshold = id / 2;
                let mut dead = Vec::new();
                let step = h.index.sweep(&mut cursor, 24, false, |item| {
                    let is_dead = item.raw() < threshold;
                    if is_dead {
                        dead.push(item.raw());
                    }
                    is_dead
                });
                assert_eq!(step.removed, dead.len());
                passes += usize::from(step.wrapped);
                for id in dead {
                    h.model.remove(&id);
                }
            }
            if id % 7 == 0 && h.model.contains_key(&(id / 3)) {
                h.remove(id / 3);
            }
            if id % 211 == 0 {
                h.check(id + 1);
            }
        }
        h.check(n);
        assert!(passes > 0, "the sweep never completed a pass");
        // Whatever was skipped while segments were rebuilt is found by the
        // passes that follow.
        sweep_pass(&mut h, &mut cursor, 24, |id| id < n);
        sweep_pass(&mut h, &mut cursor, 24, |id| id < n);
        h.check(n);
        assert_eq!(h.index.len(), 0);
    }

    #[test]
    fn the_snapshot_epoch_costs_no_memory_and_survives_rebuilds_and_splits() {
        // The epoch lives in what used to be padding.
        assert_eq!(size_of::<Segment>(), 32);

        let mut h = Harness::new(TINY, mix);
        h.index.reset_epochs(7);
        for id in 0..300 {
            h.insert(id);
        }
        assert!(h.index.segment_count() > 4);
        for segment in 0..h.index.segment_count() as u32 {
            assert_eq!(h.index.segment_epoch(segment), 7);
        }
        h.index.set_segment_epoch(1, 8);
        for id in 0..300 {
            h.remove(id);
        }
        assert_eq!(h.index.segment_epoch(1), 8);
        assert_eq!(h.index.segment_epoch(0), 7);
    }

    #[test]
    fn a_sweep_can_stop_at_every_segment_boundary() {
        let mut h = Harness::new(TINY, mix);
        for id in 0..500 {
            h.insert(id);
        }
        let mut cursor = Cursor::default();
        let mut segments = Vec::new();
        let mut visited = Vec::new();
        loop {
            let segment = h.index.sweep_segment(&cursor);
            let step = h.index.sweep(&mut cursor, usize::MAX / 2, true, |item| {
                visited.push(item.raw());
                false
            });
            assert_eq!(step.visited, h.index.segment_slots(segment));
            segments.push(segment);
            if step.wrapped {
                break;
            }
        }
        assert_eq!(
            segments,
            (0..h.index.segment_count() as u32).collect::<Vec<_>>()
        );
        visited.sort_unstable();
        assert_eq!(visited, (0..500).collect::<Vec<_>>());
    }

    #[test]
    fn candidate_is_the_entry_in_its_home_group() {
        let n: u64 = if cfg!(miri) { 300 } else { 50_000 };
        for config in [TINY, IndexConfig::default()] {
            let mut h = Harness::new(config, mix);
            for id in 0..n {
                h.insert(id);
            }
            // Removals leave tombstones and empty slots behind.
            for id in (0..n).step_by(5) {
                h.remove(id);
            }
            let (mut found, mut wrong) = (0, 0);
            for id in 0..2 * n {
                h.index.prefetch(mix(id));
                match h.index.candidate(mix(id)) {
                    Some(item) if item.raw() == id => found += 1,
                    // A candidate is only a guess: another key whose hash
                    // agrees in the 31 bits of tag and window (the lookup
                    // itself compares the keys).
                    Some(_) => wrong += 1,
                    // Not there, or placed past its home group.
                    None => {}
                }
            }
            assert!(wrong * 1000 <= n, "{wrong} wrong candidates");
            // Most present keys sit in their home group.
            let present = h.model.len();
            assert!(found * 10 >= present * 8, "{found} of {present}");
            h.check(2 * n);
        }
    }

    #[test]
    fn set_item_keeps_the_entry_findable() {
        let mut index = Index::new(TINY);
        for id in 0..100u64 {
            index.insert(mix(id), ItemRef::from_raw(id), |item| mix(item.raw()));
        }
        // Move every item to a new reference (as an overwrite of another
        // size, or the log cleaner, does).
        for id in 0..100u64 {
            let pos = index.find(mix(id), |item| item.raw() == id).unwrap();
            index.set_item(pos, ItemRef::from_raw(id + 1_000));
            assert_eq!(index.item(pos).raw(), id + 1_000);
        }
        let items = index.check(|item| mix(item.raw() - 1_000));
        assert_eq!(items.len(), 100);
    }
}
