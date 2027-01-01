//! The log's side of eviction: which segment an evicting walk takes next,
//! and what the log counts for it.
//!
//! The closed segments wait in two queues, in the order in which they were
//! closed. Segments filled at the head hold keys that no walk has seen yet:
//! they are *on probation*. Survivor segments hold what a walk has kept.
//! While the segments on probation are [`PROBATION_PERCENT`] of the log or
//! more, the oldest of them is the next victim, otherwise the oldest
//! survivor segment. So keys that are written and not used again pass
//! through a part of the log only, and do not push out the keys that have
//! proved themselves.
//!
//! Nothing here runs, and nothing is counted, unless
//! [`Log::set_evicts`] has been called: see `engine/evict.rs` for the
//! policy and for how the walks are paced.

use std::collections::VecDeque;

use super::{ItemRef, Limit, Log, NONE, SCAN_COST, Segment, State};
use crate::item::{self, Item, Tag};

/// The share of the log, in percent, that segments on probation may take
/// before one of them is the next victim. The published figure for S3-FIFO is
/// 10, together with a queue of the keys evicted last; without such a queue
/// new keys need more time to be used again. See `tests/eviction_sim.rs`,
/// which compares 10, 20, 30 and 40.
const PROBATION_PERCENT: usize = 30;

/// A segment is worth an evicting walk at once if this fraction of it is
/// dead or may be evicted. Less, down to one item's worth, is only taken
/// when no segment has that much, and less than that only if there is
/// enough in all ([`FINE_SEGMENTS`]).
const WORTH_FRACTION: usize = 8;

/// If only some of the items may be evicted, they are looked for in every
/// segment that has any, and not only in those with an item's worth of them,
/// if there are this many segments' worth in all. So much is certain to give a segment of its own,
/// and not just to have the log copied for a few more items.
const FINE_SEGMENTS: usize = 2;

/// Bytes of items, in segments and in blocks of their own.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Bytes {
    pub(crate) log: usize,
    pub(crate) large: usize,
}

impl Bytes {
    /// Of both kinds.
    pub(crate) fn total(self) -> usize {
        // The lengths of a batch have not been checked.
        self.log.saturating_add(self.large)
    }

    fn plus(self, other: Self) -> Self {
        Self {
            log: self.log.saturating_add(other.log),
            large: self.large.saturating_add(other.large),
        }
    }
}

/// Which entries the engine may evict from the log.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Evicts {
    /// None: the log is not asked for victims.
    #[default]
    Nothing,
    /// Any entry.
    All,
    /// Entries with a deadline.
    Volatile,
}

/// What the log keeps for eviction.
#[derive(Debug, Default)]
pub(super) struct Turn {
    pub(super) evicts: Evicts,
    /// The closed segments in the order in which they were closed, by class
    /// ([`Segment::survivor`]), each with the value of [`Segment::opened`]
    /// that tells it from a later segment with the same index. Segments that
    /// were released meanwhile are still in it and are skipped.
    queues: [VecDeque<(u32, u64)>; 2],
    /// Closed segments by class, without the one being cleaned.
    waiting: [usize; 2],
    /// Segments passed over in a row, by class, because too little of them
    /// may be evicted.
    passed: [usize; 2],
    /// No segment has [`WORTH_FRACTION`]: less is enough.
    scrape: bool,
    /// Not even that: no closed segment is worth a walk. Or there is no need
    /// for one, as the log has just been loaded. Cleared when an entry dies
    /// or a segment is closed.
    pub(super) barren: bool,
    /// Bytes of the live items with a deadline. Only counted with
    /// [`Evicts::Volatile`].
    volatile: Bytes,
    /// Bytes of the live items of collections: they are not evicted. Only
    /// counted unless it is [`Evicts::Nothing`].
    kept: Bytes,
    /// The size of the item that was last refused for want of room.
    pub(super) wanted: usize,
    /// [`Log::takes`] has said that the items of the write under way have
    /// room, all of them.
    pub(super) admitted: bool,
}

impl Log {
    /// Says which entries may be evicted. Only while the log is empty.
    pub(crate) fn set_evicts(&mut self, evicts: Evicts) {
        assert!(
            self.held == 0 && self.large_count == 0,
            "eviction is switched on or off on an empty log"
        );
        self.turn.evicts = evicts;
    }

    /// No entry may be evicted from here on, whatever was said before.
    pub(crate) fn stop_evicting(&mut self) {
        self.turn = Turn::default();
        for segment in &mut self.segments {
            segment.volatile = 0;
            segment.kept = 0;
        }
    }

    /// `true` while the head could not open another segment. Not while a
    /// snapshot is loaded: nothing is evicted ahead of need then, since what
    /// the log has held before will fit.
    #[inline]
    pub(crate) fn short_of_room(&self) -> bool {
        self.limit != Limit::Loading && self.out_of_segments()
    }

    /// `true` if a write of an item of `size` bytes has room: for an item
    /// the log stores, a segment for the head to open.
    pub(crate) fn has_room_for(&self, size: usize) -> bool {
        if self.is_large(size) {
            self.has_room(size, self.large_reserve())
        } else {
            !self.out_of_segments()
        }
    }

    /// `true` if an item of `size` bytes gets a block of its own.
    pub(crate) fn is_large(&self, size: usize) -> bool {
        size > self.max_item
    }

    /// Segments' worth that a large item leaves unused: one for the cleaner,
    /// and in a log that evicts another for the head. Otherwise the log
    /// would be short of room as soon as it has the item, and the next
    /// write would evict it again. An item that [`takes`](Self::takes) has
    /// counted with others does without: the head has what it needs for
    /// those, and a write must not fail halfway.
    pub(super) fn large_reserve(&self) -> usize {
        1 + usize::from(self.turn.evicts != Evicts::Nothing && !self.turn.admitted)
    }

    /// A write begins: what [`takes`](Self::takes) has said was for the last
    /// one.
    #[inline]
    pub(crate) fn begin_write(&mut self) {
        self.turn.admitted = false;
    }

    /// Bytes of the live items that no policy lets go.
    fn lasting(&self) -> Bytes {
        let volatile = match self.turn.evicts {
            // Collections stay.
            Evicts::All => return self.turn.kept,
            Evicts::Volatile => self.turn.volatile,
            Evicts::Nothing => Bytes::default(),
        };
        Bytes {
            log: self.live - volatile.log,
            large: self.large_bytes - volatile.large,
        }
    }

    #[cfg(test)]
    pub(crate) fn lasting_bytes(&self) -> usize {
        self.lasting().total()
    }

    /// What `bytes` take from the log, in the unit of
    /// [`free_bytes`](Self::free_bytes).
    pub(crate) fn need_of(&self, bytes: Bytes) -> usize {
        self.need(bytes.log).saturating_add(bytes.large)
    }

    /// `true` if an item of `size` bytes can be stored after everything that
    /// may be evicted is gone but `staying`.
    ///
    /// What stays is copied into segments of its own, so for a large item
    /// this is exact: those that are full, and next to them the one being
    /// filled, one for the head and one for the cleaner. An item of the log
    /// may still fit into what is left of one of these, so for that it errs
    /// on the other side.
    pub(crate) fn could_fit(&self, size: usize, staying: Bytes) -> bool {
        let kept = self.lasting().plus(staying);
        if self.is_large(size) {
            size.saturating_add(self.need_of(kept)) <= self.usable()
        } else {
            size + self.need_of(kept) <= (self.max_segments - 1) * self.segment_size
        }
    }

    /// `true` if `batch`, items that are written one after the other, is
    /// certain to fit in the end, when everything else that may be evicted
    /// is gone but `staying`. `gone` is what the batch replaces of the items
    /// that no policy lets go.
    ///
    /// The head finds no room only if every segment but the cleaner's and
    /// the one it copies to is as full as [`need`](Self::need) says. A
    /// large item needs more: see [`could_fit`](Self::could_fit).
    pub(crate) fn could_hold(&self, batch: Bytes, staying: Bytes, gone: Bytes) -> bool {
        let mut kept = self.lasting().plus(staying);
        kept.log -= gone.log;
        kept.large -= gone.large;
        let most = if batch.large > 0 {
            self.usable()
        } else {
            (self.max_segments - 2) * self.segment_size
        };
        let all = batch.plus(kept);
        // `need` multiplies.
        all.total() <= most && self.need_of(all) <= most
    }

    /// What [`free_bytes`](Self::free_bytes) could be at most after
    /// everything that may be evicted is gone.
    pub(crate) fn free_bytes_at_most(&self) -> usize {
        self.usable().saturating_sub(self.need_of(self.lasting()))
    }

    /// What a walk has to look at to free one byte, on average. Only what
    /// may be evicted counts.
    pub(crate) fn walk_per_byte(&self) -> usize {
        let all = self.held * self.segment_size + self.large_bytes;
        match self.turn.evicts {
            Evicts::Volatile => all.div_ceil(self.turn.volatile.total().max(1)),
            // 1 if there are no collections.
            Evicts::All => all.max(1).div_ceil((all - self.turn.kept.total()).max(1)),
            Evicts::Nothing => 1,
        }
    }

    /// Bytes the queues take up.
    pub(super) fn turn_bytes(&self) -> usize {
        let entries: usize = self.turn.queues.iter().map(VecDeque::capacity).sum();
        entries * size_of::<(u32, u64)>()
    }

    /// Bytes of one segment.
    pub(crate) fn segment_size(&self) -> usize {
        self.segment_size
    }

    /// Bytes of the live items that may be evicted.
    pub(crate) fn evictable_bytes(&self) -> usize {
        match self.turn.evicts {
            Evicts::Nothing => 0,
            Evicts::All => self.live + self.large_bytes - self.turn.kept.total(),
            Evicts::Volatile => self.turn.volatile.total(),
        }
    }

    /// `true` if an evicting walk has something to do: the head could not
    /// open another segment, and there may be something to evict.
    pub(super) fn eviction_pending(&self) -> bool {
        self.turn.evicts != Evicts::Nothing && !self.turn.barren && self.out_of_segments()
    }

    /// Notes that everything there is has been looked at in vain, or that
    /// nothing is to be evicted ahead of need before there is a change.
    pub(crate) fn set_barren(&mut self) {
        self.turn.barren = true;
    }

    /// `true` after [`set_barren`](Self::set_barren), until an entry dies
    /// or a segment is closed.
    pub(crate) fn is_barren(&self) -> bool {
        self.turn.barren
    }

    /// The size of the item that was last refused for want of room.
    pub(crate) fn wanted(&self) -> usize {
        self.turn.wanted
    }

    /// `true` while the search of the segment table for a segment to clean
    /// is under way.
    pub(crate) fn searching(&self) -> bool {
        self.scan_next != 0
    }

    /// `true` if there is enough garbage to clean a segment for it, and the
    /// last search has not been in vain.
    pub(crate) fn wants_cleaning(&self) -> bool {
        !self.futile && self.over_threshold()
    }

    /// A search for a victim starts anew.
    pub(crate) fn turn_afresh(&mut self) {
        self.turn.passed = [0; 2];
        self.turn.scrape = false;
        self.turn.barren = false;
    }

    /// Segment `id` has just been closed, or given back to the closed ones.
    pub(super) fn turn_enter(&mut self, id: u32) {
        if self.turn.evicts == Evicts::Nothing {
            return;
        }
        let Self {
            segments,
            turn,
            held,
            ..
        } = self;
        let segment = &segments[id as usize];
        let class = usize::from(segment.survivor);
        turn.barren = false;
        turn.waiting[class] += 1;
        turn.queues[class].push_back((id, segment.opened));
        // Entries of released segments go when the turn comes to them,
        // which it does not while the log has room: drop them here once
        // they are most of the queue.
        if turn.queues[class].len() > 2 * *held + 16 {
            turn.queues[class].retain(|&(id, opened)| in_turn(&segments[id as usize], opened));
        }
    }

    /// Segment `id` is no longer one of the closed segments that wait: it
    /// is being cleaned, or was released. Called while it is still closed.
    pub(super) fn turn_leave(&mut self, id: u32) {
        if self.turn.evicts != Evicts::Nothing {
            let class = usize::from(self.segments[id as usize].survivor);
            self.turn.waiting[class] -= 1;
        }
    }

    /// The value of [`Segment::opened`] of the segment opened last.
    pub(crate) fn opened_so_far(&self) -> u64 {
        self.opened
    }

    /// Closes the open segments that hold anything, so that a walk can have
    /// them: for a write that has found nothing else to evict.
    pub(crate) fn close_open_segments(&mut self) {
        for target in 0..self.open.len() {
            let id = std::mem::replace(&mut self.open[target], NONE);
            if id != NONE {
                self.close(id);
            }
        }
    }

    /// The class the next victim is taken from.
    fn next_class(&self) -> usize {
        let [probation, survivors] = self.turn.waiting;
        usize::from(survivors > 0 && probation * 100 < self.held * PROBATION_PERCENT)
    }

    /// Takes the next victim and makes it the segment being cleaned: of the
    /// class whose turn it is, or else of the other, the segment closed
    /// first that is worth a walk. Charges `budget` for every segment it
    /// looks at. `false` if no segment is worth a walk, or (then `budget`
    /// is 0) the search has to go on.
    ///
    /// A segment that is passed over goes to the end of its queue: the hand
    /// of the clock has passed it. Segments opened after
    /// [`opened_so_far`](Self::opened_so_far) was `until` are not worth a
    /// walk.
    pub(crate) fn take_oldest(&mut self, budget: &mut usize, until: u64) -> bool {
        debug_assert_eq!(self.victim, NONE);
        while *budget > 0 {
            let seen = |class: usize| self.turn.passed[class] >= self.turn.queues[class].len();
            let first = self.next_class();
            let class = if !seen(first) {
                first
            } else if !seen(1 - first) {
                1 - first
            } else {
                // Both queues have been seen from end to end.
                let nothing = self.turn.queues.iter().all(VecDeque::is_empty);
                self.turn.passed = [0; 2];
                self.turn.scrape = !self.turn.scrape && !nothing;
                if self.turn.scrape {
                    continue;
                }
                return false;
            };
            let Some((id, opened)) = self.turn.queues[class].pop_front() else {
                return false;
            };
            *budget = budget.saturating_sub(SCAN_COST);
            let segment = &self.segments[id as usize];
            if !in_turn(segment, opened) {
                continue;
            }
            let worth = if self.turn.scrape {
                self.may_free(segment) >= self.max_item
                    || (self.is_fine() && self.may_evict(segment) > 0)
            } else {
                self.may_free(segment) >= self.segment_size / WORTH_FRACTION
            };
            if opened <= until && worth {
                self.turn.passed = [0; 2];
                self.turn.scrape = false;
                self.begin_cleaning(id);
                return true;
            }
            self.turn.queues[class].push_back((id, opened));
            self.turn.passed[class] += 1;
        }
        false
    }

    /// `true` if there are [`FINE_SEGMENTS`] of items that may be evicted.
    fn is_fine(&self) -> bool {
        let evictable = match self.turn.evicts {
            Evicts::All => self.live - self.turn.kept.log,
            Evicts::Volatile | Evicts::Nothing => self.turn.volatile.log,
        };
        evictable >= FINE_SEGMENTS * self.segment_size
    }

    /// Bytes of the live items of a closed segment that may be evicted.
    fn may_evict(&self, segment: &Segment) -> usize {
        let bytes = match self.turn.evicts {
            Evicts::All => segment.live - segment.kept,
            Evicts::Volatile | Evicts::Nothing => segment.volatile,
        };
        bytes as usize
    }

    /// Bytes of a closed segment that are dead or may be evicted.
    fn may_free(&self, segment: &Segment) -> usize {
        self.segment_size - segment.live as usize + self.may_evict(segment)
    }

    /// Closed segments, for the pace of the walk over the large items.
    pub(crate) fn closed_segments(&self) -> usize {
        self.closed
    }

    // ---- What may be evicted and what not ----

    /// An item of `size` bytes is live from now on, in the segment `id` or
    /// (`None`) in a block of its own.
    #[inline]
    pub(super) fn volatile_born(&mut self, id: Option<u32>, size: usize, has_deadline: bool) {
        if self.turn.evicts == Evicts::Volatile && has_deadline {
            match id {
                Some(id) => {
                    self.turn.volatile.log += size;
                    self.segments[id as usize].volatile += size as u32;
                }
                None => self.turn.volatile.large += size,
            }
        }
    }

    /// An item of `size` bytes is dead from now on.
    #[inline]
    fn volatile_died(&mut self, id: Option<u32>, size: usize, has_deadline: bool) {
        if self.turn.evicts == Evicts::Volatile && has_deadline {
            match id {
                Some(id) => {
                    self.turn.volatile.log -= size;
                    self.segments[id as usize].volatile -= size as u32;
                }
                None => self.turn.volatile.large -= size,
            }
        }
    }

    /// The item at `item`, whatever it is, is live from now on. It has been
    /// written already. Only called if something may be evicted.
    pub(super) fn turn_born(&mut self, item: ItemRef) {
        let (id, size, has_deadline, is_string) = self.turn_item(item);
        if is_string {
            self.volatile_born(id, size, has_deadline);
            return;
        }
        match id {
            Some(id) => {
                self.turn.kept.log += size;
                self.segments[id as usize].kept += size as u32;
            }
            None => self.turn.kept.large += size,
        }
    }

    /// The item at `item` is dead from now on, or about to become another
    /// one. Only called if something may be evicted.
    pub(super) fn turn_died(&mut self, item: ItemRef) {
        let (id, size, has_deadline, is_string) = self.turn_item(item);
        if is_string {
            self.volatile_died(id, size, has_deadline);
            return;
        }
        match id {
            Some(id) => {
                self.turn.kept.log -= size;
                self.segments[id as usize].kept -= size as u32;
            }
            None => self.turn.kept.large -= size,
        }
    }

    /// The segment the item is in, `None` for a large one, its size, and
    /// whether it has a deadline and is a string.
    #[inline]
    fn turn_item(&self, at: ItemRef) -> (Option<u32>, usize, bool, bool) {
        let item = Item::parse(self.bytes(at));
        let id = (!at.is_large()).then_some((at.0 >> self.shift) as u32);
        let has_deadline = item.deadline_ms().is_some();
        (id, item.size(), has_deadline, item.tag() == Tag::STRING)
    }

    // ---- The mark of use ----

    /// Notes that the item at `item` has been used. Writes to it only if
    /// that is news.
    #[inline]
    pub(crate) fn note_use(&mut self, item: ItemRef) {
        item::set_used(self.bytes_mut(item), true);
    }

    /// Takes the mark of use off the item at `item`.
    pub(crate) fn clear_use(&mut self, item: ItemRef) {
        item::set_used(self.bytes_mut(item), false);
    }

    // ---- Large items ----

    /// Entries of the table of large items, vacant ones included.
    pub(crate) fn large_slots(&self) -> usize {
        self.large.len()
    }

    /// Bytes of the large items.
    pub(crate) fn large_item_bytes(&self) -> usize {
        self.large_bytes
    }

    /// The large item in entry `slot` of the table, if there is one.
    pub(crate) fn large_item(&self, slot: usize) -> Option<ItemRef> {
        self.large
            .get(slot)?
            .as_ref()
            .map(|_| ItemRef(ItemRef::LARGE | slot as u64))
    }
}

/// `true` if `segment` is still the closed segment that entered the queue.
fn in_turn(segment: &Segment, opened: u64) -> bool {
    segment.state == State::Closed && segment.opened == opened
}

#[cfg(test)]
impl Log {
    /// Recounts what is counted for eviction. `live` is every live item.
    pub(crate) fn check_turn(&self, live: &[ItemRef]) {
        let mut volatile = vec![0u32; self.segments.len()];
        let (mut total, mut total_kept) = (Bytes::default(), Bytes::default());
        let mut kept = vec![0u32; self.segments.len()];
        for &at in live {
            let (id, size, has_deadline, is_string) = self.turn_item(at);
            let (sum, by_segment) = match self.turn.evicts {
                Evicts::All | Evicts::Volatile if !is_string => (&mut total_kept, &mut kept),
                Evicts::Volatile if has_deadline => (&mut total, &mut volatile),
                _ => continue,
            };
            match id {
                Some(id) => {
                    sum.log += size;
                    by_segment[id as usize] += size as u32;
                }
                None => sum.large += size,
            }
        }
        assert_eq!(self.turn.volatile, total, "bytes of items with a deadline");
        assert_eq!(self.turn.kept, total_kept, "bytes of collections");
        for (id, segment) in self.segments.iter().enumerate() {
            assert_eq!(segment.volatile, volatile[id], "segment {id}");
            assert_eq!(segment.kept, kept[id], "segment {id}");
        }
        if self.turn.evicts != Evicts::Nothing {
            // Every closed segment has its place in the turn.
            let mut waiting = [0; 2];
            for (id, segment) in self.segments.iter().enumerate() {
                if segment.state == State::Closed {
                    let class = usize::from(segment.survivor);
                    let entry = (id as u32, segment.opened);
                    assert!(self.turn.queues[class].contains(&entry), "segment {id}");
                    waiting[class] += 1;
                }
            }
            assert_eq!(self.turn.waiting, waiting);
        }
    }
}
