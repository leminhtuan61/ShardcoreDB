//! Where the chunks of a split list are, in their order.
//!
//! Only the two ends of a list change, so its chunks are a queue with two
//! ends, and the elements before a chunk are as many for as long as it is
//! there. Each chunk is kept with the *position* of its first element: a
//! number that counts on from the chunk before and that stays when elements
//! come or go at either end. The chunk an element is in is found by binary
//! search, and no change touches more than the chunk at its end.
//!
//! A chunk has a number of its own too, the one in its key. They are
//! consecutive, start anywhere and wrap around, as positions do.

use std::collections::VecDeque;

use super::End;
use super::table::RELEASED;
use crate::log::{ALLOC_OVERHEAD, ItemRef};

/// Chunks per page. Half a page is unused on average at each end; a page is
/// 256 bytes.
const PAGE: usize = 16;

#[derive(Clone, Copy)]
struct Slot {
    item: ItemRef,
    /// The position of the first element.
    first: u64,
}

const EMPTY: Slot = Slot {
    item: RELEASED,
    first: 0,
};

#[derive(Default)]
pub(crate) struct Sequence {
    pages: VecDeque<Box<[Slot; PAGE]>>,
    /// The number of the first chunk. Its slot is that number modulo `PAGE`
    /// in the first page.
    front: u32,
    len: usize,
    /// The position after the last element.
    end: u64,
    /// `front` and `len` when the record of the key was written to a
    /// snapshot: what the parts in it are counted from.
    recorded: (u32, usize),
}

impl Sequence {
    /// Number of chunks.
    #[inline]
    pub(super) fn len(&self) -> usize {
        self.len
    }

    /// The number of the chunk at `at`, which is below `len`.
    #[inline]
    pub(super) fn number(&self, at: usize) -> usize {
        self.front.wrapping_add(at as u32) as usize
    }

    /// The number of the chunk at an end.
    pub(super) fn number_at(&self, end: End) -> usize {
        match end {
            End::Front => self.number(0),
            End::Back => self.number(self.len - 1),
        }
    }

    /// The number of the `n`th chunk to be added at an end, from 0.
    pub(super) fn number_beyond(&self, end: End, n: usize) -> usize {
        match end {
            End::Front => self.front.wrapping_sub(1 + n as u32) as usize,
            End::Back => self.number(self.len + n),
        }
    }

    fn slot(&self, at: usize) -> &Slot {
        let at = self.front as usize % PAGE + at;
        &self.pages[at / PAGE][at % PAGE]
    }

    fn slot_mut(&mut self, at: usize) -> &mut Slot {
        let at = self.front as usize % PAGE + at;
        &mut self.pages[at / PAGE][at % PAGE]
    }

    fn slot_of(&mut self, number: usize) -> &mut Slot {
        let at = self.at(number).expect("no chunk has this number");
        self.slot_mut(at)
    }

    /// Where chunk `number` is in the order, if there is one.
    #[inline]
    fn at(&self, number: usize) -> Option<usize> {
        let at = (number as u32).wrapping_sub(self.front) as usize;
        (at < self.len).then_some(at)
    }

    #[inline]
    pub(super) fn item(&self, number: usize) -> Option<ItemRef> {
        self.at(number).map(|at| self.slot(at).item)
    }

    pub(super) fn set_item(&mut self, number: usize, item: ItemRef) {
        self.slot_of(number).item = item;
    }

    /// Adds a chunk of `count` elements at an end.
    pub(super) fn push(&mut self, end: End, item: ItemRef, count: usize) {
        let first = match end {
            End::Front if self.len > 0 => self.slot(0).first.wrapping_sub(count as u64),
            End::Front | End::Back => self.end,
        };
        if self.len == 0 || end == End::Back {
            self.end = self.end.wrapping_add(count as u64);
        }
        let used = match end {
            End::Front => {
                self.front = self.front.wrapping_sub(1);
                if self.front as usize % PAGE == PAGE - 1 || self.pages.is_empty() {
                    self.pages.push_front(Box::new([EMPTY; PAGE]));
                }
                0
            }
            End::Back => {
                if self.front as usize % PAGE + self.len >= self.pages.len() * PAGE {
                    self.pages.push_back(Box::new([EMPTY; PAGE]));
                }
                self.len
            }
        };
        self.len += 1;
        *self.slot_mut(used) = Slot { item, first };
    }

    /// Takes the chunk at an end off, with the elements that are counted
    /// for it.
    pub(super) fn pop(&mut self, end: End) {
        match end {
            End::Front => {
                *self.slot_mut(0) = EMPTY;
                self.front = self.front.wrapping_add(1);
                if (self.front as usize).is_multiple_of(PAGE) {
                    self.pages.pop_front();
                }
            }
            End::Back => {
                let last = self.len - 1;
                self.end = self.slot(last).first;
                *self.slot_mut(last) = EMPTY;
                if (self.front as usize % PAGE + last).is_multiple_of(PAGE) {
                    self.pages.pop_back();
                }
            }
        }
        self.len -= 1;
        if self.len == 0 {
            self.pages.clear();
        }
        if self.pages.len() * 4 <= self.pages.capacity() {
            self.pages.shrink_to(self.pages.len() * 2);
        }
    }

    /// `count` elements have been added to the chunk at an end.
    pub(super) fn grow(&mut self, end: End, count: usize) {
        match end {
            End::Front => {
                let first = &mut self.slot_mut(0).first;
                *first = first.wrapping_sub(count as u64);
            }
            End::Back => self.end = self.end.wrapping_add(count as u64),
        }
    }

    /// `count` elements have been taken from the chunk at an end, which
    /// still has others.
    pub(super) fn shrink(&mut self, end: End, count: usize) {
        match end {
            End::Front => {
                let first = &mut self.slot_mut(0).first;
                *first = first.wrapping_add(count as u64);
            }
            End::Back => self.end = self.end.wrapping_sub(count as u64),
        }
    }

    /// Where the chunk is that has element `index` of the list, and the
    /// index of the element in it. There must be such an element.
    pub(super) fn locate(&self, index: usize) -> (usize, usize) {
        let start = self.slot(0).first;
        let before = |at: usize| self.slot(at).first.wrapping_sub(start) as usize;
        let (mut low, mut high) = (0, self.len);
        // The chunk at `low` begins at or before the element, the one at
        // `high` after it.
        while high - low > 1 {
            let middle = low + (high - low) / 2;
            if before(middle) <= index {
                low = middle;
            } else {
                high = middle;
            }
        }
        (low, index - before(low))
    }

    /// The record of the key goes into a snapshot now.
    pub(super) fn record(&mut self) {
        self.recorded = (self.front, self.len);
    }

    /// How many chunks there were then, and the number of the `part`th.
    pub(super) fn recorded_len(&self) -> usize {
        self.recorded.1
    }

    pub(super) fn recorded_number(&self, part: usize) -> usize {
        self.recorded.0.wrapping_add(part as u32) as usize
    }

    /// Which part of the snapshot chunk `number` is.
    pub(super) fn part_of(&self, number: usize) -> usize {
        (number as u32).wrapping_sub(self.recorded.0) as usize
    }

    /// Bytes held on the heap.
    pub(super) fn memory_bytes(&self) -> usize {
        if self.pages.capacity() == 0 {
            return 0;
        }
        self.pages.capacity() * size_of::<Box<[Slot; PAGE]>>()
            + ALLOC_OVERHEAD
            + self.pages.len() * (size_of::<[Slot; PAGE]>() + ALLOC_OVERHEAD)
    }
}

#[cfg(test)]
impl Sequence {
    /// Starts to count at other numbers, so that tests can reach the point
    /// where they wrap around.
    pub(super) fn start_at(&mut self, front: u32, position: u64) {
        assert_eq!(self.len, 0);
        (self.front, self.end) = (front, position);
    }

    /// Number of elements.
    pub(super) fn elements(&self) -> usize {
        match self.len {
            0 => 0,
            _ => self.end.wrapping_sub(self.slot(0).first) as usize,
        }
    }

    /// Number of elements of the chunk at `at`.
    pub(super) fn count(&self, at: usize) -> usize {
        let next = match at + 1 < self.len {
            true => self.slot(at + 1).first,
            false => self.end,
        };
        next.wrapping_sub(self.slot(at).first) as usize
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot_tests::Rng;

    /// Against a `VecDeque` of item and count, through both wrap-arounds.
    #[test]
    fn it_is_a_queue_with_two_ends() {
        for seed in 0..if cfg!(miri) { 2 } else { 60 } {
            let mut rng = Rng(seed);
            let mut sequence = Sequence::default();
            sequence.start_at(5u32.wrapping_sub(seed as u32), 9u64.wrapping_sub(seed));
            let mut model: VecDeque<(u64, usize)> = VecDeque::new();
            let mut next = 0;
            for step in 0..if cfg!(miri) { 150 } else { 2_000 } {
                let end = [End::Front, End::Back][rng.below(2) as usize];
                let growing = (step / 300_usize).is_multiple_of(2);
                if rng.below(8) < if growing { 5 } else { 2 } {
                    let count = 1 + rng.below(70) as usize;
                    let number = sequence.number_beyond(end, 0);
                    sequence.push(end, ItemRef::from_raw(next), count);
                    assert_eq!(sequence.number_at(end), number);
                    match end {
                        End::Front => model.push_front((next, count)),
                        End::Back => model.push_back((next, count)),
                    }
                    next += 1;
                } else if let Some(at) = model.len().checked_sub(1) {
                    let at = if end == End::Front { 0 } else { at };
                    if rng.one_in(3) {
                        sequence.pop(end);
                        model.remove(at);
                    } else if rng.one_in(2) {
                        sequence.grow(end, 2);
                        model[at].1 += 2;
                    } else if model[at].1 > 1 {
                        sequence.shrink(end, 1);
                        model[at].1 -= 1;
                    }
                }
                assert_eq!(sequence.len(), model.len());
                let elements: usize = model.iter().map(|chunk| chunk.1).sum();
                assert_eq!(sequence.elements(), elements);
                let mut before = 0;
                for (at, &(raw, count)) in model.iter().enumerate() {
                    let item = sequence.item(sequence.number(at));
                    assert_eq!(item, Some(ItemRef::from_raw(raw)));
                    assert_eq!(sequence.count(at), count);
                    if step % 16 == 0 {
                        assert_eq!(sequence.locate(before), (at, 0));
                        assert_eq!(sequence.locate(before + count - 1), (at, count - 1));
                    }
                    before += count;
                }
                assert_eq!(sequence.item(sequence.number(model.len())), None);
                // 16 bytes per chunk, a page at either end, and the table
                // of the pages, of which a quarter or more is in use.
                let most = (model.len() + 2 * PAGE) * 19 + 400;
                assert!(sequence.memory_bytes() <= most);
            }
        }
    }
}
