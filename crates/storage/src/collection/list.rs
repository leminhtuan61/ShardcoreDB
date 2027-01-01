//! Lists: elements in an order, added and removed at the two ends.
//!
//! The chunks of a split list follow each other (see
//! [`sequence`](super::sequence)). Only the chunk at an end changes, and in place: it
//! is created with room for more elements, a push writes into that room, and
//! a pop marks what it takes as unused. So neither leaves garbage until a
//! chunk is full or empty. What an operation costs does not depend on the
//! length of the list: it reads one chunk, and finding the one with a given
//! element takes a binary search.
//!
//! A chunk holds elements of [`Limits::chunk_bytes`](super::table::Limits)
//! bytes at most, whatever their number, or a single element that is longer.

use std::ops::{ControlFlow, Range};

use super::element::{self, Entry, TAG_UNUSED};
use super::field_key::FieldKey;
use super::hash::{Found, Images, Pair, Work, chunk_item, keeps_item, pad, totals_of};
use super::table::Totals;
use super::{CollectionError, Element, End, Kind, ListSize, ListStore, WrongType};
use crate::engine::{Engine, hash_key};
use crate::item::Item;
use crate::{StoreError, check_lengths};

/// The contents of new chunks and the number of elements of each, from the
/// one next to the list to the one at the end.
#[derive(Default)]
struct Cut {
    images: Images,
    counts: Vec<usize>,
}

impl Cut {
    /// Distributes encoded elements, which are to be added at `end` in this
    /// order, to chunks of up to `limit` bytes. The last one gets room for
    /// as many more as fit, if they are as long as its last element.
    fn new<'a>(elements: impl Iterator<Item = &'a [u8]>, end: End, limit: usize) -> Self {
        let mut cut = Self::default();
        let (mut group, mut bytes) = (Vec::new(), 0);
        for element in elements {
            if bytes > 0 && bytes + element.len() > limit {
                cut.add(&group, end, bytes, bytes);
                group.clear();
                bytes = 0;
            }
            group.push(element);
            bytes += element.len();
        }
        if let Some(last) = group.last() {
            let room = limit / last.len() * last.len();
            cut.add(&group, end, bytes, room.max(bytes));
        }
        cut
    }

    /// Adds a chunk of `len` bytes with the elements `group` of `bytes`.
    fn add(&mut self, group: &[&[u8]], end: End, bytes: usize, len: usize) {
        let mut image = Vec::with_capacity(len);
        match end {
            End::Front => {
                image.resize(len - bytes, TAG_UNUSED);
                image.extend(group.iter().rev().copied().flatten());
            }
            End::Back => {
                image.extend(group.iter().copied().flatten());
                pad(&mut image, len);
            }
        }
        self.images.push(&image);
        self.counts.push(group.len());
    }
}

/// The pairs of `work` as elements, in the order they are added.
fn encoded<'a>(pairs: &'a [Pair], arena: &'a [u8]) -> impl Iterator<Item = &'a [u8]> {
    pairs.iter().map(|pair| &arena[pair.start..pair.end])
}

/// Calls `visit` with up to `count` of `elements` at an end, from the end
/// inwards. Returns how many there were and where the others are.
fn outermost(
    elements: &[u8],
    end: End,
    count: usize,
    visit: &mut dyn FnMut(Element<'_>),
) -> (usize, Range<usize>) {
    let mut entries = element::entries(elements, Kind::List);
    let mut take = |entry: &Entry| visit(element::decode(entry.field(elements)));
    match end {
        End::Front => {
            let (mut taken, mut rest) = (0, 0);
            for entry in entries.take(count) {
                take(&entry);
                taken += 1;
                rest = entry.end;
            }
            (taken, rest..elements.len())
        }
        End::Back if count == 1 => {
            let last = entries
                .by_ref()
                .last()
                .expect("a list without elements is removed");
            take(&last);
            (1, 0..last.start)
        }
        End::Back => {
            let entries: Vec<Entry> = entries.collect();
            let from = entries.len().saturating_sub(count);
            entries[from..].iter().rev().for_each(&mut take);
            (entries.len() - from, 0..entries[from].start)
        }
    }
}

impl Engine {
    /// Adds the elements in `work` at an end of the list `key` holds, or
    /// creates it. Returns how many elements it has then.
    pub(super) fn push_elements(
        &mut self,
        key: &[u8],
        end: End,
        work: &mut Work,
        now_ms: u64,
    ) -> Result<usize, CollectionError> {
        let found = self.find(key, Kind::List, now_ms)?;
        if let Some(found) = found
            && let Some(id) = self.split_of(found)
        {
            return Ok(self.push_to_chunks(found, id, end, work)?);
        }
        Ok(self.push_to_packed(found, key, end, work)?)
    }

    /// Adds the elements in `work` to a packed list, or to a new one.
    pub(super) fn push_to_packed(
        &mut self,
        found: Option<Found>,
        key: &[u8],
        end: End,
        work: &mut Work,
    ) -> Result<usize, StoreError> {
        let Work {
            arena,
            pairs,
            image,
            ..
        } = work;
        let limits = self.collections.limits;
        let old = match found {
            Some(found) => element::used(Item::parse(self.log.bytes(found.item)).value()),
            None => &[],
        };
        let count = element::entries(old, Kind::List).count() + pairs.len();
        let bytes = old.len() + arena.len();
        if count > 1 && (count > limits.packed_entries || bytes > limits.packed_bytes) {
            let mut entries: Vec<Entry> = element::entries(old, Kind::List).collect();
            if end == End::Front {
                entries.reverse();
            }
            let elements = entries.iter().map(|entry| entry.field(old));
            let cut = Cut::new(
                elements.chain(encoded(pairs, arena)),
                end,
                limits.chunk_bytes,
            );
            let mut totals = totals_of(&self.collections, old, Kind::List);
            for pair in pairs.iter() {
                totals += pair.totals(&self.collections);
            }
            self.split_list(found, key, end, &cut, totals)?;
            return Ok(count);
        }
        match end {
            End::Front => {
                let elements = pairs.iter().rev();
                image.extend(elements.flat_map(|pair| &arena[pair.start..pair.end]));
                image.extend_from_slice(old);
            }
            End::Back => {
                image.extend_from_slice(old);
                image.extend_from_slice(arena);
            }
        }
        match found {
            Some(found) => self.write_packed(found, key, image)?,
            None => self.insert_key(key, hash_key(key), image, None, Kind::List.packed())?,
        }
        Ok(count)
    }

    /// Makes `key` hold a split list of the chunks in `cut`, in place of the
    /// packed one at `found` if there is one. Nothing has changed if it
    /// fails.
    fn split_list(
        &mut self,
        found: Option<Found>,
        key: &[u8],
        end: End,
        cut: &Cut,
        totals: Totals,
    ) -> Result<(), StoreError> {
        let numbers = super::sequence::Sequence::default();
        let numbers = (0..cut.counts.len()).map(|at| numbers.number_beyond(end, at));
        let (id, items) = self.link_split(
            Kind::List,
            found,
            key,
            FieldKey::NONE,
            &cut.images,
            numbers,
            None,
        )?;
        for ((item, size), &count) in items.into_iter().zip(&cut.counts) {
            self.collections.push_chunk_at(id, end, item, size, count);
        }
        self.collections.get_mut(id).totals = totals;
        Ok(())
    }

    /// Adds the elements in `work` to a split list. Nothing has changed if
    /// it fails.
    fn push_to_chunks(
        &mut self,
        found: Found,
        id: u32,
        end: End,
        work: &mut Work,
    ) -> Result<usize, StoreError> {
        let Work {
            arena,
            pairs,
            image,
            ..
        } = work;
        let list = self.collections.get(id).sequence();
        let number = list.number_at(end);
        let (_, item) = chunk_item(&self.log, &self.collections, id, number);
        let value = item.value();
        let start = element::unused_before(value);
        let stop = start + element::used(&value[start..]).len();
        let (len, free) = match end {
            End::Front => (value.len(), start),
            End::Back => (value.len(), value.len() - stop),
        };

        // Those that fit go into the chunk at the end, the others into new
        // ones, for which there has to be memory first.
        let (mut fit, mut bytes) = (0, 0);
        while fit < pairs.len() && bytes + pairs[fit].end - pairs[fit].start <= free {
            bytes += pairs[fit].end - pairs[fit].start;
            fit += 1;
        }
        let rest = &pairs[fit..];
        let cut = Cut::new(
            encoded(rest, arena),
            end,
            self.collections.limits.chunk_bytes,
        );
        let numbers: Vec<usize> = (0..cut.counts.len())
            .map(|at| list.number_beyond(end, at))
            .collect();
        let items = self.append_chunks(id, &cut.images, numbers.into_iter(), 0)?;

        self.begin_change(found);
        if fit > 0 {
            let at = match end {
                End::Front => {
                    let elements = pairs[..fit].iter().rev();
                    image.extend(elements.flat_map(|pair| &arena[pair.start..pair.end]));
                    start - bytes
                }
                End::Back => {
                    image.extend_from_slice(&arena[..bytes]);
                    if bytes < free {
                        image.push(TAG_UNUSED);
                    }
                    stop
                }
            };
            self.patch_chunk(found, id, number, at, image);
            let list = self.collections.get_mut(id).sequence_mut();
            list.grow(end, fit);
        }
        if !items.is_empty() {
            // Nothing is added to this one any more: what it does not need
            // is given back, if that is worth a copy.
            if !keeps_item(stop - start + bytes, len) {
                self.load_chunk(id, number, image);
                self.write_chunk(found, id, number, image)
                    .expect("writing fewer bytes needs no memory");
            }
            for ((item, size), &count) in items.into_iter().zip(&cut.counts) {
                self.collections.push_chunk_at(id, end, item, size, count);
            }
        }
        let mut totals = self.collections.get(id).totals;
        for pair in pairs.iter() {
            totals += pair.totals(&self.collections);
        }
        self.collections.get_mut(id).totals = totals;
        Ok(totals.entries)
    }

    /// Writes `bytes` over a part of the value of a chunk, from `at` on.
    fn patch_chunk(&mut self, found: Found, id: u32, number: usize, at: usize, bytes: &[u8]) {
        self.preserve_chunk(found, id, number);
        let (item_ref, item) = chunk_item(&self.log, &self.collections, id, number);
        let at = item.value_offset() + at;
        self.log.patch(item_ref, at, bytes);
        self.mark(item_ref);
    }

    fn pop_from_packed(
        &mut self,
        found: Found,
        key: &[u8],
        end: End,
        count: usize,
        image: &mut Vec<u8>,
        visit: &mut dyn FnMut(Element<'_>),
    ) -> usize {
        let item = Item::parse(self.log.bytes(found.item));
        let elements = element::used(item.value());
        let (taken, rest) = outermost(elements, end, count, visit);
        if rest.is_empty() {
            self.remove(found.pos, found.item);
        } else {
            image.extend_from_slice(&elements[rest]);
            self.write_packed(found, key, image)
                .expect("removing elements needs no memory");
        }
        taken
    }

    #[allow(clippy::too_many_arguments)]
    fn pop_from_chunks(
        &mut self,
        found: Found,
        id: u32,
        key: &[u8],
        end: End,
        count: usize,
        image: &mut Vec<u8>,
        visit: &mut dyn FnMut(Element<'_>),
    ) -> usize {
        let mut left = count;
        while left > 0 {
            let list = self.collections.get(id);
            let number = list.sequence().number_at(end);
            let (item_ref, item) = chunk_item(&self.log, &self.collections, id, number);
            let (value, size) = (item.value(), item.size());
            let start = element::unused_before(value);
            let elements = element::used(&value[start..]);
            let (taken, rest) = outermost(elements, end, left, visit);
            left -= taken;
            if rest.is_empty() && list.len() == 1 {
                self.remove(found.pos, found.item);
                return count - left;
            }
            let gone = match end {
                End::Front => 0..rest.start,
                End::Back => rest.end..elements.len(),
            };
            let totals = totals_of(&self.collections, &elements[gone.clone()], Kind::List);
            self.begin_change(found);
            if rest.is_empty() {
                self.preserve_chunk(found, id, number);
                self.collections.pop_chunk_at(id, end, size);
                self.log.free(item_ref, size);
            } else {
                image.clear();
                // At the back one byte says that the rest is unused.
                let marks = match end {
                    End::Front => gone.len(),
                    End::Back => 1,
                };
                image.resize(marks, TAG_UNUSED);
                self.patch_chunk(found, id, number, start + gone.start, image);
                let list = self.collections.get_mut(id).sequence_mut();
                list.shrink(end, taken);
            }
            self.collections.get_mut(id).totals -= totals;
        }
        self.pack_short(found, id, key);
        count
    }

    /// Packs a split list that has come down to half of what a packed one
    /// can hold, so that one of about that length does not change its form
    /// with every push and pop. If there is no memory for it, a later pop
    /// tries again.
    fn pack_short(&mut self, found: Found, id: u32, key: &[u8]) {
        let limits = self.collections.limits;
        let list = self.collections.get(id);
        if 2 * list.totals.entries > limits.packed_entries
            || 2 * list.totals.load > limits.packed_bytes
        {
            return;
        }
        let bytes: usize = (0..list.len())
            .map(|at| {
                let (_, item) = chunk_item(&self.log, &self.collections, id, list.number(at));
                element::in_chunk(item.value(), Kind::List).len()
            })
            .sum();
        // A single long element counts for less than it is.
        if bytes <= limits.packed_bytes {
            let _ = self.pack(found, id, key);
        }
    }
}

impl ListStore for Engine {
    fn list_push(
        &mut self,
        key: &[u8],
        end: End,
        elements: &[&[u8]],
        now_ms: u64,
    ) -> Result<usize, CollectionError> {
        check_lengths(key, &[])?;
        for element in elements {
            check_lengths(&[], element)?;
        }
        if elements.is_empty() {
            return Ok(self.list_size(key, now_ms)?.elements);
        }
        let bytes = elements.iter().map(|element| element.len());
        self.before_write(key, bytes.sum(), now_ms);
        self.with_work(Kind::List, |engine, work| {
            for element in elements {
                work.push_member(element);
            }
            engine.push_elements(key, end, work, now_ms)
        })
    }

    fn list_pop(
        &mut self,
        key: &[u8],
        end: End,
        count: usize,
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>),
    ) -> Result<usize, WrongType> {
        let Some(found) = self.find(key, Kind::List, now_ms)? else {
            return Ok(0);
        };
        if count == 0 {
            return Ok(0);
        }
        let split = self.split_of(found);
        Ok(self.with_work(Kind::List, |engine, work| {
            let image = &mut work.image;
            match split {
                Some(id) => engine.pop_from_chunks(found, id, key, end, count, image, visit),
                None => engine.pop_from_packed(found, key, end, count, image, visit),
            }
        }))
    }

    fn list_size(&mut self, key: &[u8], now_ms: u64) -> Result<ListSize, WrongType> {
        let Some(found) = self.find(key, Kind::List, now_ms)? else {
            return Ok(ListSize::default());
        };
        let totals = self.totals(found);
        Ok(ListSize {
            elements: totals.entries,
            bytes: totals.field_bytes,
        })
    }

    fn list_range(
        &mut self,
        key: &[u8],
        from: usize,
        count: usize,
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>) -> ControlFlow<()>,
    ) -> Result<(), WrongType> {
        let Some(found) = self.find(key, Kind::List, now_ms)? else {
            return Ok(());
        };
        let mut left = count;
        let mut pass = |elements: &[u8], skipped: usize| {
            for entry in element::entries(elements, Kind::List).skip(skipped) {
                if left == 0 {
                    return ControlFlow::Break(());
                }
                left -= 1;
                visit(element::decode(entry.field(elements)))?;
            }
            ControlFlow::Continue(())
        };
        let Some(id) = self.split_of(found) else {
            let item = Item::parse(self.log.bytes(found.item));
            let _ = pass(item.value(), from);
            return Ok(());
        };
        let list = self.collections.get(id);
        if from >= list.totals.entries {
            return Ok(());
        }
        let (first, mut skipped) = list.sequence().locate(from);
        for at in first..list.len() {
            let (_, item) = chunk_item(&self.log, &self.collections, id, list.number(at));
            let elements = element::in_chunk(item.value(), Kind::List);
            if pass(elements, skipped).is_break() {
                break;
            }
            skipped = 0;
        }
        Ok(())
    }
}
