//! Hashes: fields with a value each.
//!
//! Every change is built as the new contents of one item (the packed hash,
//! or a chunk) and then written like a value of a string is: over the old
//! item if the size stays, appended otherwise. The bytes are only
//! put in place of the old ones once nothing can fail any more.
//!
//! # Snapshots
//!
//! The rule for keys is the rule for chunks: what the snapshot in progress
//! still needs is serialized before it is changed. For a split hash that is
//! first the record of the key ([`Engine::begin_change`]), which every
//! function here that changes chunks expects to have been done, and then
//! the chunk ([`Engine::preserve_chunk`]).

use std::ops::ControlFlow;

use super::element::{self, Element, Entry};
use super::table::{CHUNK_KEY_LEN, Collections, Shape, Totals, chunk_key, chunk_of, partner};
use super::{CollectionError, CollectionStore, HashSize, KeyType, WrongType};
use crate::engine::{Engine, hash_key};
use crate::index::Pos;
use crate::item::{Item, Tag, item_size};
use crate::log::{ItemRef, Log, Target};
use crate::snapshot::encode_hash_part;
use crate::{SetExpiry, SetOptions, StoreError, check_lengths};

/// The most bytes the elements of one item may take. Item headers and
/// snapshot records hold lengths of 32 bits; a chunk only gets here when
/// several values of hundreds of megabytes share it.
const MAX_ELEMENTS: usize = 3 << 30;

/// A buffer larger than this is not kept between operations.
const MAX_KEPT: usize = 64 * 1024;

/// While there are more pairs to write than this per chunk, a split hash
/// gets its new chunks before the pairs instead of after them.
pub(super) const PAIRS_PER_CHUNK: usize = 8;

/// The key of a hash as an operation has found it.
#[derive(Clone, Copy)]
pub(super) struct Found {
    pos: Pos,
    item: ItemRef,
}

/// An encoded pair in [`Work::arena`]: the field from `start`, the value
/// from `value` to `end`.
struct Pair {
    start: usize,
    value: usize,
    end: usize,
    /// Lengths as the client sees them.
    field_len: usize,
    value_len: usize,
    chunk: usize,
}

impl Pair {
    fn totals(&self, collections: &Collections) -> Totals {
        Totals {
            entries: 1,
            load: collections.limits.weight(self.end - self.start),
            field_bytes: self.field_len,
            value_bytes: self.value_len,
        }
    }
}

/// Buffers of an operation, kept for the next one.
#[derive(Default)]
pub(crate) struct Work {
    /// The pairs or fields of the command, encoded.
    arena: Vec<u8>,
    pairs: Vec<Pair>,
    /// The new contents of the item being written.
    image: Vec<u8>,
}

impl Work {
    pub(crate) fn memory_bytes(&self) -> usize {
        self.arena.capacity() + self.image.capacity() + self.pairs.capacity() * size_of::<Pair>()
    }

    fn clear(&mut self) {
        self.arena.clear();
        self.pairs.clear();
        self.image.clear();
    }

    /// Gives large buffers back.
    fn trim(&mut self) {
        if self.memory_bytes() > MAX_KEPT {
            *self = Self::default();
        }
    }

    fn push(&mut self, field: &[u8], value: &[u8]) {
        let start = self.arena.len();
        element::encode(&mut self.arena, field);
        let middle = self.arena.len();
        element::encode(&mut self.arena, value);
        self.pairs.push(Pair {
            start,
            value: middle,
            end: self.arena.len(),
            field_len: field.len(),
            value_len: value.len(),
            chunk: 0,
        });
    }

    /// Takes over the entries of encoded `elements`.
    pub(super) fn push_elements(&mut self, elements: &[u8]) {
        let base = self.arena.len();
        self.arena.extend_from_slice(elements);
        for entry in element::entries(elements) {
            self.pairs.push(Pair {
                start: base + entry.start,
                value: base + entry.value,
                end: base + entry.end,
                field_len: element::decode(entry.field(elements)).text_len(),
                value_len: element::decode(entry.value(elements)).text_len(),
                chunk: 0,
            });
        }
    }

    /// Puts pair `at` into the image, which holds whole entries, and keeps
    /// `totals` up to date. Returns whether the field is new.
    fn put(
        &mut self,
        at: usize,
        only_new: bool,
        collections: &Collections,
        totals: &mut Totals,
    ) -> bool {
        let Self {
            arena,
            pairs,
            image,
        } = self;
        let pair = &pairs[at];
        let old = element::find(image, &arena[pair.start..pair.value]);
        match old {
            Some(_) if only_new => return false,
            Some(entry) => {
                *totals -= entry_totals(collections, image, entry);
                image.splice(
                    entry.value..entry.end,
                    arena[pair.value..pair.end].iter().copied(),
                );
            }
            None => image.extend_from_slice(&arena[pair.start..pair.end]),
        }
        *totals += pair.totals(collections);
        old.is_none()
    }
}

fn entry_totals(collections: &Collections, elements: &[u8], entry: Entry) -> Totals {
    Totals {
        entries: 1,
        load: collections.limits.weight(entry.end - entry.start),
        field_bytes: element::decode(entry.field(elements)).text_len(),
        value_bytes: element::decode(entry.value(elements)).text_len(),
    }
}

/// The totals of a packed hash.
pub(super) fn totals_of(collections: &Collections, elements: &[u8]) -> Totals {
    let mut totals = Totals::default();
    for entry in element::entries(elements) {
        totals += entry_totals(collections, elements, entry);
    }
    totals
}

/// Whether elements of `new` bytes are written over a value of `old` bytes
/// although they are shorter, leaving the rest unused. That saves the
/// garbage of a new item, at the price of up to an eighth of the memory.
fn keeps_item(new: usize, old: usize) -> bool {
    new <= old && old - new <= (old / 8).max(16)
}

/// Fills an image up to `len` bytes, marking the added ones as unused.
fn pad(image: &mut Vec<u8>, len: usize) {
    if image.len() < len {
        image.push(element::TAG_UNUSED);
        image.resize(len, 0);
    }
}

/// The number of the collection in the value of the key of a split one.
pub(crate) fn split_id(item: &Item<'_>) -> u32 {
    let value = item.value();
    u32::from_le_bytes([value[0], value[1], value[2], value[3]])
}

/// The live or unreleased chunk `chunk` of a collection.
pub(super) fn chunk_item<'a>(
    log: &'a Log,
    collections: &Collections,
    id: u32,
    chunk: usize,
) -> (ItemRef, Item<'a>) {
    let item_ref = collections
        .get(id)
        .chunk(chunk)
        .expect("the chunk of a live collection has been released");
    (item_ref, Item::parse(log.bytes(item_ref)))
}

/// Reading.
impl Engine {
    /// The hash `key` holds, `None` if the key is missing or expired.
    fn find_hash(&mut self, key: &[u8], now_ms: u64) -> Result<Option<Found>, WrongType> {
        let Some((pos, item)) = self.lookup(key, hash_key(key), now_ms) else {
            return Ok(None);
        };
        if !Item::parse(self.log.bytes(item)).tag().is_hash() {
            return Err(WrongType);
        }
        Ok(Some(Found { pos, item }))
    }

    /// The elements among which the encoded `field` would be.
    fn elements_for<'a>(&'a self, item: &Item<'a>, field: &[u8]) -> &'a [u8] {
        if item.tag() != Tag::SPLIT_HASH {
            return item.value();
        }
        let id = split_id(item);
        let hash = self.collections.hash_field(field);
        let chunk = chunk_of(hash, self.collections.get(id).len());
        chunk_item(&self.log, &self.collections, id, chunk)
            .1
            .value()
    }
}

/// Writing.
impl Engine {
    /// Has to be called before chunks of the split hash at `found` are
    /// changed: writes the record of its key to the snapshot in progress,
    /// if that still needs it, and marks the item so that the walk leaves
    /// it out.
    fn begin_change(&mut self, found: Found) {
        if self.snapshot_active() {
            self.preserve(found.pos.segment(), found.item);
            self.mark(found.item);
        }
    }

    /// Writes a chunk to the snapshot in progress if that still needs it.
    fn preserve_chunk(&mut self, found: Found, id: u32, chunk: usize) {
        let Self {
            log,
            snapshot,
            collections,
            ..
        } = self;
        let Some(snapshot) = snapshot else {
            return;
        };
        let (item_ref, item) = chunk_item(log, collections, id, chunk);
        if snapshot.needs_chunk(collections.get(id), &item) {
            let key = Item::parse(log.bytes(found.item)).key();
            snapshot.records += 1;
            snapshot.parts += 1;
            snapshot.copied += 1;
            encode_hash_part(&mut snapshot.buffer, key, element::used(item.value()));
            log.set_version(item_ref, u32::from(snapshot.epoch));
        }
    }

    /// Adds a key that is not in the index.
    pub(super) fn insert_key(
        &mut self,
        key: &[u8],
        hash: u64,
        value: &[u8],
        deadline_ms: Option<u64>,
        tag: Tag,
    ) -> Result<(), StoreError> {
        let item = self.log.append(Target::Head, key, value, deadline_ms)?;
        self.log.set_tag(item, tag);
        self.expiring += usize::from(deadline_ms.is_some());
        self.mark(item);
        let log = &self.log;
        self.index.insert(hash, item, |item| {
            hash_key(Item::parse(log.bytes(item)).key())
        });
        Ok(())
    }

    /// Replaces the elements of the packed hash at `found` with
    /// `work.image`. Cannot fail if they are no longer than before.
    fn write_packed(
        &mut self,
        found: Found,
        key: &[u8],
        image: &mut Vec<u8>,
    ) -> Result<(), StoreError> {
        let item = Item::parse(self.log.bytes(found.item));
        let old_len = item.value().len();
        let deadline_ms = item.deadline_ms();
        if keeps_item(image.len(), old_len) {
            pad(image, old_len);
        }
        let mut result = self.rewrite(found.pos, found.item, key, image, deadline_ms);
        if result.is_err() && image.len() < old_len {
            pad(image, old_len);
            result = self.rewrite(found.pos, found.item, key, image, deadline_ms);
        }
        result?;
        self.log.set_tag(self.index.item(found.pos), Tag::HASH);
        Ok(())
    }

    fn append_chunk(
        &mut self,
        id: u32,
        chunk: usize,
        elements: &[u8],
    ) -> Result<ItemRef, StoreError> {
        if elements.len() > MAX_ELEMENTS {
            return Err(StoreError::OutOfMemory);
        }
        let key = chunk_key(id, chunk);
        let item = self.log.append(Target::Head, &key, elements, None)?;
        self.log.set_tag(item, Tag::CHUNK);
        self.mark(item);
        Ok(item)
    }

    /// Writes `image` over a chunk whose value has that length.
    fn write_chunk_in_place(&mut self, found: Found, id: u32, chunk: usize, image: &[u8]) {
        self.preserve_chunk(found, id, chunk);
        let (item, _) = chunk_item(&self.log, &self.collections, id, chunk);
        self.log
            .write_in_place(item, &chunk_key(id, chunk), image, None);
        self.log.set_tag(item, Tag::CHUNK);
        self.mark(item);
    }

    /// Makes `new`, with elements of `len` bytes, the item of a chunk and
    /// releases the old one.
    fn replace_chunk(&mut self, found: Found, id: u32, chunk: usize, new: ItemRef, len: usize) {
        self.preserve_chunk(found, id, chunk);
        let (old, item) = chunk_item(&self.log, &self.collections, id, chunk);
        let old_size = item.size();
        let new_size = item_size(CHUNK_KEY_LEN, len, false);
        self.collections
            .replace_chunk(id, chunk, new, old_size, new_size);
        self.log.free(old, old_size);
    }

    /// Replaces the elements of a chunk with `image`. Cannot fail if they
    /// are no longer than before.
    fn write_chunk(
        &mut self,
        found: Found,
        id: u32,
        chunk: usize,
        image: &mut Vec<u8>,
    ) -> Result<(), StoreError> {
        let (_, item) = chunk_item(&self.log, &self.collections, id, chunk);
        let old_len = item.value().len();
        if !keeps_item(image.len(), old_len) {
            match self.append_chunk(id, chunk, image) {
                Ok(new) => {
                    self.replace_chunk(found, id, chunk, new, image.len());
                    return Ok(());
                }
                Err(error) if image.len() > old_len => return Err(error),
                Err(_) => {}
            }
        }
        pad(image, old_len);
        self.write_chunk_in_place(found, id, chunk, image);
        Ok(())
    }

    /// Adds one chunk to a split hash: divides the chunk it takes its
    /// entries from. Changes nothing if there is no memory for both halves,
    /// so a hash never takes more for having been divided than the header
    /// of an item and what [`keeps_item`] leaves unused.
    fn divide(&mut self, found: Found, id: u32) -> Result<(), StoreError> {
        let new = self.collections.get(id).len();
        let source = partner(new);
        let (_, item) = chunk_item(&self.log, &self.collections, id, source);
        let elements = item.value();
        let old_len = elements.len();
        let (mut stay, mut go) = (Vec::new(), Vec::new());
        for entry in element::entries(elements) {
            let hash = self.collections.hash_field(entry.field(elements));
            let side = if chunk_of(hash, new + 1) == new {
                &mut go
            } else {
                &mut stay
            };
            side.extend_from_slice(&elements[entry.start..entry.end]);
        }
        let size = item_size(CHUNK_KEY_LEN, go.len(), false);
        let item = self.append_chunk(id, new, &go)?;
        if keeps_item(stay.len(), old_len) {
            pad(&mut stay, old_len);
            self.write_chunk_in_place(found, id, source, &stay);
        } else {
            match self.append_chunk(id, source, &stay) {
                Ok(rest) => self.replace_chunk(found, id, source, rest, stay.len()),
                Err(error) => {
                    self.log.free(item, size);
                    return Err(error);
                }
            }
        }
        self.collections.push_chunk(id, item, size);
        Ok(())
    }

    /// Takes one chunk off a split hash of more than two: merges the last
    /// with the one it was divided from. Changes nothing if there is no
    /// memory for it.
    fn merge(&mut self, found: Found, id: u32) -> Result<(), StoreError> {
        let last = self.collections.get(id).len() - 1;
        let into = partner(last);
        let mut image = Vec::new();
        for chunk in [into, last] {
            let (_, item) = chunk_item(&self.log, &self.collections, id, chunk);
            image.extend_from_slice(element::used(item.value()));
        }
        self.write_chunk(found, id, into, &mut image)?;
        self.preserve_chunk(found, id, last);
        let (item_ref, item) = chunk_item(&self.log, &self.collections, id, last);
        let size = item.size();
        self.collections.pop_chunk(id, size);
        self.log.free(item_ref, size);
        Ok(())
    }

    /// Turns a split hash of two chunks into a packed one.
    fn pack(&mut self, found: Found, id: u32, key: &[u8]) -> Result<(), StoreError> {
        let mut image = Vec::new();
        for chunk in 0..2 {
            let (_, item) = chunk_item(&self.log, &self.collections, id, chunk);
            image.extend_from_slice(element::used(item.value()));
        }
        // The snapshot takes the chunks as they are, before the key stops
        // pointing at them.
        self.preserve_chunk(found, id, 0);
        self.preserve_chunk(found, id, 1);
        let deadline_ms = Item::parse(self.log.bytes(found.item)).deadline_ms();
        self.rewrite(found.pos, found.item, key, &image, deadline_ms)?;
        self.log.set_tag(self.index.item(found.pos), Tag::HASH);
        self.collections.retire(id, None);
        Ok(())
    }

    /// After `changes` entries have been added or removed: brings the
    /// number of chunks closer to what suits the hash, by a bounded number
    /// of steps. What there is no memory for is left to a later change.
    fn settle(&mut self, found: Found, id: u32, key: &[u8], changes: usize) {
        for _ in 0..2 * changes {
            let collection = self.collections.get(id);
            let chunks = collection.len();
            let step = match self.collections.limits.shape(&collection.totals, chunks) {
                Shape::Fits => return,
                Shape::Crowded => self.divide(found, id),
                // Created with the chunks it will need.
                Shape::Sparse if self.loading.is_some() => return,
                Shape::Sparse if chunks > 2 => self.merge(found, id),
                Shape::Sparse => {
                    // Whether that worked or not, there is nothing more to
                    // do here.
                    let _ = self.pack(found, id, key);
                    return;
                }
            };
            if step.is_err() {
                return;
            }
        }
    }

    /// Overwrites the value of a field in place if the field exists and its
    /// new value has the length of the old one. `None` if not.
    fn patch(
        &mut self,
        found: Found,
        chunk: Option<(u32, usize)>,
        work: &Work,
        only_new: bool,
    ) -> Option<usize> {
        let item_ref = match chunk {
            None => found.item,
            Some((id, chunk)) => chunk_item(&self.log, &self.collections, id, chunk).0,
        };
        let item = Item::parse(self.log.bytes(item_ref));
        let pair = &work.pairs[0];
        let elements = item.value();
        let entry = element::find(elements, &work.arena[pair.start..pair.value])?;
        if only_new {
            return Some(0);
        }
        if entry.end - entry.value != pair.end - pair.value {
            return None;
        }
        let old_len = element::decode(entry.value(elements)).text_len();
        let at = item.value_offset() + entry.value;
        match chunk {
            None => self.preserve(found.pos.segment(), item_ref),
            Some((id, chunk)) => {
                self.begin_change(found);
                self.preserve_chunk(found, id, chunk);
                let totals = &mut self.collections.get_mut(id).totals;
                totals.value_bytes = totals.value_bytes + pair.value_len - old_len;
            }
        }
        self.log
            .patch(item_ref, at, &work.arena[pair.value..pair.end]);
        self.mark(item_ref);
        Some(0)
    }

    /// Sets the pairs in `work` in a packed hash, or in a new one.
    pub(super) fn set_in_packed(
        &mut self,
        found: Option<Found>,
        key: &[u8],
        hash: u64,
        work: &mut Work,
        only_new: bool,
    ) -> Result<usize, StoreError> {
        if let Some(found) = found
            && work.pairs.len() == 1
            && let Some(added) = self.patch(found, None, work, only_new)
        {
            return Ok(added);
        }
        let limits = self.collections.limits;
        work.image.clear();
        if let Some(found) = found {
            let item = Item::parse(self.log.bytes(found.item));
            work.image.extend_from_slice(element::used(item.value()));
        }
        let mut totals = totals_of(&self.collections, &work.image);
        let before = totals.entries;
        for at in 0..work.pairs.len() {
            work.put(at, only_new, &self.collections, &mut totals);
            let too_large =
                work.image.len() > limits.packed_bytes || totals.entries > limits.packed_entries;
            if too_large && totals.entries > 1 {
                // The entries so far come first, and then the pairs that
                // are not among them.
                let Work {
                    arena,
                    pairs,
                    image,
                } = work;
                let rest = pairs.split_off(at + 1);
                pairs.clear();
                let image = std::mem::take(image);
                debug_assert!(!arena.is_empty());
                work.push_elements(&image);
                work.pairs.extend(rest);
                let entries = self.split(found, key, hash, work, only_new)?;
                return Ok(entries - before);
            }
        }
        if work.image.len() > MAX_ELEMENTS {
            return Err(StoreError::OutOfMemory);
        }
        match found {
            Some(found) => {
                let mut image = std::mem::take(&mut work.image);
                let result = self.write_packed(found, key, &mut image);
                work.image = image;
                result?;
            }
            None => self.insert_key(key, hash, &work.image, None, Tag::HASH)?,
        }
        Ok(totals.entries - before)
    }

    /// Creates a split hash from the pairs in `work` and makes `key` hold
    /// it, in place of the packed hash at `found` if there is one. Returns
    /// the number of its entries. Nothing has changed if it fails.
    fn split(
        &mut self,
        found: Option<Found>,
        key: &[u8],
        hash: u64,
        work: &mut Work,
        only_new: bool,
    ) -> Result<usize, StoreError> {
        let mut totals = Totals::default();
        for pair in &work.pairs {
            totals += pair.totals(&self.collections);
        }
        let limits = self.collections.limits;
        let (mut chunks, mut images);
        loop {
            chunks = limits.chunks_for(&totals);
            self.sort_pairs(work, chunks);
            totals = Totals::default();
            images = Images::default();
            let mut next = 0;
            for chunk in 0..chunks {
                work.image.clear();
                while next < work.pairs.len() && work.pairs[next].chunk == chunk {
                    work.put(next, only_new, &self.collections, &mut totals);
                    next += 1;
                }
                images.push(&work.image);
            }
            // The chunks were counted with every pair. If the command names
            // the same fields again and again that is too many: once more,
            // with what is left.
            if chunks <= 2 * limits.chunks_for(&totals) {
                break;
            }
        }

        let id = self.link_split(found, key, hash, &images, None)?;
        self.collections.get_mut(id).totals = totals;
        Ok(totals.entries)
    }

    /// Creates a split hash with `images` as the contents of its chunks and
    /// makes `key` hold it: in place of the packed hash at `found`, whose
    /// deadline it keeps, or as a new key that expires at `deadline_ms`.
    /// The totals are left at zero. Nothing has changed if it fails.
    fn link_split(
        &mut self,
        found: Option<Found>,
        key: &[u8],
        hash: u64,
        images: &Images,
        deadline_ms: Option<u64>,
    ) -> Result<u32, StoreError> {
        let deadline_ms = match found {
            Some(found) => Item::parse(self.log.bytes(found.item)).deadline_ms(),
            None => deadline_ms,
        };
        // The number of the collection is needed for the items; the record
        // is dropped again if the items cannot be had.
        let id = self.collections.add(hash);
        let number = id.to_le_bytes();
        let key_size = item_size(key.len(), number.len(), deadline_ms.is_some());
        let result = self
            .append_chunks(id, images, 0..images.len(), key_size)
            .and_then(|items| {
                let result = match found {
                    Some(found) => self.rewrite(found.pos, found.item, key, &number, deadline_ms),
                    None => self.insert_key(key, hash, &number, deadline_ms, Tag::SPLIT_HASH),
                };
                if result.is_err() {
                    self.free_chunks(&items);
                }
                result.map(|()| items)
            });
        match result {
            Ok(items) => {
                if let Some(found) = found {
                    self.log
                        .set_tag(self.index.item(found.pos), Tag::SPLIT_HASH);
                }
                for (item, size) in items {
                    self.collections.push_chunk(id, item, size);
                }
                Ok(id)
            }
            Err(error) => {
                self.collections.retire(id, None);
                self.collections.finish_dying();
                Err(error)
            }
        }
    }

    /// Makes `key`, which must be missing, hold a split hash of `chunks`
    /// chunks without any field: only for loading, which adds them.
    pub(super) fn create_split(
        &mut self,
        key: &[u8],
        chunks: usize,
        deadline_ms: Option<u64>,
    ) -> Result<u32, StoreError> {
        let mut images = Images::default();
        for _ in 0..chunks {
            images.push(&[]);
        }
        self.link_split(None, key, hash_key(key), &images, deadline_ms)
    }

    /// Orders the pairs by the chunk they belong to, and pairs of the same
    /// chunk as they were.
    fn sort_pairs(&self, work: &mut Work, chunks: usize) {
        let Work { arena, pairs, .. } = work;
        for pair in pairs.iter_mut() {
            let hash = self.collections.hash_field(&arena[pair.start..pair.value]);
            pair.chunk = chunk_of(hash, chunks);
        }
        pairs.sort_by_key(|pair| pair.chunk);
    }

    /// Appends an item for each of `images`, contents of the chunks
    /// `numbers`. Either there is one for each or none is left. `extra` is
    /// the size of one more item that the caller will need.
    fn append_chunks(
        &mut self,
        id: u32,
        images: &Images,
        numbers: impl Iterator<Item = usize>,
        extra: usize,
    ) -> Result<Vec<(ItemRef, usize)>, StoreError> {
        // Looking first whether there is room for all of them means that a
        // command that is refused leaves no garbage behind. The cleaner
        // could otherwise collect that, and the command be tried again,
        // without end.
        let sizes = images
            .iter()
            .map(|image| item_size(CHUNK_KEY_LEN, image.len(), false));
        if images.len() > 1
            && let Err(bytes) = self.log.takes(sizes.chain((extra > 0).then_some(extra)))
        {
            self.log.refuse(bytes);
            return Err(StoreError::OutOfMemory);
        }
        let mut items = Vec::with_capacity(images.len());
        for (image, number) in images.iter().zip(numbers) {
            match self.append_chunk(id, number, image) {
                Ok(item) => items.push((item, item_size(CHUNK_KEY_LEN, image.len(), false))),
                Err(error) => {
                    self.free_chunks(&items);
                    return Err(error);
                }
            }
        }
        Ok(items)
    }

    fn free_chunks(&mut self, items: &[(ItemRef, usize)]) {
        for &(item, size) in items {
            self.log.free(item, size);
        }
    }

    /// Sets the pairs in `work` in a split hash. Nothing has changed if it
    /// fails, except that the hash may have more chunks.
    pub(super) fn set_in_split(
        &mut self,
        found: Found,
        id: u32,
        key: &[u8],
        work: &mut Work,
        only_new: bool,
    ) -> Result<usize, StoreError> {
        let count = work.pairs.len();
        if count > PAIRS_PER_CHUNK * self.collections.get(id).len() {
            // Many pairs for few chunks: they would make each chunk long,
            // and every pair has to look through the chunk it goes to.
            let mut upper = self.collections.get(id).totals;
            for pair in &work.pairs {
                upper += pair.totals(&self.collections);
            }
            self.begin_change(found);
            loop {
                let chunks = self.collections.get(id).len();
                if count <= PAIRS_PER_CHUNK * chunks
                    || self.collections.limits.shape(&upper, chunks) != Shape::Crowded
                {
                    break;
                }
                self.divide(found, id)?;
            }
        }
        self.sort_pairs(work, self.collections.get(id).len());
        if count == 1
            && let Some(added) = self.patch(found, Some((id, work.pairs[0].chunk)), work, only_new)
        {
            return Ok(added);
        }

        let mut totals = self.collections.get(id).totals;
        let before = totals.entries;
        if count == 1 {
            let chunk = work.pairs[0].chunk;
            self.load_chunk(id, chunk, &mut work.image);
            work.put(0, only_new, &self.collections, &mut totals);
            let mut image = std::mem::take(&mut work.image);
            self.begin_change(found);
            let result = self.write_chunk(found, id, chunk, &mut image);
            work.image = image;
            result?;
        } else {
            // First all new contents, then the items for them, and when
            // there is one for each, the changes.
            let (mut appended, mut in_place) = (Images::default(), Images::default());
            let (mut append_to, mut overwrite) = (Vec::new(), Vec::new());
            let mut next = 0;
            while next < count {
                let chunk = work.pairs[next].chunk;
                let old_len = self.load_chunk(id, chunk, &mut work.image);
                while next < count && work.pairs[next].chunk == chunk {
                    work.put(next, only_new, &self.collections, &mut totals);
                    next += 1;
                }
                if keeps_item(work.image.len(), old_len) {
                    pad(&mut work.image, old_len);
                    in_place.push(&work.image);
                    overwrite.push(chunk);
                } else {
                    appended.push(&work.image);
                    append_to.push(chunk);
                }
            }
            let items = self.append_chunks(id, &appended, append_to.iter().copied(), 0)?;
            self.begin_change(found);
            for ((image, &chunk), (item, _)) in appended.iter().zip(&append_to).zip(items) {
                self.replace_chunk(found, id, chunk, item, image.len());
            }
            for (image, &chunk) in in_place.iter().zip(&overwrite) {
                self.write_chunk_in_place(found, id, chunk, image);
            }
        }
        self.collections.get_mut(id).totals = totals;
        self.settle(found, id, key, count);
        Ok(totals.entries - before)
    }

    /// Copies the elements of a chunk to `image` and returns the length of
    /// its value.
    fn load_chunk(&self, id: u32, chunk: usize, image: &mut Vec<u8>) -> usize {
        let (_, item) = chunk_item(&self.log, &self.collections, id, chunk);
        let elements = element::used(item.value());
        image.clear();
        image.extend_from_slice(elements);
        item.value().len()
    }

    /// Runs `write` with the buffers of [`Work`], emptied.
    pub(super) fn with_work<T>(&mut self, write: impl FnOnce(&mut Self, &mut Work) -> T) -> T {
        let mut work = std::mem::take(&mut self.work);
        work.clear();
        let result = write(self, &mut work);
        work.trim();
        self.work = work;
        result
    }

    /// Sets the pairs in `work` in the hash `key` holds, or creates it.
    pub(super) fn set_pairs(
        &mut self,
        key: &[u8],
        work: &mut Work,
        only_new: bool,
        now_ms: u64,
    ) -> Result<usize, CollectionError> {
        let found = self.find_hash(key, now_ms)?;
        if let Some(found) = found {
            let item = Item::parse(self.log.bytes(found.item));
            if item.tag() == Tag::SPLIT_HASH {
                let id = split_id(&item);
                return Ok(self.set_in_split(found, id, key, work, only_new)?);
            }
        }
        Ok(self.set_in_packed(found, key, hash_key(key), work, only_new)?)
    }

    fn del_in_packed(
        &mut self,
        found: Found,
        key: &[u8],
        fields: &[&[u8]],
        work: &mut Work,
    ) -> usize {
        let Work { arena, image, .. } = work;
        let item = Item::parse(self.log.bytes(found.item));
        image.extend_from_slice(element::used(item.value()));
        let mut removed = 0;
        for field in fields {
            arena.clear();
            element::encode(arena, field);
            if let Some(entry) = element::find(image, arena) {
                image.drain(entry.start..entry.end);
                removed += 1;
            }
        }
        if image.is_empty() {
            self.remove(found.pos, found.item);
        } else if removed > 0 {
            self.write_packed(found, key, image)
                .expect("removing fields needs no memory");
        }
        removed
    }

    fn del_in_split(
        &mut self,
        found: Found,
        id: u32,
        key: &[u8],
        fields: &[&[u8]],
        work: &mut Work,
    ) -> usize {
        let Work { arena, image, .. } = work;
        let mut removed = 0;
        for field in fields {
            arena.clear();
            element::encode(arena, field);
            let hash = self.collections.hash_field(arena);
            let chunk = chunk_of(hash, self.collections.get(id).len());
            let (_, item) = chunk_item(&self.log, &self.collections, id, chunk);
            let elements = item.value();
            let Some(entry) = element::find(elements, arena) else {
                continue;
            };
            let totals = entry_totals(&self.collections, elements, entry);
            image.clear();
            image.extend_from_slice(&elements[..entry.start]);
            image.extend_from_slice(element::used(&elements[entry.end..]));
            self.begin_change(found);
            self.write_chunk(found, id, chunk, image)
                .expect("removing a field needs no memory");
            self.collections.get_mut(id).totals -= totals;
            removed += 1;
        }
        if self.collections.get(id).totals.entries == 0 {
            self.remove(found.pos, found.item);
        } else {
            self.settle(found, id, key, removed);
        }
        removed
    }
}

/// Byte strings one after the other in one buffer.
#[derive(Default)]
struct Images {
    bytes: Vec<u8>,
    ends: Vec<usize>,
}

impl Images {
    fn push(&mut self, image: &[u8]) {
        self.bytes.extend_from_slice(image);
        self.ends.push(self.bytes.len());
    }

    fn len(&self) -> usize {
        self.ends.len()
    }

    fn iter(&self) -> impl Iterator<Item = &[u8]> {
        self.ends.iter().scan(0, |start, &end| {
            let image = &self.bytes[*start..end];
            *start = end;
            Some(image)
        })
    }
}

impl CollectionStore for Engine {
    fn key_type(&mut self, key: &[u8], now_ms: u64) -> Option<KeyType> {
        let (_, item) = self.lookup(key, hash_key(key), now_ms)?;
        let tag = Item::parse(self.log.bytes(item)).tag();
        Some(if tag.is_hash() {
            KeyType::Hash
        } else {
            KeyType::String
        })
    }

    fn get_string(&mut self, key: &[u8], now_ms: u64) -> Result<Option<&[u8]>, WrongType> {
        let Some((_, item)) = self.lookup(key, hash_key(key), now_ms) else {
            return Ok(None);
        };
        // For a collection that means nothing, as it is not evicted.
        self.note_use(item);
        let item = Item::parse(self.log.bytes(item));
        if item.tag() == Tag::STRING {
            Ok(Some(item.value()))
        } else {
            Err(WrongType)
        }
    }

    fn hash_set(
        &mut self,
        key: &[u8],
        pairs: &[(&[u8], &[u8])],
        only_new: bool,
        now_ms: u64,
    ) -> Result<usize, CollectionError> {
        check_lengths(key, &[])?;
        for (field, value) in pairs {
            check_lengths(&[], field)?;
            check_lengths(&[], value)?;
        }
        if pairs.is_empty() {
            self.find_hash(key, now_ms)?;
            return Ok(0);
        }
        if self.evicts() {
            let bytes = pairs.iter().map(|(field, value)| field.len() + value.len());
            // The pairs that are not given stay.
            let options = SetOptions {
                expiry: SetExpiry::Keep,
                ..SetOptions::new()
            };
            self.before_set(hash_key(key), key.len(), bytes.sum(), options, now_ms);
        }
        self.with_work(|engine, work| {
            for (field, value) in pairs {
                work.push(field, value);
            }
            engine.set_pairs(key, work, only_new, now_ms)
        })
    }

    fn hash_del(&mut self, key: &[u8], fields: &[&[u8]], now_ms: u64) -> Result<usize, WrongType> {
        let Some(found) = self.find_hash(key, now_ms)? else {
            return Ok(0);
        };
        let item = Item::parse(self.log.bytes(found.item));
        let split = (item.tag() == Tag::SPLIT_HASH).then(|| split_id(&item));
        Ok(self.with_work(|engine, work| match split {
            Some(id) => engine.del_in_split(found, id, key, fields, work),
            None => engine.del_in_packed(found, key, fields, work),
        }))
    }

    fn hash_get(
        &mut self,
        key: &[u8],
        fields: &[&[u8]],
        now_ms: u64,
        visit: &mut dyn FnMut(Option<Element<'_>>) -> ControlFlow<()>,
    ) -> Result<(), WrongType> {
        let found = self.find_hash(key, now_ms)?;
        self.with_work(|engine, work| {
            let item = found.map(|found| Item::parse(engine.log.bytes(found.item)));
            for field in fields {
                let value = item.and_then(|item| {
                    work.arena.clear();
                    element::encode(&mut work.arena, field);
                    let elements = engine.elements_for(&item, &work.arena);
                    let entry = element::find(elements, &work.arena)?;
                    Some(element::decode(entry.value(elements)))
                });
                if visit(value).is_break() {
                    break;
                }
            }
        });
        Ok(())
    }

    fn hash_size(&mut self, key: &[u8], now_ms: u64) -> Result<HashSize, WrongType> {
        let Some(found) = self.find_hash(key, now_ms)? else {
            return Ok(HashSize::default());
        };
        let item = Item::parse(self.log.bytes(found.item));
        let totals = if item.tag() == Tag::SPLIT_HASH {
            self.collections.get(split_id(&item)).totals
        } else {
            totals_of(&self.collections, item.value())
        };
        Ok(HashSize {
            fields: totals.entries,
            field_bytes: totals.field_bytes,
            value_bytes: totals.value_bytes,
        })
    }

    fn hash_each(
        &mut self,
        key: &[u8],
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>, Element<'_>) -> ControlFlow<()>,
    ) -> Result<(), WrongType> {
        let Some(found) = self.find_hash(key, now_ms)? else {
            return Ok(());
        };
        let mut walk = |elements: &[u8]| {
            element::entries(elements).try_for_each(|entry| {
                visit(
                    element::decode(entry.field(elements)),
                    element::decode(entry.value(elements)),
                )
            })
        };
        let item = Item::parse(self.log.bytes(found.item));
        if item.tag() != Tag::SPLIT_HASH {
            let _ = walk(item.value());
            return Ok(());
        }
        let id = split_id(&item);
        for chunk in 0..self.collections.get(id).len() {
            let (_, item) = chunk_item(&self.log, &self.collections, id, chunk);
            if walk(item.value()).is_break() {
                break;
            }
        }
        Ok(())
    }
}
