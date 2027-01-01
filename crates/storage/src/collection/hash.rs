//! Hashes: fields with a value each; and what hashes and sets have in common.
//!
//! A set is a hash whose fields have no values, not even empty ones. All
//! that finds, writes, divides and merges entries does so for both; the
//! [`Kind`] tells what an entry consists of. "Field" means the member of a
//! set as well here. It does so for sorted sets too, whose members have a score
//! for a value; what there is besides to keep their order is in
//! [`sorted`](super::sorted).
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
use super::field_key::FieldKey;
use super::order::FIRST_LEAF;
use super::sorted::{LeafChanges, leaves_of};
use super::table::{CHUNK_KEY_LEN, Collections, Shape, Totals, chunk_key, chunk_of, partner};
use super::{CollectionError, CollectionStore, HashSize, KeyType, Kind, WrongType};
use crate::engine::{Engine, hash_key};
use crate::index::Pos;
use crate::item::{Item, Tag, item_size};
use crate::log::{ItemRef, Log, Target};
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

/// The key of a collection as an operation has found it.
#[derive(Clone, Copy)]
pub(super) struct Found {
    pub(super) kind: Kind,
    pub(super) pos: Pos,
    pub(super) item: ItemRef,
}

/// An encoded pair in [`Work::arena`]: the field from `start`, the value
/// from `value` to `end`.
pub(super) struct Pair {
    pub(super) start: usize,
    value: usize,
    pub(super) end: usize,
    /// Lengths as the client sees them.
    field_len: usize,
    value_len: usize,
    chunk: usize,
}

impl Pair {
    pub(super) fn totals(&self, collections: &Collections) -> Totals {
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
    /// What the operation is on.
    kind: Kind,
    /// The pairs or fields of the command, encoded.
    pub(super) arena: Vec<u8>,
    pub(super) pairs: Vec<Pair>,
    /// The new contents of the item being written.
    pub(super) image: Vec<u8>,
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

    /// The encoding of a field to look for.
    pub(super) fn encode(&mut self, field: &[u8]) -> &[u8] {
        self.arena.clear();
        element::encode(&mut self.arena, field);
        &self.arena
    }

    /// Adds a pair to write to a hash.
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

    /// Adds a member to write to a set, or an element of a list.
    pub(super) fn push_member(&mut self, member: &[u8]) {
        let start = self.arena.len();
        element::encode(&mut self.arena, member);
        let end = self.arena.len();
        self.pairs.push(Pair {
            start,
            value: end,
            end,
            field_len: member.len(),
            value_len: 0,
            chunk: 0,
        });
    }

    /// Adds a member with its score to write to a sorted set.
    pub(super) fn push_scored(&mut self, member: &[u8], score: f64) {
        self.push_member(member);
        element::encode_score(&mut self.arena, score);
        let pair = self.pairs.last_mut().expect("it was just added");
        pair.end = self.arena.len();
        pair.value_len = element::value_len(&self.arena[pair.value..]);
    }

    /// Takes over the entries of encoded `elements`.
    pub(super) fn push_elements(&mut self, elements: &[u8]) {
        let base = self.arena.len();
        self.arena.extend_from_slice(elements);
        for entry in element::entries(elements, self.kind) {
            self.pairs.push(Pair {
                start: base + entry.start,
                value: base + entry.value,
                end: base + entry.end,
                field_len: element::decode(entry.field(elements)).text_len(),
                value_len: entry.value_len(elements),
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
            kind,
            arena,
            pairs,
            image,
        } = self;
        let pair = &pairs[at];
        let old = element::find(image, &arena[pair.start..pair.value], *kind);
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
        value_bytes: entry.value_len(elements),
    }
}

/// The totals of a packed collection.
pub(super) fn totals_of(collections: &Collections, elements: &[u8], kind: Kind) -> Totals {
    let mut totals = Totals::default();
    for entry in element::entries(elements, kind) {
        totals += entry_totals(collections, elements, entry);
    }
    totals
}

/// Whether elements of `new` bytes are written over a value of `old` bytes
/// although they are shorter, leaving the rest unused. That saves the
/// garbage of a new item, at the price of up to an eighth of the memory.
pub(super) fn keeps_item(new: usize, old: usize) -> bool {
    new <= old && old - new <= (old / 8).max(16)
}

/// Fills an image up to `len` bytes, marking the added ones as unused.
pub(super) fn pad(image: &mut Vec<u8>, len: usize) {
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
    /// The collection `key` holds, which must be of this kind; `None` if
    /// the key is missing or expired.
    pub(super) fn find(
        &mut self,
        key: &[u8],
        kind: Kind,
        now_ms: u64,
    ) -> Result<Option<Found>, WrongType> {
        let Some((pos, item)) = self.lookup(key, hash_key(key), now_ms) else {
            return Ok(None);
        };
        if Kind::of(Item::parse(self.log.bytes(item)).tag()) != Some(kind) {
            return Err(WrongType);
        }
        Ok(Some(Found { kind, pos, item }))
    }

    /// The number of the collection at `found` if it is a split one.
    pub(super) fn split_of(&self, found: Found) -> Option<u32> {
        let item = Item::parse(self.log.bytes(found.item));
        item.tag().is_split().then(|| split_id(&item))
    }

    /// The elements of a packed collection, or of chunk after chunk of a
    /// split one.
    fn contents(&self, found: Found) -> impl Iterator<Item = &[u8]> {
        let split = self.split_of(found);
        let pieces = split.map_or(1, |id| self.collections.get(id).len());
        (0..pieces).map(move |piece| match split {
            Some(id) => chunk_item(&self.log, &self.collections, id, piece)
                .1
                .value(),
            None => Item::parse(self.log.bytes(found.item)).value(),
        })
    }

    /// Calls `visit` with the elements of each part of a collection and
    /// each entry in it, until it breaks.
    pub(super) fn each_entry(
        &self,
        found: Found,
        mut visit: impl FnMut(&[u8], Entry) -> ControlFlow<()>,
    ) {
        let _ = self.contents(found).try_for_each(|elements| {
            element::entries(elements, found.kind).try_for_each(|entry| visit(elements, entry))
        });
    }

    /// The totals of a collection.
    pub(super) fn totals(&self, found: Found) -> Totals {
        match self.split_of(found) {
            Some(id) => self.collections.get(id).totals,
            None => {
                let item = Item::parse(self.log.bytes(found.item));
                totals_of(&self.collections, item.value(), found.kind)
            }
        }
    }

    /// The elements among which the encoded `field` would be.
    fn elements_for<'a>(&'a self, item: &Item<'a>, field: &[u8]) -> &'a [u8] {
        if !item.tag().is_split() {
            return item.value();
        }
        let id = split_id(item);
        let chunk = self.collections.chunk_for(id, field);
        chunk_item(&self.log, &self.collections, id, chunk)
            .1
            .value()
    }
}

/// Writing.
impl Engine {
    /// Has to be called before chunks of the split collection at `found` are
    /// changed: writes the record of its key to the snapshot in progress,
    /// if that still needs it, and marks the item so that the walk leaves
    /// it out. Notes the change if the key is watched.
    pub(super) fn begin_change(&mut self, found: Found) {
        if self.snapshot_active() {
            self.preserve(found.pos.segment(), found.item);
            self.mark(found.item);
        } else {
            self.note_change(found.item);
        }
    }

    /// Writes a chunk to the snapshot in progress if that still needs it.
    pub(super) fn preserve_chunk(&mut self, found: Found, id: u32, chunk: usize) {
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
            let collection = collections.get(id);
            collection.encode_chunk(&mut snapshot.buffer, key, chunk, item.value());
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

    /// Replaces the elements of the packed collection at `found` with
    /// `work.image`. Cannot fail if they are no longer than before.
    pub(super) fn write_packed(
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
        self.log
            .set_tag(self.index.item(found.pos), found.kind.packed());
        Ok(())
    }

    pub(super) fn append_chunk(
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
    pub(super) fn write_chunk_in_place(
        &mut self,
        found: Found,
        id: u32,
        chunk: usize,
        image: &[u8],
    ) {
        self.preserve_chunk(found, id, chunk);
        let (item, _) = chunk_item(&self.log, &self.collections, id, chunk);
        self.log
            .write_in_place(item, &chunk_key(id, chunk), image, None);
        self.log.set_tag(item, Tag::CHUNK);
        self.mark(item);
    }

    /// Makes `new`, with elements of `len` bytes, the item of a chunk and
    /// releases the old one.
    pub(super) fn replace_chunk(
        &mut self,
        found: Found,
        id: u32,
        chunk: usize,
        new: ItemRef,
        len: usize,
    ) {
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
    pub(super) fn write_chunk(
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
        let collection = self.collections.get(id);
        let (new, field_key) = (collection.len(), collection.field_key);
        let source = partner(new);
        let (_, item) = chunk_item(&self.log, &self.collections, id, source);
        let elements = item.value();
        let old_len = elements.len();
        let (mut stay, mut go) = (Vec::new(), Vec::new());
        for entry in element::entries(elements, found.kind) {
            let hash = (self.collections).hash_field(field_key, entry.field(elements));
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

    /// Turns a split collection into a packed one: a hash of two chunks or
    /// a short list.
    pub(super) fn pack(&mut self, found: Found, id: u32, key: &[u8]) -> Result<(), StoreError> {
        let mut image = Vec::new();
        for at in 0..self.collections.get(id).len() {
            let chunk = self.collections.get(id).number(at);
            let (_, item) = chunk_item(&self.log, &self.collections, id, chunk);
            image.extend_from_slice(element::in_chunk(item.value(), found.kind));
            // The snapshot takes the chunks as they are, before the key
            // stops pointing at them.
            self.preserve_chunk(found, id, chunk);
        }
        self.preserve_leaves(found, id);
        let deadline_ms = Item::parse(self.log.bytes(found.item)).deadline_ms();
        self.rewrite(found.pos, found.item, key, &image, deadline_ms)?;
        self.log
            .set_tag(self.index.item(found.pos), found.kind.packed());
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
        let entry = element::find(elements, &work.arena[pair.start..pair.value], work.kind)?;
        if only_new {
            return Some(0);
        }
        if entry.end - entry.value != pair.end - pair.value {
            return None;
        }
        let old_len = entry.value_len(elements);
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
        let mut totals = totals_of(&self.collections, &work.image, work.kind);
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
                    ..
                } = work;
                let rest = pairs.split_off(at + 1);
                pairs.clear();
                let image = std::mem::take(image);
                debug_assert!(!arena.is_empty());
                work.push_elements(&image);
                work.pairs.extend(rest);
                let entries = self.split(found, key, work, only_new)?;
                return Ok(entries - before);
            }
        }
        if work.image.len() > MAX_ELEMENTS {
            return Err(StoreError::OutOfMemory);
        }
        if only_new && totals.entries == before {
            return Ok(0);
        }
        match found {
            Some(found) => {
                let mut image = std::mem::take(&mut work.image);
                let result = self.write_packed(found, key, &mut image);
                work.image = image;
                result?;
            }
            None => self.insert_key(key, hash, &work.image, None, work.kind.packed())?,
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
        work: &mut Work,
        only_new: bool,
    ) -> Result<usize, StoreError> {
        let mut totals = Totals::default();
        for pair in &work.pairs {
            totals += pair.totals(&self.collections);
        }
        let limits = self.collections.limits;
        let field_key = self.collections.draw_key();
        let (mut chunks, mut images);
        loop {
            chunks = limits.chunks_for(&totals);
            self.sort_pairs(work, chunks, field_key);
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

        let id = self.link_hashed(work.kind, found, key, field_key, images)?;
        self.collections.get_mut(id).totals = totals;
        Ok(totals.entries)
    }

    /// [`link_split`](Self::link_split) for a hash or a set, with the chunks,
    /// and for a sorted set, whose leaves are made here.
    fn link_hashed(
        &mut self,
        kind: Kind,
        found: Option<Found>,
        key: &[u8],
        field_key: FieldKey,
        mut images: Images,
    ) -> Result<u32, StoreError> {
        let chunks = images.len();
        let mut leaves = Vec::new();
        if kind == Kind::SortedSet {
            let contents;
            (contents, leaves) = leaves_of(images.iter(), self.collections.limits.chunk_bytes);
            images.extend(&contents);
        }
        let numbers = (0..chunks).chain(FIRST_LEAF..FIRST_LEAF + leaves.len());
        let (id, items) = self.link_split(kind, found, key, field_key, &images, numbers, None)?;
        for (at, (item, size)) in items.into_iter().enumerate() {
            if at < chunks {
                self.collections.push_chunk(id, item, size);
            } else {
                self.collections.add_leaf(id, item, size);
            }
        }
        if kind == Kind::SortedSet {
            self.collections
                .change_order(id, |order| order.replace(0, &leaves));
        }
        Ok(id)
    }

    /// Creates a split collection with `images` as the contents of its
    /// chunks, which get these numbers, and makes `key` hold it: in place of
    /// the packed one at `found`, whose deadline it keeps, or as a new key
    /// that expires at `deadline_ms`. The totals are left at zero, and the
    /// chunks are left to the caller to add to the collection. Nothing has
    /// changed if it fails.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn link_split(
        &mut self,
        kind: Kind,
        found: Option<Found>,
        key: &[u8],
        field_key: FieldKey,
        images: &Images,
        numbers: impl Iterator<Item = usize>,
        deadline_ms: Option<u64>,
    ) -> Result<(u32, Vec<(ItemRef, usize)>), StoreError> {
        let hash = hash_key(key);
        let deadline_ms = match found {
            Some(found) => Item::parse(self.log.bytes(found.item)).deadline_ms(),
            None => deadline_ms,
        };
        // The number of the collection is needed for the items; the record
        // is dropped again if the items cannot be had.
        let id = self.collections.add(kind, hash, field_key);
        let number = id.to_le_bytes();
        let key_size = item_size(key.len(), number.len(), deadline_ms.is_some());
        let result = self
            .append_chunks(id, images, numbers, key_size)
            .and_then(|items| {
                let result = match found {
                    Some(found) => self.rewrite(found.pos, found.item, key, &number, deadline_ms),
                    None => self.insert_key(key, hash, &number, deadline_ms, kind.split()),
                };
                if result.is_err() {
                    self.free_chunks(&items);
                }
                result.map(|()| items)
            });
        match result {
            Ok(items) => {
                if let Some(found) = found {
                    self.log.set_tag(self.index.item(found.pos), kind.split());
                }
                Ok((id, items))
            }
            Err(error) => {
                self.collections.retire(id, None);
                self.collections.finish_dying();
                Err(error)
            }
        }
    }

    /// Makes `key`, which must be missing, hold a split collection whose
    /// `chunks` chunks with `entries` entries are yet to come: only for loading.
    pub(super) fn create_split(
        &mut self,
        kind: Kind,
        key: &[u8],
        field_key: FieldKey,
        (chunks, entries): (usize, u64),
        deadline_ms: Option<u64>,
    ) -> Result<(), StoreError> {
        let (none, numbers) = (Images::default(), std::iter::empty());
        let (id, _) = self.link_split(kind, None, key, field_key, &none, numbers, deadline_ms)?;
        self.collections.expect(id, chunks, entries);
        Ok(())
    }

    /// Orders the pairs by the chunk they belong to, and pairs of the same
    /// chunk as they were.
    fn sort_pairs(&self, work: &mut Work, chunks: usize, field_key: FieldKey) {
        let Work { arena, pairs, .. } = work;
        for pair in pairs.iter_mut() {
            let field = &arena[pair.start..pair.value];
            let hash = self.collections.hash_field(field_key, field);
            pair.chunk = chunk_of(hash, chunks);
        }
        pairs.sort_by_key(|pair| pair.chunk);
    }

    /// Appends an item for each of `images`, contents of the chunks
    /// `numbers`. Either there is one for each or none is left. `extra` is
    /// the size of one more item that the caller will need.
    pub(super) fn append_chunks(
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
        let sizes = || {
            images
                .iter()
                .map(|image| item_size(CHUNK_KEY_LEN, image.len(), false))
                .chain((extra > 0).then_some(extra))
        };
        // A list that is split can have a single chunk, next to its key.
        if images.len() + usize::from(extra > 0) > 1
            && let Err(bytes) =
                (self.log.may_hold_all(sizes())).and_then(|()| self.log.takes(sizes()))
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

    /// [`append_chunks`](Self::append_chunks) for a write that may change the
    /// leaves of a sorted set as well: their items are had together with the
    /// others, or none is.
    fn append_with_leaves(
        &mut self,
        id: u32,
        mut images: Images,
        numbers: impl Iterator<Item = usize>,
        leaves: Option<&mut LeafChanges>,
    ) -> Result<(Images, Vec<(ItemRef, usize)>), StoreError> {
        let Some(leaves) = leaves else {
            let items = self.append_chunks(id, &images, numbers, 0)?;
            return Ok((images, items));
        };
        let chunks = images.len();
        images.extend(&leaves.appended);
        let numbers = numbers.chain(leaves.numbers.iter().copied());
        let mut items = self.append_chunks(id, &images, numbers, 0)?;
        leaves.items = items.split_off(chunks);
        Ok((images, items))
    }

    fn free_chunks(&mut self, items: &[(ItemRef, usize)]) {
        for &(item, size) in items {
            self.log.free(item, size);
        }
    }

    /// Sets the pairs in `work` in a split hash and gives it `chunks` chunks,
    /// more than it has. All of them are written anew: that is for so many
    /// pairs that nearly every chunk changes anyway. Nothing has changed if
    /// it fails.
    fn rebuild(
        &mut self,
        found: Found,
        id: u32,
        work: &mut Work,
        only_new: bool,
        chunks: usize,
        mut leaves: Option<&mut LeafChanges>,
    ) -> Result<usize, StoreError> {
        let collection = self.collections.get(id);
        let (had, field_key) = (collection.len(), collection.field_key);
        let mut totals = collection.totals;
        let before = totals.entries;
        self.sort_pairs(work, chunks, field_key);
        let mut old = Vec::with_capacity(before);
        for number in 0..had {
            let (_, item) = chunk_item(&self.log, &self.collections, id, number);
            let elements = item.value();
            old.extend(element::entries(elements, found.kind).map(|entry| {
                let hash = (self.collections).hash_field(field_key, entry.field(elements));
                (chunk_of(hash, chunks), &elements[entry.start..entry.end])
            }));
        }
        old.sort_by_key(|&(chunk, _)| chunk);

        let mut images = Images::default();
        let (mut old, mut next) = (old.into_iter().peekable(), 0);
        for chunk in 0..chunks {
            work.image.clear();
            while let Some((_, entry)) = old.next_if(|&(of, _)| of == chunk) {
                work.image.extend_from_slice(entry);
            }
            while next < work.pairs.len() && work.pairs[next].chunk == chunk {
                work.put(next, only_new, &self.collections, &mut totals);
                next += 1;
            }
            images.push(&work.image);
        }
        drop(old);
        let (images, items) =
            self.append_with_leaves(id, images, 0..chunks, leaves.as_deref_mut())?;
        self.begin_change(found);
        for (number, (image, (item, size))) in images.iter().zip(items).enumerate() {
            if number < had {
                self.replace_chunk(found, id, number, item, image.len());
            } else {
                self.collections.push_chunk(id, item, size);
            }
        }
        self.collections.get_mut(id).totals = totals;
        if let Some(leaves) = leaves {
            self.change_leaves(found, id, leaves);
        }
        Ok(totals.entries - before)
    }

    /// Sets the pairs in `work` in a split hash. Nothing has changed if it
    /// fails. For a sorted set `leaves` are the changes of its leaves that go
    /// with it, each pair being one.
    pub(super) fn set_in_split(
        &mut self,
        found: Found,
        id: u32,
        key: &[u8],
        work: &mut Work,
        only_new: bool,
        mut leaves: Option<&mut LeafChanges>,
    ) -> Result<usize, StoreError> {
        let count = work.pairs.len();
        let single = count == 1 && leaves.is_none();
        let collection = self.collections.get(id);
        let (chunks, field_key) = (collection.len(), collection.field_key);
        self.sort_pairs(work, chunks, field_key);
        if count > PAIRS_PER_CHUNK * chunks {
            // Many pairs for few chunks: they would make each chunk long,
            // and every pair has to look through the chunk it goes to.
            // Those that are there already need no chunks, or writing a whole
            // collection again would leave its chunks half full.
            let mut upper = self.collections.get(id).totals;
            for pair in &work.pairs {
                let (_, item) = chunk_item(&self.log, &self.collections, id, pair.chunk);
                let elements = item.value();
                let field = &work.arena[pair.start..pair.value];
                let mut more = pair.totals(&self.collections);
                if let Some(old) = element::find(elements, field, found.kind) {
                    let old = entry_totals(&self.collections, elements, old);
                    more.entries = 0;
                    more.load = more.load.saturating_sub(old.load);
                }
                upper += more;
            }
            let suits = self.collections.limits.chunks_for(&upper);
            let suits = suits.min(count.div_ceil(PAIRS_PER_CHUNK));
            let adds = upper.entries > self.collections.get(id).totals.entries;
            if suits > chunks && (adds || !only_new) {
                let added = self.rebuild(found, id, work, only_new, suits, leaves)?;
                self.settle(found, id, key, count);
                return Ok(added);
            }
        }
        if single
            && let Some(added) = self.patch(found, Some((id, work.pairs[0].chunk)), work, only_new)
        {
            return Ok(added);
        }

        let mut totals = self.collections.get(id).totals;
        let before = totals.entries;
        if single {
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
                let mut added = false;
                while next < count && work.pairs[next].chunk == chunk {
                    added |= work.put(next, only_new, &self.collections, &mut totals);
                    next += 1;
                }
                if only_new && !added {
                    continue;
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
            if overwrite.is_empty() && append_to.is_empty() {
                return Ok(0);
            }
            let numbers = append_to.iter().copied();
            let (appended, items) =
                self.append_with_leaves(id, appended, numbers, leaves.as_deref_mut())?;
            self.begin_change(found);
            for ((image, &chunk), (item, _)) in appended.iter().zip(&append_to).zip(items) {
                self.replace_chunk(found, id, chunk, item, image.len());
            }
            for (image, &chunk) in in_place.iter().zip(&overwrite) {
                self.write_chunk_in_place(found, id, chunk, image);
            }
        }
        self.collections.get_mut(id).totals = totals;
        if let Some(leaves) = leaves {
            self.change_leaves(found, id, leaves);
        }
        self.settle(found, id, key, count);
        Ok(totals.entries - before)
    }

    /// Copies the elements of a chunk to `image` and returns the length of
    /// its value.
    pub(super) fn load_chunk(&self, id: u32, chunk: usize, image: &mut Vec<u8>) -> usize {
        let (_, item) = chunk_item(&self.log, &self.collections, id, chunk);
        let elements = element::in_chunk(item.value(), self.collections.get(id).kind);
        image.clear();
        image.extend_from_slice(elements);
        item.value().len()
    }

    /// Runs `write` with the buffers of [`Work`], emptied, for an operation
    /// on a collection of this kind.
    pub(super) fn with_work<T>(
        &mut self,
        kind: Kind,
        write: impl FnOnce(&mut Self, &mut Work) -> T,
    ) -> T {
        let mut work = std::mem::take(&mut self.work);
        work.clear();
        work.kind = kind;
        let result = write(self, &mut work);
        work.trim();
        self.work = work;
        result
    }

    /// Sets the pairs in `work` in the collection `key` holds, or creates it.
    pub(super) fn set_pairs(
        &mut self,
        key: &[u8],
        work: &mut Work,
        only_new: bool,
        now_ms: u64,
    ) -> Result<usize, CollectionError> {
        let found = self.find(key, work.kind, now_ms)?;
        if let Some(found) = found
            && let Some(id) = self.split_of(found)
        {
            return Ok(self.set_in_split(found, id, key, work, only_new, None)?);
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
        let elements = element::used(item.value());
        let mut removed = 0;
        for field in fields {
            arena.clear();
            element::encode(arena, field);
            // The elements are copied for the first field that is there: they
            // can be a single one of hundreds of megabytes.
            let now = if removed == 0 { elements } else { &image[..] };
            let Some(entry) = element::find(now, arena, found.kind) else {
                continue;
            };
            if removed == 0 {
                image.extend_from_slice(&elements[..entry.start]);
                image.extend_from_slice(&elements[entry.end..]);
            } else {
                image.drain(entry.start..entry.end);
            }
            removed += 1;
        }
        if removed == 0 {
            return 0;
        }
        if image.is_empty() {
            self.remove(found.pos, found.item);
        } else {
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
            let chunk = self.collections.chunk_for(id, arena);
            let (_, item) = chunk_item(&self.log, &self.collections, id, chunk);
            let elements = item.value();
            let Some(entry) = element::find(elements, arena, found.kind) else {
                continue;
            };
            let totals = entry_totals(&self.collections, elements, entry);
            let score =
                (found.kind == Kind::SortedSet).then(|| element::score_of(entry.value(elements)));
            image.clear();
            image.extend_from_slice(&elements[..entry.start]);
            image.extend_from_slice(element::used(&elements[entry.end..]));
            self.begin_change(found);
            self.write_chunk(found, id, chunk, image)
                .expect("removing a field needs no memory");
            self.collections.get_mut(id).totals -= totals;
            if let Some(score) = score {
                self.remove_from_leaf(found, id, arena, score, image);
            }
            removed += 1;
        }
        if self.collections.get(id).totals.entries == 0 {
            self.remove(found.pos, found.item);
        } else {
            self.settle(found, id, key, removed);
        }
        removed
    }

    /// Removes the entries of `fields` and returns how many there were.
    pub(super) fn remove_entries(
        &mut self,
        key: &[u8],
        kind: Kind,
        fields: &[&[u8]],
        now_ms: u64,
    ) -> Result<usize, WrongType> {
        let Some(found) = self.find(key, kind, now_ms)? else {
            return Ok(0);
        };
        let split = self.split_of(found);
        Ok(self.with_work(kind, |engine, work| match split {
            Some(id) => engine.del_in_split(found, id, key, fields, work),
            None => engine.del_in_packed(found, key, fields, work),
        }))
    }

    /// What a write to a collection does first on an engine that evicts:
    /// `bytes` is how much it brings.
    pub(super) fn before_write(&mut self, key: &[u8], bytes: usize, now_ms: u64) {
        if self.evicts() {
            // What is not given stays.
            let options = SetOptions {
                expiry: SetExpiry::Keep,
                ..SetOptions::new()
            };
            self.before_set(hash_key(key), key.len(), bytes, options, now_ms);
        }
    }

    /// Looks for the encoded `field` in the collection at `found` and gives
    /// its entry, with the elements it is in.
    pub(super) fn entry_of(&self, found: Found, field: &[u8]) -> Option<(&[u8], Entry)> {
        let item = Item::parse(self.log.bytes(found.item));
        let elements = self.elements_for(&item, field);
        Some((elements, element::find(elements, field, found.kind)?))
    }
}

/// Byte strings one after the other in one buffer.
#[derive(Default)]
pub(super) struct Images {
    bytes: Vec<u8>,
    ends: Vec<usize>,
}

impl Images {
    pub(super) fn push(&mut self, image: &[u8]) {
        self.bytes.extend_from_slice(image);
        self.ends.push(self.bytes.len());
    }

    /// Adds those of `other`.
    fn extend(&mut self, other: &Self) {
        let base = self.bytes.len();
        self.bytes.extend_from_slice(&other.bytes);
        self.ends.extend(other.ends.iter().map(|end| base + end));
    }

    pub(super) fn len(&self) -> usize {
        self.ends.len()
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &[u8]> {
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
        Some(match Kind::of(tag) {
            Some(Kind::Hash) => KeyType::Hash,
            Some(Kind::Set) => KeyType::Set,
            Some(Kind::List) => KeyType::List,
            Some(Kind::SortedSet) => KeyType::SortedSet,
            None => KeyType::String,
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
            self.find(key, Kind::Hash, now_ms)?;
            return Ok(0);
        }
        let bytes = pairs.iter().map(|(field, value)| field.len() + value.len());
        self.before_write(key, bytes.sum(), now_ms);
        self.with_work(Kind::Hash, |engine, work| {
            for (field, value) in pairs {
                work.push(field, value);
            }
            engine.set_pairs(key, work, only_new, now_ms)
        })
    }

    fn hash_del(&mut self, key: &[u8], fields: &[&[u8]], now_ms: u64) -> Result<usize, WrongType> {
        self.remove_entries(key, Kind::Hash, fields, now_ms)
    }

    fn hash_get(
        &mut self,
        key: &[u8],
        fields: &[&[u8]],
        now_ms: u64,
        visit: &mut dyn FnMut(Option<Element<'_>>) -> ControlFlow<()>,
    ) -> Result<(), WrongType> {
        let found = self.find(key, Kind::Hash, now_ms)?;
        self.with_work(Kind::Hash, |engine, work| {
            for field in fields {
                let value = found.and_then(|found| {
                    let (elements, entry) = engine.entry_of(found, work.encode(field))?;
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
        let Some(found) = self.find(key, Kind::Hash, now_ms)? else {
            return Ok(HashSize::default());
        };
        let totals = self.totals(found);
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
        if let Some(found) = self.find(key, Kind::Hash, now_ms)? {
            self.each_entry(found, |elements, entry| {
                visit(
                    element::decode(entry.field(elements)),
                    element::decode(entry.value(elements)),
                )
            });
        }
        Ok(())
    }
}
