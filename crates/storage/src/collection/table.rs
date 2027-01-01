//! What a split collection has outside the log: a record of its totals and
//! the *chunk table*, which says where each of its chunks is.
//!
//! A chunk is an item of the log whose key is the number of its collection
//! and its own number within it. It is live if and only if the chunk table
//! points at it, which is what the cleaner asks for each chunk it meets.
//!
//! The chunk of a field follows from a hash of the field and the number of
//! chunks (linear hashing), so the chunk table is all the directory there
//! is, and it grows by one entry at a time. The chunks of a list are in a
//! [`Sequence`] instead, in their order. A sorted set has the table and more
//! chunks besides, which its [`Order`] knows.

use std::collections::BTreeMap;

use super::field_key::FieldKey;
use super::order::{FIRST_LEAF, Order};
use super::sequence::Sequence;
use super::{End, Kind, element};
use crate::engine::Snapshot;
use crate::log::{ALLOC_OVERHEAD, ItemRef};
use crate::snapshot::encode_part;

/// The sizes that decide about the form of a collection.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    /// A collection of more encoded bytes than this, or of more entries, is
    /// split, unless it has a single entry.
    pub(crate) packed_bytes: usize,
    pub(crate) packed_entries: usize,
    /// A split collection gets another chunk when its entries come to more
    /// bytes than this per chunk, or to more entries, on average. The size
    /// was chosen by measurement (`measure.rs`): twice as much saves 0.6
    /// bytes per field and makes every command on a large hash slower.
    pub(crate) chunk_bytes: usize,
    pub(crate) chunk_entries: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            packed_bytes: 1024,
            packed_entries: 64,
            chunk_bytes: 512,
            chunk_entries: 64,
        }
    }
}

/// What the number of chunks should do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Shape {
    Fits,
    /// One more chunk is due.
    Crowded,
    /// One chunk fewer would do.
    Sparse,
}

impl Limits {
    /// The most an entry counts for in the load of a collection. An entry
    /// larger than a chunk is alone in its chunk or makes that one large;
    /// more chunks would not change that, so it does not ask for them.
    pub(crate) fn weight(&self, entry_bytes: usize) -> usize {
        entry_bytes.min(self.chunk_bytes)
    }

    /// The number of chunks a hash with these totals is split into.
    pub(crate) fn chunks_for(&self, totals: &Totals) -> usize {
        let by_bytes = totals.load.div_ceil(self.chunk_bytes);
        let by_count = totals.entries.div_ceil(self.chunk_entries);
        by_bytes.max(by_count).max(2)
    }

    /// Whether `chunks` chunks suit these totals. The limits for one chunk
    /// more and one fewer are far apart (a chunk is given up at 3/8 of
    /// what adds one), so that adding and removing the same entry over and
    /// over does not divide and merge a chunk each time.
    pub(crate) fn shape(&self, totals: &Totals, chunks: usize) -> Shape {
        if totals.load > chunks * self.chunk_bytes || totals.entries > chunks * self.chunk_entries {
            Shape::Crowded
        } else if totals.entries <= 1
            || (8 * totals.load < 3 * chunks * self.chunk_bytes
                && 8 * totals.entries < 3 * chunks * self.chunk_entries)
        {
            Shape::Sparse
        } else {
            Shape::Fits
        }
    }
}

/// Sums over the entries of a collection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Totals {
    /// Number of entries.
    pub(crate) entries: usize,
    /// Sum of [`Limits::weight`] of their encoded sizes.
    pub(crate) load: usize,
    /// Lengths of all fields, members or elements of a list, as the client
    /// sees them.
    pub(crate) field_bytes: usize,
    /// Lengths of all values of a hash, as the client sees them.
    pub(crate) value_bytes: usize,
}

impl std::ops::AddAssign for Totals {
    fn add_assign(&mut self, other: Self) {
        self.entries += other.entries;
        self.load += other.load;
        self.field_bytes += other.field_bytes;
        self.value_bytes += other.value_bytes;
    }
}

impl std::ops::SubAssign for Totals {
    fn sub_assign(&mut self, other: Self) {
        self.entries -= other.entries;
        self.load -= other.load;
        self.field_bytes -= other.field_bytes;
        self.value_bytes -= other.value_bytes;
    }
}

/// The chunk of a field with hash `hash` among `chunks` chunks.
///
/// With `2^l <= chunks < 2^(l+1)` that is `hash mod 2^(l+1)`, or `hash mod
/// 2^l` if there is no such chunk yet. Going from `n` to `n + 1` chunks only
/// moves entries of chunk [`partner`]`(n)`, and only to chunk `n`.
#[inline]
pub(crate) fn chunk_of(hash: u64, chunks: usize) -> usize {
    let level = chunks.ilog2();
    let wide = (hash & ((2 << level) - 1)) as usize;
    if wide < chunks {
        wide
    } else {
        wide - (1 << level)
    }
}

/// The chunk that chunk `last` was divided from when it was added, and that
/// it is merged with when it goes.
#[inline]
pub(crate) fn partner(last: usize) -> usize {
    last - (1 << last.ilog2())
}

/// Entries of one page of a [`ChunkTable`].
const PAGE: usize = 512;

/// Where the chunks of a collection are, by number.
///
/// The first page grows like a `Vec`, so that a small table is small. After
/// it the table grows by whole pages: nothing is copied then, and one more
/// chunk costs the same whatever the size of the collection.
#[derive(Default)]
pub(super) struct ChunkTable {
    first: Vec<ItemRef>,
    rest: Vec<Vec<ItemRef>>,
    len: usize,
}

impl ChunkTable {
    pub(super) fn len(&self) -> usize {
        self.len
    }

    pub(super) fn slot(&mut self, at: usize) -> &mut ItemRef {
        if at < PAGE {
            &mut self.first[at]
        } else {
            &mut self.rest[at / PAGE - 1][at % PAGE]
        }
    }

    #[inline]
    pub(super) fn get(&self, at: usize) -> ItemRef {
        if at < PAGE {
            self.first[at]
        } else {
            self.rest[at / PAGE - 1][at % PAGE]
        }
    }

    pub(super) fn push(&mut self, item: ItemRef) {
        if self.len < PAGE {
            self.first.push(item);
        } else {
            if self.len.is_multiple_of(PAGE) {
                self.rest.push(Vec::with_capacity(PAGE));
            }
            self.rest
                .last_mut()
                .expect("a page was just added")
                .push(item);
        }
        self.len += 1;
    }

    pub(super) fn pop(&mut self) -> Option<ItemRef> {
        let item = if self.len <= PAGE {
            let item = self.first.pop()?;
            if self.first.len() * 4 <= self.first.capacity() {
                self.first.shrink_to(self.first.len() * 2);
            }
            item
        } else {
            let page = self.rest.last_mut().expect("the table has more pages");
            let item = page.pop().expect("a page is dropped when it is empty");
            if page.is_empty() {
                self.rest.pop();
            }
            item
        };
        self.len -= 1;
        Some(item)
    }

    /// Bytes held on the heap.
    pub(super) fn memory_bytes(&self) -> usize {
        let mut bytes = self.first.capacity() * size_of::<ItemRef>() + ALLOC_OVERHEAD;
        if self.rest.capacity() > 0 {
            bytes += self.rest.capacity() * size_of::<Vec<ItemRef>>() + ALLOC_OVERHEAD;
            bytes += self.rest.len() * (PAGE * size_of::<ItemRef>() + ALLOC_OVERHEAD);
        }
        bytes
    }
}

/// The chunks of a collection that is being loaded, as far as they have come:
/// in any order, and no more is held than that.
struct Incoming {
    /// By number, each with how many entries it has.
    chunks: BTreeMap<usize, (ItemRef, usize)>,
    /// How many there will be, and how many entries in all.
    expected: usize,
    entries: u64,
}

/// The chunks of a collection.
enum Chunks {
    /// Of a hash or a set, or those of a sorted set in which a member is found:
    /// the number of a chunk is its place.
    Hashed(ChunkTable),
    /// Of a list.
    Listed(Sequence),
    /// The same of any collection that is being loaded.
    Incoming(Incoming),
}

/// The record of one split collection.
pub(crate) struct Collection {
    pub(crate) kind: Kind,
    pub(crate) totals: Totals,
    /// Bytes of the chunks: what they take in the log and in blocks of
    /// their own.
    pub(crate) stored: usize,
    /// The hash of the key, to find its item from here.
    pub(crate) key_hash: u64,
    /// Keys the hash of its fields.
    pub(crate) field_key: FieldKey,
    /// The number of the last snapshot that the record of the key is part
    /// of. During that snapshot, the chunks that do not carry its number
    /// are still to be written to it.
    pub(crate) recorded: u16,
    /// The key is gone, and the chunks are being released.
    dying: bool,
    /// The key of a dying collection that a snapshot still needs.
    pub(crate) key: Option<Box<[u8]>>,
    chunks: Chunks,
    /// The order of a sorted set, with the chunks from [`FIRST_LEAF`] on.
    order: Option<Box<Order>>,
}

impl Collection {
    /// Number of chunks, without those that only keep the order of a sorted
    /// set.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        match &self.chunks {
            Chunks::Hashed(table) => table.len,
            Chunks::Listed(sequence) => sequence.len(),
            Chunks::Incoming(incoming) => incoming.chunks.len(),
        }
    }

    /// Number of all chunks.
    pub(crate) fn parts(&self) -> usize {
        self.len() + self.order.as_ref().map_or(0, |order| order.leaves())
    }

    /// The highest number of a chunk.
    pub(crate) fn last(&self) -> Option<usize> {
        if let Some(order) = &self.order
            && order.end() > 0
        {
            return Some(FIRST_LEAF + order.end() - 1);
        }
        match &self.chunks {
            Chunks::Hashed(table) => table.len.checked_sub(1),
            Chunks::Listed(sequence) => {
                let last = sequence.len().checked_sub(1)?;
                Some(sequence.number(last))
            }
            Chunks::Incoming(incoming) => incoming.chunks.keys().next_back().copied(),
        }
    }

    /// How many chunks it is to have, while it is being loaded and has not
    /// got them all.
    pub(super) fn expected_chunks(&self) -> Option<usize> {
        match &self.chunks {
            Chunks::Hashed(_) | Chunks::Listed(_) => None,
            Chunks::Incoming(incoming) => Some(incoming.expected),
        }
    }

    /// The number of the chunk at `at`, which is below [`len`](Self::len):
    /// the number in its key.
    #[inline]
    pub(super) fn number(&self, at: usize) -> usize {
        match &self.chunks {
            Chunks::Hashed(_) => at,
            Chunks::Listed(sequence) => sequence.number(at),
            Chunks::Incoming(_) => unreachable!("the collection is being loaded"),
        }
    }

    /// Where chunk `number` is. `None` if there is none, or if it has been
    /// released already, which only happens to the chunks of a dying
    /// collection.
    #[inline]
    pub(crate) fn chunk(&self, number: usize) -> Option<ItemRef> {
        let item = match (self.leaf_of(number), &self.chunks) {
            (Some((order, leaf)), _) => order.item(leaf),
            (_, Chunks::Hashed(table)) => (number < table.len).then(|| table.get(number)),
            (_, Chunks::Listed(sequence)) => sequence.item(number),
            (_, Chunks::Incoming(incoming)) => incoming.chunks.get(&number).map(|&(item, _)| item),
        };
        item.filter(|&item| item != RELEASED)
    }

    /// The order, and which leaf of it chunk `number` is, if it is one.
    #[inline]
    fn leaf_of(&self, number: usize) -> Option<(&Order, usize)> {
        let order = self.order.as_deref()?;
        Some((order, number.checked_sub(FIRST_LEAF)?))
    }

    /// Points at another item for a chunk there is.
    fn set_chunk(&mut self, number: usize, item: ItemRef) {
        if let Some(order) = &mut self.order
            && number >= FIRST_LEAF
        {
            return order.set_item(number - FIRST_LEAF, item);
        }
        match &mut self.chunks {
            Chunks::Hashed(table) => *table.slot(number) = item,
            Chunks::Listed(sequence) => sequence.set_item(number, item),
            Chunks::Incoming(incoming) => {
                let chunk = incoming.chunks.get_mut(&number);
                chunk.expect("no chunk has this number").0 = item;
            }
        }
    }

    /// The chunks of a list.
    pub(super) fn sequence(&self) -> &Sequence {
        match &self.chunks {
            Chunks::Listed(sequence) => sequence,
            _ => unreachable!("the collection is not a list"),
        }
    }

    pub(super) fn sequence_mut(&mut self) -> &mut Sequence {
        match &mut self.chunks {
            Chunks::Listed(sequence) => sequence,
            _ => unreachable!("the collection is not a list"),
        }
    }

    /// The order of a sorted set.
    pub(super) fn order(&self) -> &Order {
        self.order
            .as_deref()
            .expect("the collection is not a sorted set")
    }

    pub(super) fn order_mut(&mut self) -> &mut Order {
        self.order
            .as_deref_mut()
            .expect("the collection is not a sorted set")
    }

    /// The record of the key is written to snapshot `epoch`, which from
    /// then on needs the chunks.
    pub(crate) fn record(&mut self, epoch: u16) {
        self.recorded = epoch;
        let len = self.len();
        if let Some(order) = &mut self.order {
            order.recorded = (len, order.end());
        }
        if let Chunks::Listed(sequence) = &mut self.chunks {
            sequence.record();
        }
    }

    /// The number of the chunk that the walk of a snapshot comes to after
    /// `walked` others, `None` after the last. There may be no such chunk
    /// any more: then it has been written to the snapshot before it went.
    pub(crate) fn walk(&self, walked: usize) -> Option<usize> {
        if let Some(order) = &self.order {
            let (chunks, leaves) = order.recorded;
            let number = match walked.checked_sub(chunks) {
                None => walked,
                Some(leaf) => FIRST_LEAF + leaf,
            };
            return (walked < chunks + leaves).then_some(number);
        }
        match &self.chunks {
            // The last chunk goes into another one, which is written first.
            Chunks::Hashed(table) => (walked < table.len).then_some(walked),
            // The ends move while the walk is on its way.
            Chunks::Listed(sequence) => {
                (walked < sequence.recorded_len()).then(|| sequence.recorded_number(walked))
            }
            Chunks::Incoming(_) => unreachable!("the collection is being loaded"),
        }
    }

    /// Writes chunk `number`, whose item has the value `value`, to a
    /// snapshot as a part of `key`.
    pub(crate) fn encode_chunk(&self, out: &mut Vec<u8>, key: &[u8], number: usize, value: &[u8]) {
        let part = match &self.chunks {
            Chunks::Listed(sequence) => sequence.part_of(number),
            _ => number,
        };
        let elements = element::in_chunk(value, self.kind);
        encode_part(out, self.kind, key, part, elements);
    }

    /// The key is gone.
    #[cfg(test)]
    pub(crate) fn is_dying(&self) -> bool {
        self.dying
    }

    fn memory_bytes(&self) -> usize {
        let chunks = match &self.chunks {
            Chunks::Hashed(table) => table.memory_bytes(),
            Chunks::Listed(sequence) => sequence.memory_bytes(),
            // The nodes of the tree are at least half full, or nearly so.
            Chunks::Incoming(incoming) => {
                2 * incoming.chunks.len() * size_of::<(usize, (ItemRef, usize))>() + ALLOC_OVERHEAD
            }
        };
        let order = self.order.as_ref().map_or(0, |order| order.memory_bytes());
        size_of::<Self>() + ALLOC_OVERHEAD + chunks + order
    }
}

/// Stands in the chunk table for a chunk that has been released before the
/// table is: no item of the log has this reference.
pub(super) const RELEASED: ItemRef = ItemRef::from_raw((1 << ItemRef::BITS) - 1);

/// Whose chunk an entry of the log is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Owner {
    /// No collection points at it: garbage.
    Nobody,
    /// A collection that a key holds.
    Key,
    /// A collection whose key is gone.
    Dying,
}

/// The key of a chunk.
pub(crate) const CHUNK_KEY_LEN: usize = 8;

pub(crate) fn chunk_key(collection: u32, chunk: usize) -> [u8; CHUNK_KEY_LEN] {
    let mut key = [0; CHUNK_KEY_LEN];
    key[..4].copy_from_slice(&collection.to_le_bytes());
    key[4..].copy_from_slice(&(chunk as u32).to_le_bytes());
    key
}

/// The collection and the chunk number in the key of a chunk.
pub(crate) fn parse_chunk_key(key: &[u8]) -> (u32, usize) {
    let collection = u32::from_le_bytes([key[0], key[1], key[2], key[3]]);
    let chunk = u32::from_le_bytes([key[4], key[5], key[6], key[7]]);
    (collection, chunk as usize)
}

/// What tests can do to the hash of fields.
#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum TestHash {
    /// The same in every run, for tests that can be repeated.
    Fixed,
    /// Every field has this hash: what a chunk goes through if fields do
    /// collide.
    Constant(u64),
}

/// The split collections of an engine.
pub(crate) struct Collections {
    /// By number. A number is used again after its collection is gone; a
    /// chunk left over from then is told apart because the chunk table
    /// does not point at it.
    slots: Vec<Option<Box<Collection>>>,
    vacant: Vec<u32>,
    /// Collections whose key is gone and whose chunks are not all released.
    dying: Vec<u32>,
    /// Bytes of the chunks of those.
    dying_bytes: usize,
    /// Sum of [`Collection::memory_bytes`].
    record_bytes: usize,
    #[cfg(test)]
    test_hash: Option<TestHash>,
    pub(crate) limits: Limits,
}

impl Collections {
    pub(crate) fn new() -> Self {
        Self {
            slots: Vec::new(),
            vacant: Vec::new(),
            dying: Vec::new(),
            dying_bytes: 0,
            record_bytes: 0,
            #[cfg(test)]
            test_hash: None,
            limits: Limits::default(),
        }
    }

    /// The key for the fields of a collection to be split.
    pub(super) fn draw_key(&self) -> FieldKey {
        #[cfg(test)]
        if self.test_hash.is_some() {
            return FieldKey::NONE;
        }
        FieldKey::random()
    }

    /// The hash that decides about the chunk of an encoded field.
    #[inline]
    pub(super) fn hash_field(&self, key: FieldKey, field: &[u8]) -> u64 {
        #[cfg(test)]
        if let Some(TestHash::Constant(hash)) = self.test_hash {
            return hash;
        }
        key.hash(field)
    }

    /// The chunk of collection `id` that an encoded field belongs to.
    #[inline]
    pub(super) fn chunk_for(&self, id: u32, field: &[u8]) -> usize {
        let collection = self.get(id);
        chunk_of(
            self.hash_field(collection.field_key, field),
            collection.len(),
        )
    }

    /// Adds a collection without chunks and returns its number.
    pub(super) fn add(&mut self, kind: Kind, key_hash: u64, field_key: FieldKey) -> u32 {
        let collection = Box::new(Collection {
            kind,
            totals: Totals::default(),
            stored: 0,
            key_hash,
            field_key,
            recorded: 0,
            dying: false,
            key: None,
            chunks: match kind {
                Kind::List => Chunks::Listed(Sequence::default()),
                _ => Chunks::Hashed(ChunkTable::default()),
            },
            order: (kind == Kind::SortedSet).then(Box::default),
        });
        self.record_bytes += collection.memory_bytes();
        match self.vacant.pop() {
            Some(id) => {
                self.slots[id as usize] = Some(collection);
                id
            }
            None => {
                self.slots.push(Some(collection));
                u32::try_from(self.slots.len() - 1).expect("too many collections")
            }
        }
    }

    #[inline]
    pub(crate) fn get(&self, id: u32) -> &Collection {
        self.slots[id as usize]
            .as_deref()
            .expect("no collection has this number")
    }

    #[inline]
    pub(crate) fn get_mut(&mut self, id: u32) -> &mut Collection {
        self.slots[id as usize]
            .as_deref_mut()
            .expect("no collection has this number")
    }

    /// The numbers in use are below this.
    pub(crate) fn end(&self) -> u32 {
        self.slots.len() as u32
    }

    /// The collection with this number, if there is one.
    pub(crate) fn find(&self, id: u32) -> Option<&Collection> {
        self.slots.get(id as usize)?.as_deref()
    }

    /// Whose chunk the entry at `item` is, given the numbers in its key.
    pub(crate) fn owner(&self, id: u32, chunk: usize, item: ItemRef) -> Owner {
        match self.find(id) {
            Some(collection) if collection.chunk(chunk) == Some(item) => {
                if collection.dying {
                    Owner::Dying
                } else {
                    Owner::Key
                }
            }
            _ => Owner::Nobody,
        }
    }

    /// Runs `change`, which may change what the collection holds outside the
    /// log, and keeps the sum of that up to date.
    fn resize<T>(&mut self, id: u32, change: impl FnOnce(&mut Collection) -> T) -> T {
        let collection = self.get_mut(id);
        let before = collection.memory_bytes();
        let result = change(collection);
        let after = collection.memory_bytes();
        self.record_bytes = self.record_bytes + after - before;
        result
    }

    /// Adds chunk number `len` of a hash or a set, an item of `size` bytes.
    pub(crate) fn push_chunk(&mut self, id: u32, item: ItemRef, size: usize) {
        self.resize(id, |collection| {
            match &mut collection.chunks {
                Chunks::Hashed(table) => table.push(item),
                _ => unreachable!("the collection is a list or is being loaded"),
            }
            collection.stored += size;
        });
    }

    /// Changes the order of a sorted set.
    pub(super) fn change_order(&mut self, id: u32, change: impl FnOnce(&mut Order)) {
        self.resize(id, |collection| change(collection.order_mut()));
    }

    /// Takes over a leaf of a sorted set, an item of `size` bytes, and
    /// returns its number.
    pub(super) fn add_leaf(&mut self, id: u32, item: ItemRef, size: usize) -> u32 {
        self.resize(id, |collection| {
            collection.stored += size;
            collection.order_mut().add(item) as u32
        })
    }

    /// Forgets leaf `number` of a sorted set, which had `size` bytes.
    pub(super) fn drop_leaf(&mut self, id: u32, number: u32, size: usize) {
        self.resize(id, |collection| {
            collection.stored -= size;
            collection.order_mut().free(number as usize);
        });
    }

    /// Takes the last chunk, of `size` bytes, off a collection.
    pub(crate) fn pop_chunk(&mut self, id: u32, size: usize) {
        self.pop_chunk_at(id, End::Back, size);
    }

    /// Takes the chunk at an end, of `size` bytes, off a collection: of a
    /// list with the elements counted for it, of any other the last.
    pub(super) fn pop_chunk_at(&mut self, id: u32, end: End, size: usize) {
        self.resize(id, |collection| {
            match &mut collection.chunks {
                Chunks::Hashed(table) => {
                    debug_assert_eq!(end, End::Back);
                    table.pop().expect("the collection has a chunk");
                }
                Chunks::Listed(sequence) => sequence.pop(end),
                Chunks::Incoming(incoming) => {
                    debug_assert_eq!(end, End::Back);
                    let chunk = incoming.chunks.pop_last();
                    chunk.expect("the collection has a chunk");
                }
            }
            collection.stored -= size;
        });
    }

    /// The chunks of a collection, which has none yet, will come in any
    /// order: `expected` of them, with `entries` entries.
    pub(super) fn expect(&mut self, id: u32, expected: usize, entries: u64) {
        self.resize(id, |collection| {
            collection.chunks = Chunks::Incoming(Incoming {
                chunks: BTreeMap::new(),
                expected,
                entries,
            });
        });
    }

    /// Takes over a chunk of a collection that is being loaded: one that it
    /// does not have and is to have. Returns `false` if that was the last one
    /// and the entries are not as many as there should be.
    pub(super) fn take_in(
        &mut self,
        id: u32,
        number: usize,
        item: ItemRef,
        size: usize,
        totals: Totals,
    ) -> bool {
        self.resize(id, |collection| {
            collection.stored += size;
            collection.totals += totals;
            let Chunks::Incoming(incoming) = &mut collection.chunks else {
                unreachable!("the collection is not being loaded");
            };
            let leaves = match &mut collection.order {
                Some(order) if number >= FIRST_LEAF => {
                    let given = order.add(item);
                    debug_assert_eq!(FIRST_LEAF + given, number);
                    order.leaves()
                }
                order => {
                    debug_assert!(number < incoming.expected);
                    incoming.chunks.insert(number, (item, totals.entries));
                    order.as_ref().map_or(0, |order| order.leaves())
                }
            };
            if incoming.chunks.len() + leaves < incoming.expected {
                return true;
            }
            // Of a sorted set it is not known before how many of them are
            // chunks of this table.
            let last = incoming.chunks.keys().next_back().copied();
            let complete = collection.totals.entries as u64 == incoming.entries
                && incoming.chunks.len() == last.map_or(0, |last| last + 1);
            let chunks = incoming.chunks.values();
            collection.chunks = match collection.kind {
                Kind::Hash | Kind::Set | Kind::SortedSet => {
                    let mut table = ChunkTable::default();
                    chunks.for_each(|&(item, _)| table.push(item));
                    Chunks::Hashed(table)
                }
                Kind::List => {
                    let mut sequence = Sequence::default();
                    chunks.for_each(|&(item, count)| sequence.push(End::Back, item, count));
                    Chunks::Listed(sequence)
                }
            };
            complete
        })
    }

    /// Whether a collection that a key holds lacks chunks.
    pub(super) fn any_incomplete(&self) -> bool {
        let mut collections = self.slots.iter().flatten();
        collections.any(|collection| !collection.dying && collection.expected_chunks().is_some())
    }

    /// Adds a chunk of `count` elements, an item of `size` bytes, at an end
    /// of a list.
    pub(super) fn push_chunk_at(
        &mut self,
        id: u32,
        end: End,
        item: ItemRef,
        size: usize,
        count: usize,
    ) {
        self.resize(id, |collection| {
            collection.sequence_mut().push(end, item, count);
            collection.stored += size;
        });
    }

    /// Points at another item for a chunk: a copy of the same size.
    pub(crate) fn move_chunk(&mut self, id: u32, chunk: usize, item: ItemRef) {
        self.get_mut(id).set_chunk(chunk, item);
    }

    /// Points at another item for a chunk, of `new` bytes instead of `old`.
    pub(crate) fn replace_chunk(
        &mut self,
        id: u32,
        chunk: usize,
        item: ItemRef,
        old: usize,
        new: usize,
    ) {
        let collection = self.get_mut(id);
        collection.set_chunk(chunk, item);
        collection.stored = collection.stored + new - old;
    }

    /// The key of the collection is gone: its chunks are to be released.
    /// `key` is the key if a snapshot still needs chunks of it.
    pub(crate) fn retire(&mut self, id: u32, key: Option<Box<[u8]>>) {
        let collection = self.get_mut(id);
        debug_assert!(!collection.dying);
        collection.dying = true;
        collection.key = key;
        self.dying_bytes += collection.stored;
        self.dying.push(id);
    }

    /// [`retire`](Self::retire)s a collection whose key `key` goes while
    /// `snapshot` may be in progress.
    pub(crate) fn retire_from(&mut self, id: u32, key: &[u8], snapshot: Option<&Snapshot>) {
        let recorded = self.get(id).recorded;
        let needed = snapshot.is_some_and(|snapshot| snapshot.epoch == recorded);
        self.retire(id, needed.then(|| key.into()));
    }

    /// The collection whose chunks are to be released next.
    pub(crate) fn next_dying(&self) -> Option<u32> {
        self.dying.last().copied()
    }

    /// Bytes of the chunks of dying collections.
    pub(crate) fn dying_bytes(&self) -> usize {
        self.dying_bytes
    }

    /// A chunk of a dying collection, of `size` bytes, has been released.
    pub(crate) fn chunk_released(&mut self, id: u32, chunk: usize, size: usize) {
        let collection = self.get_mut(id);
        debug_assert!(collection.dying);
        collection.set_chunk(chunk, RELEASED);
        collection.stored -= size;
        self.dying_bytes -= size;
    }

    /// Drops the last chunk of a dying collection, which has been released,
    /// from its table.
    pub(crate) fn drop_released(&mut self, id: u32) {
        debug_assert!(
            self.get(id)
                .last()
                .is_some_and(|last| self.get(id).chunk(last).is_none()),
            "a chunk is dropped before it is released"
        );
        let order = self.get_mut(id).order.as_mut();
        if order.is_some_and(|order| order.end() > 0) {
            self.resize(id, |collection| collection.order_mut().pop());
        } else {
            self.pop_chunk(id, 0);
        }
    }

    /// Forgets the collection [`next_dying`](Self::next_dying) names, which
    /// has no chunks left.
    pub(crate) fn finish_dying(&mut self) {
        let id = self.dying.pop().expect("a collection is dying");
        let collection = self.slots[id as usize]
            .take()
            .expect("a dying collection has a record");
        debug_assert_eq!((collection.last(), collection.stored), (None, 0));
        self.record_bytes -= collection.memory_bytes();
        self.vacant.push(id);
        if self.vacant.len() == self.slots.len() {
            self.slots = Vec::new();
            self.vacant = Vec::new();
        }
    }

    /// Bytes held outside the log.
    pub(crate) fn memory_bytes(&self) -> usize {
        self.record_bytes
            + self.slots.capacity() * size_of::<Option<Box<Collection>>>()
            + (self.vacant.capacity() + self.dying.capacity()) * size_of::<u32>()
    }

    /// Forgets the snapshot numbers of all collections.
    pub(crate) fn reset_recorded(&mut self) {
        for collection in self.slots.iter_mut().flatten() {
            collection.recorded = 0;
        }
    }

    /// The items of all chunks that are not released.
    pub(crate) fn chunk_items(&self) -> impl Iterator<Item = ItemRef> + '_ {
        self.slots.iter().flatten().flat_map(|collection| {
            let numbers: Box<dyn Iterator<Item = usize>> = match &collection.chunks {
                Chunks::Incoming(incoming) => Box::new(incoming.chunks.keys().copied()),
                _ => Box::new((0..collection.len()).map(|at| collection.number(at))),
            };
            let leaves = collection.order.as_ref().map_or(0, |order| order.end());
            numbers
                .chain((0..leaves).map(|leaf| FIRST_LEAF + leaf))
                .filter_map(|number| collection.chunk(number))
        })
    }
}

#[cfg(test)]
impl Collections {
    /// Makes the hash of a field the same in every run.
    pub(crate) fn fix_hash(&mut self) {
        self.test_hash = Some(TestHash::Fixed);
    }

    /// Gives every field the same hash.
    pub(crate) fn collide(&mut self, hash: u64) {
        self.test_hash = Some(TestHash::Constant(hash));
    }

    /// Hashes fields as `other` does: what its snapshots are loaded into has to
    /// agree with it if that is not the hash of a server.
    pub(crate) fn hash_like(&mut self, other: &Self) {
        self.test_hash = other.test_hash;
    }

    /// Recounts what is kept as sums.
    pub(crate) fn check(&self) {
        let records: usize = self
            .slots
            .iter()
            .flatten()
            .map(|collection| collection.memory_bytes())
            .sum();
        assert_eq!(records, self.record_bytes);
        let mut dying: Vec<u32> = (0..self.end())
            .filter(|&id| self.find(id).is_some_and(|collection| collection.dying))
            .collect();
        let dying_bytes: usize = dying.iter().map(|&id| self.get(id).stored).sum();
        assert_eq!(dying_bytes, self.dying_bytes);
        let mut listed = self.dying.clone();
        listed.sort_unstable();
        dying.sort_unstable();
        assert_eq!(dying, listed);
        let vacant = self.slots.iter().filter(|slot| slot.is_none()).count();
        assert_eq!(vacant, self.vacant.len());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_more_chunk_only_divides_its_partner() {
        let hashes: Vec<u64> = (0..if cfg!(miri) { 100 } else { 2_000u64 })
            .map(|i| i.wrapping_mul(0x9E37_79B9_7F4A_7C15))
            .collect();
        for chunks in 1..300 {
            for &hash in &hashes {
                let before = chunk_of(hash, chunks);
                let after = chunk_of(hash, chunks + 1);
                assert!(before < chunks);
                if after != before {
                    assert_eq!((before, after), (partner(chunks), chunks));
                }
            }
        }
    }

    #[test]
    fn the_chunk_table_grows_and_shrinks() {
        let mut table = ChunkTable::default();
        let n = 3 * PAGE + 7;
        for i in 0..n {
            table.push(ItemRef::from_raw(i as u64));
            assert_eq!(table.len, i + 1);
        }
        for i in 0..n {
            assert_eq!(table.get(i).raw(), i as u64);
        }
        *table.slot(PAGE) = ItemRef::from_raw(5);
        assert_eq!(table.get(PAGE).raw(), 5);
        // 8 bytes per chunk, and a part of a page.
        assert!(table.memory_bytes() < (n + PAGE) * 8 + 300);
        for i in (0..n).rev() {
            let item = table.pop().unwrap();
            assert_eq!(item.raw(), if i == PAGE { 5 } else { i as u64 });
            assert!(table.memory_bytes() < (i + PAGE) * 8 + 300, "{i}");
        }
        assert!(table.pop().is_none());
        assert!(table.memory_bytes() < 200);
    }

    #[test]
    fn dividing_and_merging_do_not_alternate() {
        let limits = Limits::default();
        for chunks in 2..100 {
            // Just over the limit of `chunks`: one more is due, and with it
            // removing entries does not take it away at once.
            let totals = Totals {
                entries: chunks * limits.chunk_entries / 2,
                load: chunks * limits.chunk_bytes + 1,
                ..Totals::default()
            };
            assert_eq!(limits.shape(&totals, chunks), Shape::Crowded);
            assert_eq!(limits.shape(&totals, chunks + 1), Shape::Fits);
            let fewer = Totals {
                load: totals.load / 4 * 3,
                ..totals
            };
            assert_eq!(limits.shape(&fewer, chunks + 1), Shape::Fits);
        }
    }
}
