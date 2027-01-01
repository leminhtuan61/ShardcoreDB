//! What a split collection has outside the log: a record of its totals and
//! the *chunk table*, which says where each of its chunks is.
//!
//! A chunk is an item of the log whose key is the number of its collection
//! and its own number within it. It is live if and only if the chunk table
//! points at it, which is what the cleaner asks for each chunk it meets.
//!
//! The chunk of a field follows from a hash of the field and the number of
//! chunks (linear hashing), so the chunk table is all the directory there
//! is, and it grows by one entry at a time.

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};

use super::Kind;
use crate::engine::Snapshot;
use crate::log::{ALLOC_OVERHEAD, ItemRef};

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
    /// Lengths of all fields or members, as the client sees them.
    pub(crate) field_bytes: usize,
    /// Lengths of all values, as the client sees them. 0 in a set.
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
struct ChunkTable {
    first: Vec<ItemRef>,
    rest: Vec<Vec<ItemRef>>,
    len: usize,
}

impl ChunkTable {
    fn slot(&mut self, at: usize) -> &mut ItemRef {
        if at < PAGE {
            &mut self.first[at]
        } else {
            &mut self.rest[at / PAGE - 1][at % PAGE]
        }
    }

    #[inline]
    fn get(&self, at: usize) -> ItemRef {
        if at < PAGE {
            self.first[at]
        } else {
            self.rest[at / PAGE - 1][at % PAGE]
        }
    }

    fn push(&mut self, item: ItemRef) {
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

    fn pop(&mut self) -> Option<ItemRef> {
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
    fn memory_bytes(&self) -> usize {
        let mut bytes = self.first.capacity() * size_of::<ItemRef>() + ALLOC_OVERHEAD;
        if self.rest.capacity() > 0 {
            bytes += self.rest.capacity() * size_of::<Vec<ItemRef>>() + ALLOC_OVERHEAD;
            bytes += self.rest.len() * (PAGE * size_of::<ItemRef>() + ALLOC_OVERHEAD);
        }
        bytes
    }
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
    /// The number of the last snapshot that the record of the key is part
    /// of. During that snapshot, the chunks that do not carry its number
    /// are still to be written to it.
    pub(crate) recorded: u16,
    /// The key is gone, and the chunks are being released.
    dying: bool,
    /// The key of a dying collection that a snapshot still needs.
    pub(crate) key: Option<Box<[u8]>>,
    chunks: ChunkTable,
}

impl Collection {
    /// Number of chunks.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.chunks.len
    }

    /// Where chunk `number` is. `None` if it has been released already,
    /// which only happens to the chunks of a dying collection.
    #[inline]
    pub(crate) fn chunk(&self, number: usize) -> Option<ItemRef> {
        let item = self.chunks.get(number);
        (item != RELEASED).then_some(item)
    }

    /// The key is gone.
    pub(crate) fn is_dying(&self) -> bool {
        self.dying
    }

    fn memory_bytes(&self) -> usize {
        size_of::<Self>() + ALLOC_OVERHEAD + self.chunks.memory_bytes()
    }
}

/// Stands in the chunk table for a chunk that has been released before the
/// table is: no item of the log has this reference.
const RELEASED: ItemRef = ItemRef::from_raw((1 << ItemRef::BITS) - 1);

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

/// How the fields of split hashes are hashed.
///
/// The hash is keyed with numbers drawn when the engine is created, and it
/// is SipHash, which is made so that who does not know the key cannot find
/// strings that collide. A client that chooses its fields can therefore not
/// bring them all into one chunk, which would then be written anew as a
/// whole with every change. The hash of a field is not stored anywhere, so
/// it may be another one after a restart.
enum FieldHasher {
    Random(RandomState),
    /// The same in every run, for tests that can be repeated.
    #[cfg(test)]
    Fixed,
    /// Every field has this hash: what a chunk goes through if fields do
    /// collide.
    #[cfg(test)]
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
    hasher: FieldHasher,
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
            hasher: FieldHasher::Random(RandomState::new()),
            limits: Limits::default(),
        }
    }

    /// The hash that decides about the chunk of an encoded field.
    pub(crate) fn hash_field(&self, field: &[u8]) -> u64 {
        match &self.hasher {
            FieldHasher::Random(state) => {
                let mut hasher = state.build_hasher();
                hasher.write(field);
                hasher.finish()
            }
            #[cfg(test)]
            FieldHasher::Fixed => {
                let mut hasher = std::hash::DefaultHasher::new();
                hasher.write(field);
                hasher.finish()
            }
            #[cfg(test)]
            FieldHasher::Constant(hash) => *hash,
        }
    }

    /// Adds a collection without chunks and returns its number.
    pub(crate) fn add(&mut self, kind: Kind, key_hash: u64) -> u32 {
        let collection = Box::new(Collection {
            kind,
            totals: Totals::default(),
            stored: 0,
            key_hash,
            recorded: 0,
            dying: false,
            key: None,
            chunks: ChunkTable::default(),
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
            Some(collection)
                if chunk < collection.len() && collection.chunks.get(chunk) == item =>
            {
                if collection.dying {
                    Owner::Dying
                } else {
                    Owner::Key
                }
            }
            _ => Owner::Nobody,
        }
    }

    /// Adds chunk number `len` of a collection, an item of `size` bytes.
    pub(crate) fn push_chunk(&mut self, id: u32, item: ItemRef, size: usize) {
        let collection = self.get_mut(id);
        let before = collection.memory_bytes();
        collection.chunks.push(item);
        collection.stored += size;
        let after = collection.memory_bytes();
        self.record_bytes = self.record_bytes + after - before;
    }

    /// Takes the last chunk, of `size` bytes, off a collection.
    pub(crate) fn pop_chunk(&mut self, id: u32, size: usize) {
        let collection = self.get_mut(id);
        let before = collection.memory_bytes();
        collection.chunks.pop().expect("the collection has a chunk");
        collection.stored -= size;
        let after = collection.memory_bytes();
        self.record_bytes = self.record_bytes + after - before;
    }

    /// Points at another item for a chunk: a copy of the same size.
    pub(crate) fn move_chunk(&mut self, id: u32, chunk: usize, item: ItemRef) {
        *self.get_mut(id).chunks.slot(chunk) = item;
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
        *collection.chunks.slot(chunk) = item;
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
        *collection.chunks.slot(chunk) = RELEASED;
        collection.stored -= size;
        self.dying_bytes -= size;
    }

    /// Drops the last chunk of a dying collection, which has been released,
    /// from its table.
    pub(crate) fn drop_released(&mut self, id: u32) {
        debug_assert_eq!(
            self.get(id).chunk(self.get(id).len() - 1),
            None,
            "a chunk is dropped before it is released"
        );
        self.pop_chunk(id, 0);
    }

    /// Forgets the collection [`next_dying`](Self::next_dying) names, which
    /// has no chunks left.
    pub(crate) fn finish_dying(&mut self) {
        let id = self.dying.pop().expect("a collection is dying");
        let collection = self.slots[id as usize]
            .take()
            .expect("a dying collection has a record");
        debug_assert_eq!((collection.len(), collection.stored), (0, 0));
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
        self.slots
            .iter()
            .flatten()
            .flat_map(|collection| (0..collection.len()).filter_map(|at| collection.chunk(at)))
    }
}

#[cfg(test)]
impl Collections {
    /// Makes the hash of a field the same in every run.
    pub(crate) fn fix_hash(&mut self) {
        self.hasher = FieldHasher::Fixed;
    }

    /// Gives every field the same hash.
    pub(crate) fn collide(&mut self, hash: u64) {
        self.hasher = FieldHasher::Constant(hash);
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
