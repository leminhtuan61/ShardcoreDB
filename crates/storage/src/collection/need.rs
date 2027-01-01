//! How much of the memory limit a write to a hash or a set can take, asked
//! before the write runs: for a caller that accepts several writes at once and must be
//! able to carry all of them out.

use super::element;
use super::hash::{PAIRS_PER_CHUNK, chunk_item, totals_of};
use super::table::{CHUNK_KEY_LEN, Totals, chunk_of, partner};
use super::{Kind, split_id};
use crate::engine::Engine;
use crate::item::{Item, MAX_HEADER, item_size};

/// The most an item of a chunk takes beyond its elements.
const CHUNK_OVERHEAD: usize = MAX_HEADER + CHUNK_KEY_LEN;

/// The most that stays unused in a short item that is written over; for a
/// longer one it is an eighth.
const UNUSED: usize = 16;

/// The most bytes a string of this length takes as an element.
fn encoded_bound(len: usize) -> usize {
    // A tag, and the length unless it fits into the tag.
    5 + len
}

/// The fields, each with the most bytes that it takes with its value.
fn pair_sizes<'a>(pairs: &[(&'a [u8], &[u8])]) -> Vec<(&'a [u8], usize)> {
    let size = |(field, value): &(&'a [u8], &[u8])| {
        let bytes = encoded_bound(field.len()) + encoded_bound(value.len());
        (*field, bytes)
    };
    pairs.iter().map(size).collect()
}

/// The members, each with the most bytes that it takes.
fn member_sizes<'a>(members: &[&'a [u8]]) -> Vec<(&'a [u8], usize)> {
    let size = |member: &&'a [u8]| (*member, encoded_bound(member.len()));
    members.iter().map(size).collect()
}

impl Engine {
    /// What a [`hash_set`](super::CollectionStore::hash_set) of these pairs
    /// takes from [`free_bytes`](Self::free_bytes) at most, given what `key`
    /// holds at `now_ms`. An increment is the write of a value of up to 20
    /// bytes; removing fields takes nothing. Changes nothing, like
    /// [`peek`](Self::peek).
    ///
    /// For a packed hash that is the new item, or the chunks it is split
    /// into. For a split one it is the chunks the fields belong to, each
    /// with what is added, and what the chunks leave unused or need for
    /// headers when they are divided. The command reads the lengths of
    /// these chunks and nothing else of the hash, unless it brings so many
    /// fields that most chunks are divided.
    ///
    /// A write whose need is free is stored, once the cleaner has made the
    /// room; the two exceptions are the allocator refusing memory and more
    /// than 3 GiB of elements in one chunk. Several writes can be accepted
    /// together if their needs add up to no more than what is free. The
    /// need is that of the hash as it is now, though: for a write that
    /// follows others to the same key which have been accepted and have not
    /// run yet, the needs of those have to be added to its own. For many
    /// of them see [`hash_changes_need`](Self::hash_changes_need).
    pub fn hash_set_need(&self, key: &[u8], pairs: &[(&[u8], &[u8])], now_ms: u64) -> usize {
        self.need(Kind::Hash, key, &pair_sizes(pairs), now_ms)
    }

    /// [`hash_set_need`](Self::hash_set_need) for a
    /// [`set_add`](super::SetStore::set_add) of these members.
    pub fn set_add_need(&self, key: &[u8], members: &[&[u8]], now_ms: u64) -> usize {
        self.need(Kind::Set, key, &member_sizes(members), now_ms)
    }

    /// What writing these pairs to the hash `key` takes from
    /// [`free_bytes`](Self::free_bytes) at most if it is done one write
    /// after the other, in whatever pieces, and if in between the key gets
    /// or loses a deadline, fields of it are removed, or it is removed and
    /// starts anew. Counts once for all of it: what one of the writes
    /// replaces is free for the next. Nothing else may be written meanwhile
    /// that has not been counted, too.
    ///
    /// There is one case this leaves out. Removing fields puts chunks
    /// together, and a write can then find a chunk with more in it than
    /// the one that was looked at here. It then needs for a moment what
    /// those chunks held, in addition.
    ///
    /// Adding up what each of the writes needs would be far too much: each
    /// writes the packed hash, or a chunk, as a whole.
    pub fn hash_changes_need(&self, key: &[u8], pairs: &[(&[u8], &[u8])], now_ms: u64) -> usize {
        self.changes_need(Kind::Hash, key, &pair_sizes(pairs), now_ms)
    }

    /// [`hash_changes_need`](Self::hash_changes_need) for adding these
    /// members to the set `key`.
    pub fn set_changes_need(&self, key: &[u8], members: &[&[u8]], now_ms: u64) -> usize {
        self.changes_need(Kind::Set, key, &member_sizes(members), now_ms)
    }

    fn changes_need(
        &self,
        kind: Kind,
        key: &[u8],
        entries: &[(&[u8], usize)],
        now_ms: u64,
    ) -> usize {
        let present = self.need(kind, key, entries, now_ms);
        let most = present.max(self.need_from(kind, key, None, entries));
        // By so much the collection grows, and as much is there twice while
        // the last of it is written. A chunk that was written in pieces can
        // have an eighth of it unused.
        2 * most + most / 4 + self.log.need(MAX_HEADER)
    }

    /// The need of writing `entries`: what each is found by, and the most
    /// bytes it takes.
    fn need(&self, kind: Kind, key: &[u8], entries: &[(&[u8], usize)], now_ms: u64) -> usize {
        self.need_from(kind, key, self.live_item(key, now_ms).as_ref(), entries)
    }

    /// The same if `item` is what the key holds.
    fn need_from(
        &self,
        kind: Kind,
        key: &[u8],
        item: Option<&Item<'_>>,
        entries: &[(&[u8], usize)],
    ) -> usize {
        let limits = self.collections.limits;
        let mut added = 0;
        let mut upper = Totals::default();
        for &(_, size) in entries {
            added += size;
            upper += Totals {
                entries: 1,
                load: limits.weight(size),
                ..Totals::default()
            };
        }
        let size = match item {
            _ if entries.is_empty() => 0,
            None => self.need_packed(key, kind, None, added, upper),
            Some(item) if item.tag() == kind.packed() => {
                self.need_packed(key, kind, Some(item), added, upper)
            }
            Some(item) if item.tag() == kind.split() => {
                self.need_split(split_id(item), entries, added, upper)
            }
            // The write is refused for the type.
            Some(_) => 0,
        };
        self.log.need(size)
    }

    fn need_packed(
        &self,
        key: &[u8],
        kind: Kind,
        item: Option<&Item<'_>>,
        added: usize,
        mut upper: Totals,
    ) -> usize {
        let limits = self.collections.limits;
        let (mut elements, mut has_deadline) = (added, false);
        if let Some(item) = item {
            let used = element::used(item.value());
            elements += used.len();
            upper += totals_of(&self.collections, used, kind);
            has_deadline = item.deadline_ms().is_some();
        }
        // If the hash is split, the item of the key holds a number of four
        // bytes, and the elements are in the chunks.
        let split = elements > limits.packed_bytes || upper.entries > limits.packed_entries;
        let chunks = if split && upper.entries > 1 {
            limits.chunks_for(&upper)
        } else {
            0
        };
        item_size(key.len(), elements.max(4), has_deadline) + chunks * CHUNK_OVERHEAD
    }

    fn need_split(
        &self,
        id: u32,
        entries: &[(&[u8], usize)],
        added: usize,
        mut upper: Totals,
    ) -> usize {
        let collection = self.collections.get(id);
        let chunks = collection.len();
        upper += collection.totals;
        let size_of = |chunk| chunk_item(&self.log, &self.collections, id, chunk).1.size();

        // The chunks the fields belong to are written with what is added.
        let mut field = Vec::new();
        let touched = distinct(entries.iter().map(|(name, _)| {
            field.clear();
            element::encode(&mut field, name);
            chunk_of(self.collections.hash_field(&field), chunks)
        }));

        // Chunks are divided until their number suits the hash; one more
        // because writes accepted before this one can have brought the hash
        // to the edge. Each division adds a header and can leave an eighth
        // of a chunk unused, of the one divided and of what is added to it.
        // A chunk is divided again only when the number has doubled.
        let more = self.collections.limits.chunks_for(&upper);
        let more = more.saturating_sub(chunks) + 1;
        let divided = distinct((chunks..chunks + more).map(|new| {
            let mut source = partner(new);
            while source >= chunks {
                source = partner(source);
            }
            source
        }));
        let rounds = ((chunks + more).ilog2() - chunks.ilog2() + 1) as usize;
        let unused = rounds * (divided.iter().map(|&at| size_of(at)).sum::<usize>() + added) / 8;

        // Before many pairs are written the chunks are divided, and the
        // write cannot go on without room for the two halves.
        let halves = if entries.len() > PAIRS_PER_CHUNK * chunks {
            divided.iter().map(|&at| size_of(at)).max().unwrap_or(0) + 2 * CHUNK_OVERHEAD
        } else {
            0
        };

        touched.iter().map(|&at| size_of(at)).sum::<usize>()
            + added
            + entries.len().min(chunks + more) * CHUNK_OVERHEAD
            + more * (CHUNK_OVERHEAD + UNUSED)
            + unused
            + halves
    }
}

fn distinct(chunks: impl Iterator<Item = usize>) -> Vec<usize> {
    let mut chunks: Vec<usize> = chunks.collect();
    chunks.sort_unstable();
    chunks.dedup();
    chunks
}
