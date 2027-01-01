//! How much of the memory limit a write to a collection can take, asked before
//! the write runs: for a caller that accepts several writes at once and must be
//! able to carry all of them out.

use super::element;
use super::hash::{PAIRS_PER_CHUNK, chunk_item, totals_of};
use super::table::{CHUNK_KEY_LEN, Totals, partner};
use super::{End, Kind, split_id};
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

/// What a collection takes at most while it is written in pieces, if `most`
/// is what writing all of it at once takes: it grows by so much, and as much
/// is there twice while the last of it is written. A chunk that was written
/// in pieces can have an eighth of it unused.
fn most_of_changes(most: usize) -> usize {
    2 * most + most / 4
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
        let anew = self.log.need(self.size_from(kind, key, None, entries));
        let most = present.max(anew);
        most_of_changes(most) + self.log.need(MAX_HEADER)
    }

    /// [`hash_set_need`](Self::hash_set_need) for a
    /// [`sorted_add`](super::SortedSetStore::sorted_add) of these members,
    /// whatever its rule. One without a score gets one that is not known yet,
    /// as by an increment. Of a split sorted set it is, on top of the same as
    /// for a hash, the leaves in which the members are and will be.
    pub fn sorted_add_need(
        &self,
        key: &[u8],
        members: &[(&[u8], Option<f64>)],
        now_ms: u64,
    ) -> usize {
        let item = self.live_item(key, now_ms);
        self.log.need(self.sorted_size(key, item.as_ref(), members))
    }

    /// [`hash_changes_need`](Self::hash_changes_need) for adding these
    /// members to the sorted set `key`, with its exception.
    pub fn sorted_changes_need(
        &self,
        key: &[u8],
        members: &[(&[u8], Option<f64>)],
        now_ms: u64,
    ) -> usize {
        let present = self.sorted_add_need(key, members, now_ms);
        let anew = self.log.need(self.sorted_size(key, None, members));
        most_of_changes(present.max(anew)) + self.log.need(MAX_HEADER)
    }

    /// The need of adding `members` in bytes of items, if `item` is what the
    /// key holds.
    fn sorted_size(
        &self,
        key: &[u8],
        item: Option<&Item<'_>>,
        members: &[(&[u8], Option<f64>)],
    ) -> usize {
        // A score takes 9 bytes at most.
        let bound = |member: &[u8]| encoded_bound(member.len()) + 9;
        let sizes: Vec<(&[u8], usize)> = (members.iter())
            .map(|&(member, _)| (member, bound(member)))
            .collect();
        let limits = self.collections.limits;
        let mut bytes: usize = sizes.iter().map(|(_, size)| size).sum();
        let mut count = members.len();
        let mut leaves = 0;
        match item {
            _ if members.is_empty() => return 0,
            Some(item) if item.tag() == Kind::SortedSet.split() => {
                let id = split_id(item);
                let mut field = Vec::new();
                let touched = distinct(members.iter().flat_map(|(member, score)| {
                    field.clear();
                    element::encode(&mut field, member);
                    self.leaves_for(id, &field, *score).collect::<Vec<_>>()
                }));
                // A short leaf can have been joined with another before the
                // write runs. A leaf with one long entry is not written when
                // others are added next to it.
                let full = limits.chunk_bytes + CHUNK_OVERHEAD;
                let unknown = members.iter().filter(|(_, score)| score.is_none()).count();
                let others = unknown.min(self.collections.get(id).order().leaves());
                leaves = touched
                    .iter()
                    .map(|&leaf| chunk_item(&self.log, &self.collections, id, leaf).1.size())
                    .map(|size| size.max(full))
                    .sum::<usize>()
                    + others * full;
                count = usize::MAX;
            }
            Some(item) if item.tag() == Kind::SortedSet.packed() => {
                let used = element::used(item.value());
                bytes += used.len();
                count += element::entries(used, Kind::SortedSet).count();
            }
            None => {}
            // The write is refused for the type.
            Some(_) => return 0,
        }
        if leaves > 0 || bytes > limits.packed_bytes || count > limits.packed_entries {
            // Of any two leaves that follow each other one is half full, or
            // both together have more than one can have.
            let pieces = count.min(4 * (leaves + bytes).div_ceil(limits.chunk_bytes) + 1);
            leaves += bytes + pieces * CHUNK_OVERHEAD;
        }
        self.size_from(Kind::SortedSet, key, item, &sizes) + leaves
    }

    /// [`hash_set_need`](Self::hash_set_need) for a
    /// [`list_push`](super::ListStore::list_push) of these elements; taking
    /// elements off a list takes nothing. For a packed list that is the new
    /// item, or the chunks it is split into; for a split one the new chunks,
    /// and the one at the end, which is copied if it is not full and not
    /// used any more.
    pub fn list_push_need(&self, key: &[u8], end: End, elements: &[&[u8]], now_ms: u64) -> usize {
        self.need_list(key, self.live_item(key, now_ms).as_ref(), &[end], elements)
    }

    /// [`hash_changes_need`](Self::hash_changes_need) for pushing these
    /// elements to the list `key`, each at either end. Elements may be taken
    /// off in between, too, without an exception.
    pub fn list_changes_need(&self, key: &[u8], elements: &[&[u8]], now_ms: u64) -> usize {
        if elements.is_empty() {
            return 0;
        }
        let ends = [End::Front, End::Back];
        let item = self.live_item(key, now_ms);
        let most = self
            .need_list(key, item.as_ref(), &ends, elements)
            .max(self.need_list(key, None, &ends, elements));
        // If enough is taken off a split list, it is packed, and what is
        // left is written with the next push.
        let packed = self.log.need(self.collections.limits.packed_bytes);
        most_of_changes(most + packed) + self.log.need(MAX_HEADER)
    }

    /// The need of adding `elements` at `ends` if `item` is what the key
    /// holds.
    fn need_list(
        &self,
        key: &[u8],
        item: Option<&Item<'_>>,
        ends: &[End],
        elements: &[&[u8]],
    ) -> usize {
        if elements.is_empty() {
            return 0;
        }
        let limit = self.collections.limits.chunk_bytes;
        let mut bytes: usize = elements
            .iter()
            .map(|element| encoded_bound(element.len()))
            .sum();
        // The chunk at an end, or a new one there, with its room.
        let mut last = ends.len() * (limit + CHUNK_OVERHEAD);
        let mut count = elements.len();
        match item {
            None => {}
            Some(item) if item.tag() == Kind::List.packed() => {
                let used = element::used(item.value());
                bytes += used.len();
                count += element::entries(used, Kind::List).count();
            }
            Some(item) if item.tag() == Kind::List.split() => {
                let id = split_id(item);
                let size_at = |&end: &End| {
                    let number = self.collections.get(id).sequence().number_at(end);
                    let (_, chunk) = chunk_item(&self.log, &self.collections, id, number);
                    chunk.size().max(limit + CHUNK_OVERHEAD)
                };
                last = ends.iter().map(size_at).sum();
            }
            // The write is refused for the type.
            Some(_) => return 0,
        }
        // Two chunks that follow each other have more than `limit` bytes of
        // new elements, and the last one has room for up to `limit`.
        let chunks = count.min(2 * bytes.div_ceil(limit) + 1);
        let key_item = item_size(key.len(), 4, true);
        let size = key_item + bytes + chunks * CHUNK_OVERHEAD + ends.len() * limit + last;
        self.log.need(size)
    }

    /// The need of writing `entries`: what each is found by, and the most
    /// bytes it takes.
    fn need(&self, kind: Kind, key: &[u8], entries: &[(&[u8], usize)], now_ms: u64) -> usize {
        let item = self.live_item(key, now_ms);
        self.log
            .need(self.size_from(kind, key, item.as_ref(), entries))
    }

    /// The same in bytes of items, if `item` is what the key holds.
    fn size_from(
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
        match item {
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
        }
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
            self.collections.chunk_for(id, &field)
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

        // Very many pairs are written with all chunks at once.
        let written = if entries.len() > PAIRS_PER_CHUNK * chunks {
            collection.stored
        } else {
            touched.iter().map(|&at| size_of(at)).sum()
        };

        written
            + added
            + entries.len().min(chunks + more) * CHUNK_OVERHEAD
            + more * (CHUNK_OVERHEAD + UNUSED)
            + unused
    }
}

fn distinct(chunks: impl Iterator<Item = usize>) -> Vec<usize> {
    let mut chunks: Vec<usize> = chunks.collect();
    chunks.sort_unstable();
    chunks.dedup();
    chunks
}
