//! Sorted sets: members with a score each, found by member and by place.
//!
//! A packed one has its entries in no order; what asks for one sorts them, and
//! there are few. A split one is a hash of the members with their scores (see
//! [`hash`](super::hash)), and has every entry a second time in the *leaves*,
//! chunks that hold the entries in order; the [`Order`](super::order::Order)
//! says which leaf has which. So a member is found in one chunk, its place in
//! one more, and a write changes one chunk of each kind, or two leaves if the
//! member moves from one to another.
//!
//! A leaf has entries of [`Limits::chunk_bytes`](super::table::Limits) bytes
//! at most, or a single one that is longer. One that gets more is divided, and
//! one that comes down to a quarter is joined with its neighbour if that has
//! the room.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::ops::ControlFlow;

use super::element::{self, Entry};
use super::hash::{Found, Images, Work, chunk_item, keeps_item, pad};
use super::order::{FIRST_LEAF, Leaf};
use super::{
    CollectionError, Element, Kind, ScoreBound, SortedAddRule, SortedAdded, SortedSetSize,
    SortedSetStore, WrongType,
};
use crate::check_lengths;
use crate::engine::{Engine, hash_key};
use crate::item::Item;
use crate::log::ItemRef;

const KIND: Kind = Kind::SortedSet;

/// Where an entry is in the order: by its score, and by its encoded member
/// among those that have the same.
#[derive(Clone, Copy)]
pub(super) struct Place<'a> {
    pub(super) score: f64,
    pub(super) member: &'a [u8],
}

impl<'a> Place<'a> {
    fn of(elements: &'a [u8], entry: Entry) -> Self {
        Self {
            score: element::score_of(entry.value(elements)),
            member: entry.field(elements),
        }
    }

    /// The place of the first entry of a leaf.
    pub(super) fn first(elements: &'a [u8]) -> Self {
        let first = element::entries(elements, KIND).next();
        Self::of(elements, first.expect("a leaf without entries"))
    }

    pub(super) fn compare(&self, other: &Self) -> Ordering {
        compare_scores(self.score, other.score)
            .then_with(|| element::compare(self.member, other.member))
    }
}

/// The places of the entries of a leaf, in order.
pub(super) fn places(elements: &[u8]) -> impl Iterator<Item = Place<'_>> {
    element::entries(elements, KIND).map(|entry| Place::of(elements, entry))
}

fn compare_scores(a: f64, b: f64) -> Ordering {
    a.partial_cmp(&b).expect("a score is a number")
}

/// What is before a place in the order, whether an entry is there or not.
#[derive(Clone, Copy)]
struct Bound<'a> {
    score: f64,
    /// Which of the entries that have this score.
    equal: Equal<'a>,
}

#[derive(Clone, Copy)]
enum Equal<'a> {
    None,
    All,
    /// Those with a member before this one.
    Before(&'a [u8]),
    /// The same, and this one.
    Through(&'a [u8]),
}

impl Bound<'_> {
    /// Whether the entry with this score and member is among them. The member
    /// is only asked for if it matters.
    fn has<'m>(&self, score: f64, member: impl FnOnce() -> &'m [u8]) -> bool {
        match (compare_scores(score, self.score), self.equal) {
            (Ordering::Less, _) => true,
            (Ordering::Greater, _) => false,
            (_, Equal::None) => false,
            (_, Equal::All) => true,
            (_, Equal::Before(other)) => element::compare(member(), other).is_lt(),
            (_, Equal::Through(other)) => element::compare(member(), other).is_le(),
        }
    }
}

/// An entry and its place.
#[derive(Clone, Copy)]
struct Placed<'a> {
    place: Place<'a>,
    encoded: &'a [u8],
}

fn placed(elements: &[u8]) -> impl Iterator<Item = Placed<'_>> {
    element::entries(elements, KIND).map(|entry| Placed {
        place: Place::of(elements, entry),
        encoded: &elements[entry.start..entry.end],
    })
}

/// Distributes entries, which are in order, to leaves of up to `limit` bytes:
/// `each` is called with those of one after the other. They are filled about
/// evenly, or with `fill` each before the next.
fn cut(entries: &[Placed<'_>], limit: usize, fill: bool, mut each: impl FnMut(&[u8], Leaf)) {
    let bytes: usize = entries.iter().map(|entry| entry.encoded.len()).sum();
    let enough = match fill {
        true => limit,
        false => bytes.div_ceil(bytes.div_ceil(limit).max(1)),
    };
    let mut image = Vec::new();
    let mut leaf = None;
    for entry in entries {
        if !image.is_empty() && (image.len() >= enough || image.len() + entry.encoded.len() > limit)
        {
            each(&image, leaf.take().expect("it has an entry"));
            image.clear();
        }
        image.extend_from_slice(entry.encoded);
        let leaf = leaf.get_or_insert(Leaf {
            number: 0,
            count: 0,
            score: entry.place.score,
        });
        leaf.count += 1;
    }
    if let Some(leaf) = leaf {
        each(&image, leaf);
    }
}

/// The leaves of a new sorted set with the entries in `chunks`, and their
/// contents, numbered from 0.
pub(super) fn leaves_of<'a>(
    chunks: impl Iterator<Item = &'a [u8]>,
    limit: usize,
) -> (Images, Vec<Leaf>) {
    let mut entries: Vec<Placed<'_>> = chunks.flat_map(placed).collect();
    entries.sort_unstable_by(|a, b| a.place.compare(&b.place));
    let (mut images, mut leaves) = (Images::default(), Vec::new());
    cut(&entries, limit, false, |image, leaf| {
        images.push(image);
        let number = leaves.len() as u32;
        leaves.push(Leaf { number, ..leaf });
    });
    (images, leaves)
}

/// A change of the leaves: an entry to add, or to take away from its place.
struct Edit<'a> {
    entry: Placed<'a>,
    adds: bool,
}

/// What happens to a leaf.
struct Touched {
    /// The number of its first entry, before anything changes.
    start: usize,
    old: Leaf,
    /// How many of [`LeafChanges::leaves`] take its place. The first has the
    /// number of this one, unless one is kept.
    new: usize,
    /// Whether its item stays, for the only one of them.
    in_place: bool,
    /// Which of them has exactly the entries of this one, and so its item and
    /// its number: entries were added before or after a leaf that has no room.
    kept: Option<usize>,
}

/// The changes of the leaves of a sorted set that go with a write, worked out
/// before anything is changed.
#[derive(Default)]
pub(super) struct LeafChanges {
    /// The contents of the leaves that need a new item, their numbers as
    /// chunks, and the items, once they are had.
    pub(super) appended: Images,
    pub(super) numbers: Vec<usize>,
    pub(super) items: Vec<(ItemRef, usize)>,
    /// The contents of those that are written over.
    in_place: Images,
    touched: Vec<Touched>,
    leaves: Vec<Leaf>,
}

/// Reading.
impl Engine {
    /// The entries of leaf `number`.
    fn leaf_elements(&self, id: u32, number: u32) -> &[u8] {
        let number = FIRST_LEAF + number as usize;
        let (_, item) = chunk_item(&self.log, &self.collections, id, number);
        element::used(item.value())
    }

    /// The last leaf whose first entry is before `bound`, or the first leaf,
    /// and the number of its first entry.
    fn leaf_before(&self, id: u32, bound: Bound<'_>) -> (Leaf, usize) {
        let order = self.collections.get(id).order();
        let first = |leaf: Leaf| Place::first(self.leaf_elements(id, leaf.number)).member;
        order.leaf(order.seek(|leaf| bound.has(leaf.score, || first(leaf))))
    }

    /// The leaf that has the entry at `place`, or would have it, and the
    /// number of its first entry.
    fn leaf_at(&self, id: u32, place: Place<'_>) -> (Leaf, usize) {
        let (score, equal) = (place.score, Equal::Through(place.member));
        self.leaf_before(id, Bound { score, equal })
    }

    /// How many entries of a sorted set are before `bound`.
    fn count_before(&self, found: Found, bound: Bound<'_>) -> usize {
        let is_before = |place: &Place<'_>| bound.has(place.score, || place.member);
        let Some(id) = self.split_of(found) else {
            let item = Item::parse(self.log.bytes(found.item));
            return places(item.value()).filter(is_before).count();
        };
        let (leaf, start) = self.leaf_before(id, bound);
        let places = places(self.leaf_elements(id, leaf.number));
        start + places.take_while(is_before).count()
    }

    /// The score of an encoded member.
    fn score_in(&self, found: Found, member: &[u8]) -> Option<f64> {
        let (elements, entry) = self.entry_of(found, member)?;
        Some(element::score_of(entry.value(elements)))
    }
}

/// Asking what a write can take.
impl Engine {
    /// The leaves of the split sorted set `id` in which the encoded `member`
    /// is and in which it will be with the score `new`, if that is known.
    pub(super) fn leaves_for(
        &self,
        id: u32,
        member: &[u8],
        new: Option<f64>,
    ) -> impl Iterator<Item = usize> {
        let chunk = self.collections.chunk_for(id, member);
        let (_, item) = chunk_item(&self.log, &self.collections, id, chunk);
        let old = element::find(item.value(), member, KIND)
            .map(|entry| element::score_of(entry.value(item.value())));
        [old, new].into_iter().flatten().map(move |score| {
            let (leaf, _) = self.leaf_at(id, Place { score, member });
            FIRST_LEAF + leaf.number as usize
        })
    }
}

/// Writing.
impl Engine {
    /// Works out how `edits`, which are in order and all for the sorted set
    /// `id`, change its leaves.
    fn plan_leaves(&self, id: u32, edits: &[Edit<'_>]) -> LeafChanges {
        let order = self.collections.get(id).order();
        let limit = self.collections.limits.chunk_bytes;
        let mut changes = LeafChanges::default();
        let mut next_numbers = order.next_numbers();
        let mut entries = Vec::new();
        let mut rest = edits;
        while let Some(edit) = rest.first() {
            // All edits before the next leaf are for this one.
            let (old, start) = self.leaf_at(id, edit.entry.place);
            let end = start + old.count as usize;
            let next = (end < order.len())
                .then(|| Place::first(self.leaf_elements(id, order.leaf(end).0.number)));
            let count = rest.partition_point(|edit| {
                next.is_none_or(|next| edit.entry.place.compare(&next).is_lt())
            });
            let (own, others) = rest.split_at(count);
            rest = others;

            let number = FIRST_LEAF + old.number as usize;
            let (_, item) = chunk_item(&self.log, &self.collections, id, number);
            let elements = element::used(item.value());
            let mut own = own.iter().peekable();
            entries.clear();
            for entry in placed(elements) {
                while let Some(edit) =
                    own.next_if(|edit| edit.adds && edit.entry.place.compare(&entry.place).is_lt())
                {
                    entries.push(edit.entry);
                }
                let gone = own
                    .next_if(|edit| !edit.adds && edit.entry.place.compare(&entry.place).is_eq());
                if gone.is_none() {
                    entries.push(entry);
                }
            }
            // Members that are added in the order of their scores fill one
            // leaf after the other.
            let fill = next.is_none() && entries.len() == old.count as usize;
            debug_assert!(own.clone().all(|edit| edit.adds));
            entries.extend(own.map(|edit| edit.entry));

            let (mut images, leaves) = (Images::default(), changes.leaves.len());
            cut(&entries, limit, fill, |image, leaf| {
                images.push(image);
                changes.leaves.push(leaf);
            });
            let new = images.len();
            let in_place = new == 1
                && images
                    .iter()
                    .all(|image| keeps_item(image.len(), item.value().len()));
            let kept = images.iter().position(|image| image == elements);
            for (at, image) in images.iter().enumerate() {
                let leaf = &mut changes.leaves[leaves + at];
                leaf.number = if at == kept.unwrap_or(0) {
                    old.number
                } else {
                    next_numbers.next().expect("there is no end of them") as u32
                };
                if kept == Some(at) {
                    continue;
                }
                if in_place {
                    let mut image = image.to_vec();
                    pad(&mut image, item.value().len());
                    changes.in_place.push(&image);
                } else {
                    changes.appended.push(image);
                    changes.numbers.push(FIRST_LEAF + leaf.number as usize);
                }
            }
            changes.touched.push(Touched {
                start,
                old,
                new,
                in_place,
                kept,
            });
        }
        changes
    }

    /// Makes the changes, for which there are the items. Nothing can fail.
    pub(super) fn change_leaves(&mut self, found: Found, id: u32, changes: &mut LeafChanges) {
        let (mut items, mut images) = (changes.items.drain(..), changes.appended.iter());
        let mut in_place = changes.in_place.iter();
        let mut leaves = &changes.leaves[..];
        let mut new_leaves = Vec::with_capacity(changes.touched.len());
        for touched in &changes.touched {
            let (new, others) = leaves.split_at(touched.new);
            leaves = others;
            new_leaves.push(new);
            for (at, leaf) in new.iter().enumerate() {
                if touched.kept == Some(at) {
                    continue;
                }
                let number = FIRST_LEAF + leaf.number as usize;
                if touched.in_place {
                    let image = in_place.next().expect("there is one for each");
                    self.write_chunk_in_place(found, id, number, image);
                    continue;
                }
                let (item, size) = items.next().expect("there is one for each");
                let image = images.next().expect("there is one for each");
                if at == 0 && touched.kept.is_none() {
                    self.replace_chunk(found, id, number, item, image.len());
                } else {
                    let given = self.collections.add_leaf(id, item, size);
                    debug_assert_eq!(given, leaf.number);
                }
            }
        }
        // From the last, so that the numbers of the entries before stay.
        for (touched, new) in changes.touched.iter().zip(&new_leaves).rev() {
            if new.is_empty() {
                self.free_leaf(found, id, touched.old.number);
            }
            self.collections
                .change_order(id, |order| order.replace(touched.start, new));
        }
        let (mut before, mut after) = (0, 0);
        for (touched, new) in changes.touched.iter().zip(&new_leaves) {
            if let [leaf] = new
                && leaf.count < touched.old.count
            {
                self.join_leaf(found, id, touched.start + after - before);
            }
            before += touched.old.count as usize;
            after += new.iter().map(|leaf| leaf.count as usize).sum::<usize>();
        }
    }

    /// Releases the chunk of a leaf that has no entries any more.
    fn free_leaf(&mut self, found: Found, id: u32, number: u32) {
        let chunk = FIRST_LEAF + number as usize;
        self.preserve_chunk(found, id, chunk);
        let (item_ref, item) = chunk_item(&self.log, &self.collections, id, chunk);
        let size = item.size();
        self.collections.drop_leaf(id, number, size);
        self.log.free(item_ref, size);
    }

    /// Takes the entry of an encoded member with this score out of its leaf.
    /// Needs no memory.
    pub(super) fn remove_from_leaf(
        &mut self,
        found: Found,
        id: u32,
        member: &[u8],
        score: f64,
        image: &mut Vec<u8>,
    ) {
        let (leaf, start) = self.leaf_at(id, Place { score, member });
        let elements = self.leaf_elements(id, leaf.number);
        let entry = element::find(elements, member, KIND).expect("a member has a place");
        image.clear();
        image.extend_from_slice(&elements[..entry.start]);
        image.extend_from_slice(&elements[entry.end..]);
        if image.is_empty() {
            self.free_leaf(found, id, leaf.number);
            self.collections
                .change_order(id, |order| order.replace(start, &[]));
            return;
        }
        let left = Leaf {
            count: leaf.count - 1,
            score: Place::first(image).score,
            ..leaf
        };
        self.write_chunk(found, id, FIRST_LEAF + leaf.number as usize, image)
            .expect("removing an entry needs no memory");
        self.collections
            .change_order(id, |order| order.replace(start, &[left]));
        self.join_leaf(found, id, start);
    }

    /// Joins the leaf with entry `rank` with one next to it if it has become
    /// short and both fit into one, and there is memory for that.
    fn join_leaf(&mut self, found: Found, id: u32, rank: usize) {
        let limit = self.collections.limits.chunk_bytes;
        let order = self.collections.get(id).order();
        let (leaf, start) = order.leaf(rank);
        let bytes = self.leaf_elements(id, leaf.number).len();
        if bytes > limit / 4 {
            return;
        }
        let end = start + leaf.count as usize;
        let pairs = [
            (end < order.len()).then_some((start, end)),
            (start > 0).then(|| (start - 1, start)),
        ];
        for (left, right) in pairs.into_iter().flatten() {
            let order = self.collections.get(id).order();
            let ((left, at), (right, behind)) = (order.leaf(left), order.leaf(right));
            let mut image = self.leaf_elements(id, left.number).to_vec();
            image.extend_from_slice(self.leaf_elements(id, right.number));
            if image.len() > limit {
                continue;
            }
            let number = FIRST_LEAF + left.number as usize;
            if self.write_chunk(found, id, number, &mut image).is_err() {
                return;
            }
            self.free_leaf(found, id, right.number);
            let joined = Leaf {
                count: left.count + right.count,
                ..left
            };
            self.collections.change_order(id, |order| {
                order.replace(behind, &[]);
                order.replace(at, &[joined]);
            });
            return;
        }
    }

    /// Writes the leaves of a collection, if it is a sorted set, to the
    /// snapshot in progress as far as that still needs them.
    pub(super) fn preserve_leaves(&mut self, found: Found, id: u32) {
        if found.kind != KIND {
            return;
        }
        for leaf in 0..self.collections.get(id).order().end() {
            let number = FIRST_LEAF + leaf;
            if self.collections.get(id).chunk(number).is_some() {
                self.preserve_chunk(found, id, number);
            }
        }
    }

    /// Gives members the scores in `changes`, which are not the ones they
    /// have.
    fn change_scores(
        &mut self,
        found: Option<Found>,
        key: &[u8],
        changes: &[Change<'_>],
        work: &mut Work,
    ) -> Result<(), CollectionError> {
        for change in changes {
            work.push_scored(change.member, change.new);
        }
        let split = found.and_then(|found| Some((found, self.split_of(found)?)));
        let Some((found, id)) = split else {
            self.set_in_packed(found, key, hash_key(key), work, false)?;
            return Ok(());
        };
        let mut edits = Vec::with_capacity(2 * changes.len());
        for (change, entry) in changes.iter().zip(placed(&work.arena)) {
            edits.extend(change.old.map(|score| Edit {
                entry: Placed {
                    place: Place {
                        score,
                        ..entry.place
                    },
                    ..entry
                },
                adds: false,
            }));
            edits.push(Edit { entry, adds: true });
        }
        edits.sort_unstable_by(|a, b| a.entry.place.compare(&b.entry.place));
        let mut leaves = self.plan_leaves(id, &edits);
        self.set_in_split(found, id, key, work, false, Some(&mut leaves))?;
        Ok(())
    }
}

/// A member that gets a score.
struct Change<'a> {
    member: &'a [u8],
    /// The one it has.
    old: Option<f64>,
    new: f64,
}

impl SortedSetStore for Engine {
    fn sorted_add(
        &mut self,
        key: &[u8],
        members: &[(&[u8], f64)],
        rule: SortedAddRule,
        now_ms: u64,
    ) -> Result<SortedAdded, CollectionError> {
        check_lengths(key, &[])?;
        for (member, score) in members {
            check_lengths(&[], member)?;
            assert!(!score.is_nan(), "a score is a number");
        }
        let mut done = SortedAdded::default();
        let found = self.find(key, KIND, now_ms)?;
        let mut changes: Vec<Change<'_>> = Vec::with_capacity(members.len());
        // Where a member is among them, if it can be there twice.
        let mut seen = HashMap::new();
        self.with_work(KIND, |engine, work| {
            for &(member, score) in members {
                let at = match members.len() {
                    1 => changes.len(),
                    _ => *seen.entry(member).or_insert(changes.len()),
                };
                if at == changes.len() {
                    let old = found.and_then(|found| engine.score_in(found, work.encode(member)));
                    let new = old.unwrap_or(f64::NAN);
                    changes.push(Change { member, old, new });
                }
                let change = &mut changes[at];
                let now = Some(change.new).filter(|score| !score.is_nan());
                if rule.admits(now, score) && now != Some(score) {
                    done.added += usize::from(now.is_none());
                    done.changed += usize::from(now.is_some());
                    change.new = score;
                }
            }
        });
        changes.retain(|change| !change.new.is_nan() && change.old != Some(change.new));
        if changes.is_empty() {
            return Ok(done);
        }
        let bytes = changes.iter().map(|change| change.member.len() + 9);
        self.before_write(key, bytes.sum(), now_ms);
        // Making room can have moved the item of the key.
        let found = self.find(key, KIND, now_ms)?;
        self.with_work(KIND, |engine, work| {
            engine.change_scores(found, key, &changes, work)
        })?;
        Ok(done)
    }

    fn sorted_remove(
        &mut self,
        key: &[u8],
        members: &[&[u8]],
        now_ms: u64,
    ) -> Result<usize, WrongType> {
        self.remove_entries(key, KIND, members, now_ms)
    }

    fn sorted_score(
        &mut self,
        key: &[u8],
        member: &[u8],
        now_ms: u64,
    ) -> Result<Option<f64>, WrongType> {
        let Some(found) = self.find(key, KIND, now_ms)? else {
            return Ok(None);
        };
        Ok(self.with_work(KIND, |engine, work| {
            engine.score_in(found, work.encode(member))
        }))
    }

    fn sorted_rank(
        &mut self,
        key: &[u8],
        member: &[u8],
        now_ms: u64,
    ) -> Result<Option<(usize, f64)>, WrongType> {
        let Some(found) = self.find(key, KIND, now_ms)? else {
            return Ok(None);
        };
        Ok(self.with_work(KIND, |engine, work| {
            let member = work.encode(member);
            let score = engine.score_in(found, member)?;
            let equal = Equal::Before(member);
            let rank = engine.count_before(found, Bound { score, equal });
            Some((rank, score))
        }))
    }

    fn sorted_before(
        &mut self,
        key: &[u8],
        bound: ScoreBound,
        now_ms: u64,
    ) -> Result<usize, WrongType> {
        let Some(found) = self.find(key, KIND, now_ms)? else {
            return Ok(0);
        };
        let equal = match bound.after {
            true => Equal::All,
            false => Equal::None,
        };
        let score = bound.score;
        Ok(self.count_before(found, Bound { score, equal }))
    }

    fn sorted_size(&mut self, key: &[u8], now_ms: u64) -> Result<SortedSetSize, WrongType> {
        let Some(found) = self.find(key, KIND, now_ms)? else {
            return Ok(SortedSetSize::default());
        };
        let totals = self.totals(found);
        Ok(SortedSetSize {
            members: totals.entries,
            bytes: totals.field_bytes,
        })
    }

    fn sorted_range(
        &mut self,
        key: &[u8],
        (from, count): (usize, usize),
        reversed: bool,
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>, f64) -> ControlFlow<()>,
    ) -> Result<(), WrongType> {
        let Some(found) = self.find(key, KIND, now_ms)? else {
            return Ok(());
        };
        let mut visit = |place: &Place<'_>| visit(element::decode(place.member), place.score);
        let Some(id) = self.split_of(found) else {
            let item = Item::parse(self.log.bytes(found.item));
            let mut places: Vec<Place<'_>> = places(item.value()).collect();
            places.sort_unstable_by(|a, b| match reversed {
                false => a.compare(b),
                true => b.compare(a),
            });
            let _ = places.iter().skip(from).take(count).try_for_each(visit);
            return Ok(());
        };
        let order = self.collections.get(id).order();
        let mut left = count.min(order.len().saturating_sub(from));
        // How many entries are on the way from the front.
        let mut at = match reversed {
            false => from,
            true => order.len().saturating_sub(from),
        };
        while left > 0 {
            let (leaf, start) = order.leaf(if reversed { at - 1 } else { at });
            let places = places(self.leaf_elements(id, leaf.number));
            let step;
            let flow = if reversed {
                let places: Vec<Place<'_>> = places.take(at - start).collect();
                step = places.len().min(left);
                at = start;
                places.iter().rev().take(left).try_for_each(&mut visit)
            } else {
                step = (start + leaf.count as usize - at).min(left);
                let mut places = places.skip(at - start).take(left);
                at = start + leaf.count as usize;
                places.try_for_each(|place| visit(&place))
            };
            if flow.is_break() {
                break;
            }
            left -= step;
        }
        Ok(())
    }
}
