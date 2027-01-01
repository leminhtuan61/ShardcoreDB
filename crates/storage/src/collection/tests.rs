//! Tests of collections in the engine.
//!
//! The model tests run random operations on an [`Engine`] and on the
//! [`HashMapStore`] model, whose collections are those of the standard
//! library: strings, hashes, sets, lists and sorted sets share the keys, collections grow over
//! the limits of both forms and shrink back, and steps of the cleaner and of the sweep and
//! snapshots at random moments come in between. Whatever the engine answers
//! must be what the model answers, a snapshot must load as what the model
//! held when it began, and every sum the engine keeps must equal a recount.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::ControlFlow;

use super::element;
use super::hash::chunk_item;
use super::order::FIRST_LEAF;
use super::sorted::{Place, places};
use super::table::{Limits, Shape, chunk_of};
use super::*;
use crate::engine::{Config, Engine};
use crate::index::IndexConfig;
use crate::item::{Item, Tag};
use crate::log::ItemRef;
use crate::snapshot;
use crate::snapshot_tests::Rng;
use crate::{
    HashMapStore, KeyExpiry, LoadError, SetExpiry, SetOptions, SetOutcome, SnapshotProgress,
};

/// The keys of a store, with what each holds and its deadline.
pub(crate) type Contents = BTreeMap<Vec<u8>, (Held, Option<u64>)>;

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Held {
    String(Vec<u8>),
    Hash(BTreeMap<Vec<u8>, Vec<u8>>),
    Set(BTreeSet<Vec<u8>>),
    List(Vec<Vec<u8>>),
    SortedSet(Vec<(Vec<u8>, f64)>),
}

pub(super) const TINY: Config = Config {
    segment_size: 4096,
    max_segments: usize::MAX,
    index: IndexConfig {
        min_groups: 1,
        max_groups: 2,
        max_depth: 6,
        max_rel_depth: 2,
    },
};

/// Limits a few fields reach, with chunks that stay below the largest item
/// of a [`TINY`] log.
pub(super) const SMALL: Limits = Limits {
    packed_bytes: 128,
    packed_entries: 8,
    chunk_bytes: 128,
    chunk_entries: 8,
};

pub(super) fn engine(config: Config, limits: Limits) -> Engine {
    let mut engine = Engine::with_config(config);
    engine.collections.limits = limits;
    engine.collections.fix_hash();
    engine
}

impl Engine {
    /// The part of `check_invariants` that is about collections. `items`
    /// are the items of the index.
    pub(crate) fn check_collections(&self, items: &[ItemRef]) {
        self.collections.check();
        let mut linked = HashSet::new();
        for &item in items {
            let item = Item::parse(self.log.bytes(item));
            assert_ne!(item.tag(), Tag::CHUNK, "a chunk is in the index");
            let Some(kind) = Kind::of(item.tag()) else {
                assert_eq!(item.tag(), Tag::STRING);
                continue;
            };
            if !item.tag().is_split() {
                let count = element::entries(item.value(), kind).count();
                assert!(count > 0, "an empty collection");
                let used = element::used(item.value()).len();
                let limits = self.collections.limits;
                assert!(
                    count == 1 || (count <= limits.packed_entries && used <= limits.packed_bytes),
                    "a packed collection of {count} entries and {used} bytes"
                );
                if kind != Kind::List {
                    check_distinct(item.value(), kind);
                }
                continue;
            }
            let id = split_id(&item);
            assert!(linked.insert(id), "two keys hold collection {id}");
            let collection = self.collections.get(id);
            assert!(!collection.is_dying());
            assert_eq!(collection.kind, kind);
            assert_eq!(collection.key_hash, crate::engine::hash_key(item.key()));
            if kind == Kind::List {
                self.check_list(id);
                continue;
            }
            assert!(collection.len() >= 2);
            let mut totals = super::table::Totals::default();
            let mut stored = 0;
            for number in 0..collection.len() {
                let chunk = collection.chunk(number).expect("a chunk is missing");
                let chunk = Item::parse(self.log.bytes(chunk));
                assert_eq!(chunk.tag(), Tag::CHUNK);
                assert_eq!(parse_chunk_key(chunk.key()), (id, number));
                stored += chunk.size();
                let elements = chunk.value();
                totals += super::hash::totals_of(&self.collections, elements, kind);
                for entry in element::entries(elements, kind) {
                    let hash = self
                        .collections
                        .hash_field(collection.field_key, entry.field(elements));
                    assert_eq!(chunk_of(hash, collection.len()), number);
                }
                check_distinct(elements, kind);
            }
            if kind == Kind::SortedSet {
                stored += self.check_leaves(id);
            }
            assert_eq!(totals, collection.totals);
            assert_eq!(stored, collection.stored);
        }
        for id in 0..self.collections.end() {
            if let Some(collection) = self.collections.find(id) {
                assert_eq!(collection.is_dying(), !linked.contains(&id), "{id}");
            }
        }
    }

    /// Checks that the leaves of a sorted set have its entries in order, and
    /// returns their size.
    fn check_leaves(&self, id: u32) -> usize {
        let set = self.collections.get(id);
        let order = set.order();
        let leaves = order.check();
        assert_eq!(leaves.len(), order.leaves());
        let (mut stored, mut last) = (0, None::<Place<'_>>);
        for leaf in &leaves {
            let number = FIRST_LEAF + leaf.number as usize;
            let chunk = set.chunk(number).expect("a leaf is missing");
            let chunk = Item::parse(self.log.bytes(chunk));
            assert_eq!(chunk.tag(), Tag::CHUNK);
            assert_eq!(parse_chunk_key(chunk.key()), (id, number));
            stored += chunk.size();
            let elements = chunk.value();
            assert_eq!(places(elements).count(), leaf.count as usize);
            assert_eq!(Place::first(elements).score, leaf.score);
            for place in places(elements) {
                assert!(last.is_none_or(|last| last.compare(&place).is_lt()));
                last = Some(place);
                let chunk = self.collections.chunk_for(id, place.member);
                let (_, item) = chunk_item(&self.log, &self.collections, id, chunk);
                let entry = element::find(item.value(), place.member, Kind::SortedSet);
                let score = entry.expect("a member is missing").value(item.value());
                assert_eq!(element::score_of(score).to_bits(), place.score.to_bits());
            }
        }
        assert_eq!(order.len(), set.totals.entries);
        stored
    }

    fn check_list(&self, id: u32) {
        let list = self.collections.get(id);
        let mut totals = super::table::Totals::default();
        let mut stored = 0;
        for at in 0..list.len() {
            let number = list.number(at);
            let chunk = list.chunk(number).expect("a chunk is missing");
            let chunk = Item::parse(self.log.bytes(chunk));
            assert_eq!(chunk.tag(), Tag::CHUNK);
            assert_eq!(parse_chunk_key(chunk.key()), (id, number));
            stored += chunk.size();
            let elements = element::in_chunk(chunk.value(), Kind::List);
            let chunk = super::hash::totals_of(&self.collections, elements, Kind::List);
            assert!(chunk.entries > 0, "an empty chunk");
            assert_eq!(chunk.entries, list.sequence().count(at));
            totals += chunk;
        }
        assert_eq!(totals, list.totals);
        assert_eq!(totals.entries, list.sequence().elements());
        assert_eq!(stored, list.stored);
    }

    /// The number of chunks of the hash `key` holds; 1 if it is packed.
    pub(super) fn chunks(&mut self, key: &[u8]) -> usize {
        match self.split_hash_id(key, 0) {
            Some(id) => self.collections.get(id).len(),
            None => 1,
        }
    }
}

fn check_distinct(elements: &[u8], kind: Kind) {
    let mut seen = HashSet::new();
    for entry in element::entries(elements, kind) {
        assert!(seen.insert(entry.field(elements)), "a field is there twice");
        let parts = [entry.field(elements), entry.value(elements)];
        let strings = if kind == Kind::SortedSet {
            assert!(element::is_canonical_score(parts[1]));
            1
        } else {
            kind.elements()
        };
        for part in &parts[..strings] {
            // Encoded as it would be now.
            let mut buffer = ElementBuffer::default();
            let element = element::decode(part);
            let mut again = Vec::new();
            element::encode(&mut again, element.bytes(&mut buffer));
            assert_eq!(again, *part);
        }
    }
}

pub(super) fn text(element: Element<'_>) -> Vec<u8> {
    element.bytes(&mut ElementBuffer::default()).to_vec()
}

/// All fields of a hash; an error if the key holds a string.
pub(super) fn all(
    store: &mut impl CollectionStore,
    key: &[u8],
    now: u64,
) -> Result<BTreeMap<Vec<u8>, Vec<u8>>, WrongType> {
    let mut fields = BTreeMap::new();
    let mut visit = |field: Element<'_>, value: Element<'_>| {
        assert!(fields.insert(text(field), text(value)).is_none());
        ControlFlow::Continue(())
    };
    store.hash_each(key, now, &mut visit)?;
    Ok(fields)
}

/// All members of a set; an error if the key holds something else.
pub(super) fn members(
    store: &mut impl SetStore,
    key: &[u8],
    now: u64,
) -> Result<BTreeSet<Vec<u8>>, WrongType> {
    let mut members = BTreeSet::new();
    store.set_each(key, now, &mut |member| {
        assert!(members.insert(text(member)));
        ControlFlow::Continue(())
    })?;
    Ok(members)
}

/// All elements of a list; an error if the key holds something else.
pub(super) fn elements(
    store: &mut impl ListStore,
    key: &[u8],
    now: u64,
) -> Result<Vec<Vec<u8>>, WrongType> {
    range(store, key, 0, usize::MAX, now)
}

pub(super) fn range(
    store: &mut impl ListStore,
    key: &[u8],
    from: usize,
    count: usize,
    now: u64,
) -> Result<Vec<Vec<u8>>, WrongType> {
    let mut elements = Vec::new();
    store.list_range(key, from, count, now, &mut |element| {
        elements.push(text(element));
        ControlFlow::Continue(())
    })?;
    Ok(elements)
}

/// Members of a sorted set with their scores, in order or from the last on; an
/// error if the key holds something else.
pub(super) fn sorted(
    store: &mut impl SortedSetStore,
    key: &[u8],
    from_and_count: (usize, usize),
    reversed: bool,
    now: u64,
) -> Result<Vec<(Vec<u8>, f64)>, WrongType> {
    let mut members = Vec::new();
    store.sorted_range(key, from_and_count, reversed, now, &mut |member, score| {
        members.push((text(member), score));
        ControlFlow::Continue(())
    })?;
    Ok(members)
}

/// Takes elements off a list and returns them.
pub(super) fn pop(
    store: &mut impl ListStore,
    key: &[u8],
    end: End,
    count: usize,
    now: u64,
) -> Result<Vec<Vec<u8>>, WrongType> {
    let mut elements = Vec::new();
    let taken = store.list_pop(key, end, count, now, &mut |element| {
        elements.push(text(element));
    })?;
    assert_eq!(taken, elements.len());
    Ok(elements)
}

pub(super) fn get(
    store: &mut impl CollectionStore,
    key: &[u8],
    fields: &[&[u8]],
    now: u64,
) -> Result<Vec<Option<Vec<u8>>>, WrongType> {
    let mut values = Vec::new();
    store.hash_get(key, fields, now, &mut |value| {
        values.push(value.map(text));
        ControlFlow::Continue(())
    })?;
    Ok(values)
}

fn hset(store: &mut impl CollectionStore, key: &[u8], field: &[u8], value: &[u8]) -> usize {
    store.hash_set(key, &[(field, value)], false, 0).unwrap()
}

/// Checks that `store` holds exactly `expected` at `now`.
pub(super) fn assert_holds(store: &mut Engine, expected: &Contents, now: u64, context: &str) {
    for (key, (value, deadline_ms)) in expected {
        match value {
            Held::String(value) => assert_eq!(
                store.get_string(key, now),
                Ok(Some(&value[..])),
                "{context}"
            ),
            Held::Hash(fields) => {
                assert_eq!(all(store, key, now).as_ref(), Ok(fields), "{context}");
            }
            Held::Set(expected) => {
                assert_eq!(members(store, key, now).as_ref(), Ok(expected), "{context}");
            }
            Held::List(expected) => {
                assert_eq!(
                    elements(store, key, now).as_ref(),
                    Ok(expected),
                    "{context}"
                );
            }
            Held::SortedSet(expected) => assert_eq!(
                sorted(store, key, (0, usize::MAX), false, now).as_ref(),
                Ok(expected),
                "{context}"
            ),
        }
        let expiry = deadline_ms.map_or(KeyExpiry::Never, KeyExpiry::At);
        assert_eq!(store.expiry(key, now), expiry, "{context}");
    }
}

/// A snapshot in progress and what it must hold.
struct Taking {
    expected: Contents,
    began_at: u64,
    stream: Vec<u8>,
    complete: bool,
}

impl Taking {
    fn begin(engine: &mut Engine, model: &HashMapStore, now: u64) -> Self {
        engine.snapshot_begin(now);
        Self {
            expected: model.contents(now),
            began_at: now,
            stream: Vec::new(),
            complete: false,
        }
    }

    fn drain(&mut self, engine: &mut Engine) {
        let mut buffer = Vec::new();
        engine.snapshot_swap_buffer(&mut buffer);
        self.stream.extend_from_slice(&buffer);
    }

    /// Finishes the walk and loads the stream into an engine with other
    /// limits, which must then hold what the model held.
    fn finish(mut self, engine: &mut Engine, config: Config, limits: Limits, context: &str) {
        while !self.complete {
            self.complete = engine.snapshot_step(64) == SnapshotProgress::Complete;
        }
        self.drain(engine);
        let (records, parts) = (engine.snapshot_records(), engine.snapshot_parts());
        engine.snapshot_end();

        let entries: Vec<_> = snapshot::entries(&self.stream)
            .map(|entry| entry.unwrap_or_else(|error| panic!("{context}: {error}")))
            .collect();
        assert_eq!(entries.len() as u64, records, "{context}");
        assert_eq!(
            entries.iter().filter(|entry| entry.is_part()).count() as u64,
            parts,
            "{context}"
        );
        let mut keys = HashSet::new();
        let mut loaded = Engine::with_config(config);
        loaded.collections.limits = limits;
        loaded.collections.hash_like(&engine.collections);
        for entry in entries {
            // The record of a key is there once, and before its parts.
            assert_eq!(keys.insert(entry.key()), !entry.is_part(), "{context}");
            loaded.load(entry, self.began_at).unwrap();
        }
        loaded.load_end().unwrap();
        loaded.check_invariants();
        assert_eq!(keys.len(), self.expected.len(), "{context}");
        assert_eq!(loaded.len(), self.expected.len(), "{context}");
        assert_holds(&mut loaded, &self.expected, self.began_at, context);
    }
}

/// The keys of a run that are watched, each with what there is to compare
/// at the next look.
#[derive(Default)]
struct Watching {
    keys: BTreeMap<Vec<u8>, Look>,
}

struct Look {
    number: u64,
    expiry: KeyExpiry,
    /// A command has changed the key since.
    changed: bool,
    /// A command has written to the key since, maybe what it held before.
    written: bool,
}

impl Watching {
    fn look(engine: &mut Engine, model: &mut HashMapStore, key: &[u8], now: u64) -> Look {
        Look {
            number: engine.watched_number(key, now),
            expiry: model.expiry(key, now),
            changed: false,
            written: false,
        }
    }

    /// Begins or ends the watch of `key`.
    fn toggle(&mut self, engine: &mut Engine, model: &mut HashMapStore, key: &[u8], now: u64) {
        if self.keys.remove(key).is_some() {
            engine.unwatch(key);
        } else {
            engine.watch(key);
            let look = Self::look(engine, model, key, now);
            self.keys.insert(key.to_vec(), look);
        }
        assert_eq!(engine.watched_keys(), self.keys.len());
    }

    fn wrote(&mut self, key: &[u8], changed: bool) {
        if let Some(look) = self.keys.get_mut(key) {
            look.changed |= changed;
            look.written = true;
        }
    }

    /// The number of `key` is another one if and only if the key has
    /// changed since the last look.
    fn check(
        &mut self,
        engine: &mut Engine,
        model: &mut HashMapStore,
        key: &[u8],
        now: u64,
        seen: &mut Seen,
        context: &str,
    ) {
        let Some(before) = self.keys.get_mut(key) else {
            return;
        };
        let look = Self::look(engine, model, key, now);
        let expired = before.expiry != KeyExpiry::Missing && look.expiry == KeyExpiry::Missing;
        if before.changed || before.expiry != look.expiry {
            assert_ne!(before.number, look.number, "{context}");
            seen.watched_changes += 1;
            seen.watched_expired += usize::from(expired && !before.written);
        } else if !before.written {
            assert_eq!(before.number, look.number, "{context}");
            seen.watched_unchanged += 1;
        }
        *before = look;
    }
}

/// What a run of the model test came across.
#[derive(Debug, Default)]
struct Seen {
    watched_changes: usize,
    watched_expired: usize,
    watched_unchanged: usize,
    snapshots: usize,
    split: usize,
    packed_again: usize,
    /// Of the collections split, those that were sets, and the same for the
    /// other way.
    split_sets: usize,
    sets_packed_again: usize,
    split_lists: usize,
    lists_packed_again: usize,
    split_sorted_sets: usize,
    sorted_sets_packed_again: usize,
    refused: usize,
    max_chunks: usize,
}

/// One random run; see the module documentation. With a limit on the
/// segments the engine refuses writes at times, and must then be unchanged.
fn run(seed: u64, config: Config, limits: Limits, fields: u64, ops: usize, seen: &mut Seen) {
    let mut rng = Rng(seed);
    let mut engine = engine(config, limits);
    if seed.is_multiple_of(7) {
        engine.collections.collide(seed);
    }
    if seed.is_multiple_of(5) {
        engine.set_snapshot_epoch(u16::MAX - 2);
    }
    let mut model = HashMapStore::new();
    let mut now = 1_000u64;
    let mut taking: Option<Taking> = None;
    let step_one_in = [1, 3, 20, 400][rng.below(4) as usize];
    let mut growing = true;
    let mut watching = Watching::default();
    const KEYS: u64 = 12;

    for step in 0..ops {
        let context = format!("seed {seed}, operation {step}");
        match &mut taking {
            None => {
                if rng.one_in(120) {
                    taking = Some(Taking::begin(&mut engine, &model, now));
                    seen.snapshots += 1;
                }
            }
            Some(snapshot) => {
                if !snapshot.complete && rng.one_in(step_one_in) {
                    let budget = [1, 8, 64, 100_000][rng.below(4) as usize];
                    snapshot.complete = engine.snapshot_step(budget) == SnapshotProgress::Complete;
                }
                if rng.one_in(7) {
                    snapshot.drain(&mut engine);
                }
                if (snapshot.complete && rng.one_in(8)) || rng.one_in(800) {
                    let other = [SMALL, Limits::default()][rng.below(2) as usize];
                    let finished = taking.take().unwrap();
                    finished.finish(&mut engine, config_of(config), other, &context);
                }
            }
        }

        // Runs of growth and of shrinking, so that hashes cross the limits
        // of their form in both directions.
        if rng.one_in(300) {
            growing = !growing;
        }
        let number = rng.below(KEYS);
        let key = format!("key{number}").into_bytes();
        let key = &key[..];
        // Each key is mostly of one type, and now and then taken for
        // another.
        let kind = (number + u64::from(rng.one_in(40))) % 4;
        let (on_set, on_list, on_sorted) = (kind == 1, kind == 2, kind == 3);
        let end = [End::Front, End::Back][rng.below(2) as usize];
        if rng.one_in(40) {
            watching.toggle(&mut engine, &mut model, key, now);
        }
        let split = engine.split_hash_id(key, now).is_some();
        let field = |rng: &mut Rng| match rng.below(fields) {
            // Integers, short strings, and one longer than a tag can say.
            id if id % 3 == 0 => (id as i64 - 40).to_string().into_bytes(),
            id if id % 97 == 1 => vec![id as u8; 230 + id as usize % 40],
            id => format!("field-{id}").into_bytes(),
        };
        let value = |rng: &mut Rng| match rng.below(40) {
            0..15 => (rng.next() as i64 >> rng.below(64))
                .to_string()
                .into_bytes(),
            38 => vec![7; rng.below(700) as usize],
            39 => vec![9; rng.below(9_000) as usize],
            _ => vec![b'v'; rng.below(24) as usize],
        };
        let score = |rng: &mut Rng| match rng.below(30) {
            0 => f64::INFINITY,
            1 => f64::NEG_INFINITY,
            2 => -0.0,
            3..8 => rng.below(4_000) as f64 / 64.0 - 10.0,
            8..12 => (rng.next() as i64 >> rng.below(64)) as f64,
            _ => rng.below(40) as f64 - 10.0,
        };
        let count = match rng.below(12) {
            0..8 => 1,
            8..11 => 1 + rng.below(6),
            _ => rng.below(fields / 2),
        };
        let choice = match rng.below(20) {
            0..12 if growing => 0,
            0..12 => 1,
            other => other,
        };
        match choice {
            0 if on_sorted => {
                let mut pairs: Vec<(Vec<u8>, f64)> = (0..count)
                    .map(|_| match rng.one_in(60) {
                        true => (value(&mut rng), score(&mut rng)),
                        false => (field(&mut rng), score(&mut rng)),
                    })
                    .collect();
                if rng.one_in(4) {
                    pairs.sort_by(|(_, a), (_, b)| a.total_cmp(b));
                }
                let pairs: Vec<(&[u8], f64)> = pairs
                    .iter()
                    .map(|(name, score)| (&name[..], *score))
                    .collect();
                let rule = match rng.below(12) {
                    0 => SortedAddRule {
                        only_new: true,
                        ..SortedAddRule::default()
                    },
                    1 => SortedAddRule {
                        only_old: true,
                        ..SortedAddRule::default()
                    },
                    2 => SortedAddRule {
                        only_greater: true,
                        ..SortedAddRule::default()
                    },
                    3 => SortedAddRule {
                        only_less: true,
                        only_old: true,
                        ..SortedAddRule::default()
                    },
                    _ => SortedAddRule::default(),
                };
                let known = rng.one_in(2);
                let scores: Vec<(&[u8], Option<f64>)> = (pairs.iter())
                    .map(|&(member, score)| (member, known.then_some(score)))
                    .collect();
                let need = engine.sorted_add_need(key, &scores, now);
                let free = engine.free_bytes();
                let answer = write(&mut engine, now, |engine| {
                    engine.sorted_add(key, &pairs, rule, now)
                });
                if answer == Err(StoreError::OutOfMemory.into()) {
                    assert_ne!(config.max_segments, usize::MAX);
                    assert!(need > free, "{context}: {need} of {free} bytes");
                    seen.refused += 1;
                    watching.wrote(key, false);
                } else {
                    let expected = model.sorted_add(key, &pairs, rule, now);
                    assert_eq!(answer, expected, "{context}");
                    if answer.is_ok_and(|done| done.added + done.changed > 0) {
                        watching.wrote(key, true);
                    }
                }
            }
            1 if on_sorted => {
                let mut names: Vec<Vec<u8>> = (0..count).map(|_| field(&mut rng)).collect();
                // Members that are long go this way, as those of sets.
                if let Ok(all) = sorted(&mut model, key, (0, usize::MAX), false, now) {
                    let all = all.into_iter().map(|(member, _)| member);
                    names.extend(all.filter(|member| member.len() > 300));
                }
                let names: Vec<&[u8]> = names.iter().map(|name| &name[..]).collect();
                let answer = engine.sorted_remove(key, &names, now);
                assert_eq!(answer, model.sorted_remove(key, &names, now), "{context}");
                if answer.is_ok_and(|removed| removed > 0) {
                    watching.wrote(key, true);
                }
            }
            12 if on_sorted => {
                for _ in 0..count.min(20) {
                    let name = field(&mut rng);
                    let rank = engine.sorted_rank(key, &name, now);
                    assert_eq!(rank, model.sorted_rank(key, &name, now), "{context}");
                    assert_eq!(
                        engine.sorted_score(key, &name, now),
                        rank.map(|rank| rank.map(|(_, score)| score)),
                        "{context}"
                    );
                    let (score, after) = (score(&mut rng), rng.one_in(2));
                    let bound = ScoreBound { score, after };
                    assert_eq!(
                        engine.sorted_before(key, bound, now),
                        model.sorted_before(key, bound, now),
                        "{context}, {bound:?}"
                    );
                }
                let size = engine.sorted_size(key, now);
                assert_eq!(size, model.sorted_size(key, now), "{context}");
                let members = size.map_or(0, |size| size.members);
                let part = (rng.below(members as u64 + 2) as usize, count as usize);
                let reversed = rng.one_in(2);
                assert_eq!(
                    sorted(&mut engine, key, part, reversed, now),
                    sorted(&mut model, key, part, reversed, now),
                    "{context}"
                );
            }
            0 if on_list => {
                let values: Vec<Vec<u8>> = (0..count).map(|_| value(&mut rng)).collect();
                let values: Vec<&[u8]> = values.iter().map(|value| &value[..]).collect();
                let answer = write(&mut engine, now, |engine| {
                    engine.list_push(key, end, &values, now)
                });
                if answer == Err(StoreError::OutOfMemory.into()) {
                    assert_ne!(config.max_segments, usize::MAX);
                    seen.refused += 1;
                    watching.wrote(key, false);
                } else {
                    assert_eq!(answer, model.list_push(key, end, &values, now), "{context}");
                    if answer.is_ok() && !values.is_empty() {
                        watching.wrote(key, true);
                    }
                }
            }
            1 if on_list => {
                let popped = pop(&mut engine, key, end, count as usize, now);
                let expected = pop(&mut model, key, end, count as usize, now);
                assert_eq!(popped, expected, "{context}");
                if popped.is_ok_and(|popped| !popped.is_empty()) {
                    watching.wrote(key, true);
                }
            }
            12 if on_list => {
                let size = engine.list_size(key, now);
                assert_eq!(size, model.list_size(key, now), "{context}");
                let elements = size.map_or(0, |size| size.elements);
                let from = rng.below(elements as u64 + 2) as usize;
                let found = range(&mut engine, key, from, count as usize, now);
                let expected = range(&mut model, key, from, count as usize, now);
                assert_eq!(found, expected, "{context}");
            }
            0 if on_set => {
                let names: Vec<Vec<u8>> = (0..count)
                    .map(|_| match rng.one_in(60) {
                        true => value(&mut rng),
                        false => field(&mut rng),
                    })
                    .collect();
                let names: Vec<&[u8]> = names.iter().map(|name| &name[..]).collect();
                let answer = write(&mut engine, now, |engine| engine.set_add(key, &names, now));
                if answer == Err(StoreError::OutOfMemory.into()) {
                    assert_ne!(config.max_segments, usize::MAX);
                    seen.refused += 1;
                    watching.wrote(key, false);
                } else {
                    assert_eq!(answer, model.set_add(key, &names, now), "{context}");
                    if answer.is_ok_and(|added| added > 0) {
                        watching.wrote(key, true);
                    }
                }
            }
            1 if on_set => {
                let mut names: Vec<Vec<u8>> = (0..count).map(|_| field(&mut rng)).collect();
                // Members that are long, which no field is, go this way.
                if let Ok(all) = members(&mut model, key, now) {
                    names.extend(all.into_iter().filter(|member| member.len() > 300));
                }
                let names: Vec<&[u8]> = names.iter().map(|name| &name[..]).collect();
                let answer = engine.set_remove(key, &names, now);
                assert_eq!(answer, model.set_remove(key, &names, now), "{context}");
                if answer.is_ok_and(|removed| removed > 0) {
                    watching.wrote(key, true);
                }
            }
            12 if on_set => {
                for _ in 0..count {
                    let name = field(&mut rng);
                    assert_eq!(
                        engine.set_has(key, &name, now),
                        model.set_has(key, &name, now),
                        "{context}"
                    );
                }
                assert_eq!(
                    engine.set_size(key, now),
                    model.set_size(key, now),
                    "{context}"
                );
            }
            0 => {
                let pairs: Vec<(Vec<u8>, Vec<u8>)> = (0..count)
                    .map(|_| (field(&mut rng), value(&mut rng)))
                    .collect();
                let pairs: Vec<(&[u8], &[u8])> =
                    pairs.iter().map(|(f, v)| (&f[..], &v[..])).collect();
                let only_new = rng.one_in(6);
                let answer = write(&mut engine, now, |engine| {
                    engine.hash_set(key, &pairs, only_new, now)
                });
                if answer == Err(StoreError::OutOfMemory.into()) {
                    assert_ne!(config.max_segments, usize::MAX);
                    seen.refused += 1;
                    watching.wrote(key, false);
                } else {
                    let expected = model.hash_set(key, &pairs, only_new, now);
                    assert_eq!(answer, expected, "{context}");
                    // A hash that gets a pair it holds is written as well.
                    let writes = !(only_new || pairs.is_empty());
                    if answer.is_ok_and(|added| added > 0 || writes) {
                        watching.wrote(key, true);
                    }
                }
            }
            1 => {
                let names: Vec<Vec<u8>> = (0..count).map(|_| field(&mut rng)).collect();
                let names: Vec<&[u8]> = names.iter().map(|name| &name[..]).collect();
                let answer = engine.hash_del(key, &names, now);
                assert_eq!(answer, model.hash_del(key, &names, now), "{context}");
                if answer.is_ok_and(|removed| removed > 0) {
                    watching.wrote(key, true);
                }
            }
            12 => {
                let names: Vec<Vec<u8>> = (0..count).map(|_| field(&mut rng)).collect();
                let names: Vec<&[u8]> = names.iter().map(|name| &name[..]).collect();
                assert_eq!(
                    get(&mut engine, key, &names, now),
                    get(&mut model, key, &names, now),
                    "{context}"
                );
                assert_eq!(
                    engine.hash_size(key, now),
                    model.hash_size(key, now),
                    "{context}"
                );
            }
            13 => {
                let value = value(&mut rng);
                let options = SetOptions {
                    expiry: [SetExpiry::Never, SetExpiry::Keep][rng.below(2) as usize],
                    ..SetOptions::new()
                };
                if rng.one_in(3) {
                    let answer = write(&mut engine, now, |engine| {
                        Ok(engine.set(key, &value, options, now)?)
                    });
                    match answer {
                        Ok(SetOutcome::Stored) => {
                            model.set(key, &value, options, now).unwrap();
                            watching.wrote(key, true);
                        }
                        _ => seen.refused += 1,
                    }
                }
            }
            14 => {
                if rng.one_in(3) {
                    let removed = engine.del(key, now);
                    assert_eq!(removed, model.del(key, now), "{context}");
                    if removed {
                        watching.wrote(key, true);
                    }
                }
            }
            15 => {
                let expiry = match rng.below(6) {
                    0..3 => SetExpiry::Never,
                    3..5 => SetExpiry::At(now + 20 + rng.below(100)),
                    _ => SetExpiry::At(now + rng.below(5)),
                };
                let answer = write(&mut engine, now, |engine| {
                    Ok(engine.set_expiry(key, expiry, now)?)
                });
                match answer {
                    Ok(answer) => {
                        assert_eq!(Ok(answer), model.set_expiry(key, expiry, now), "{context}");
                        if answer {
                            watching.wrote(key, false);
                        }
                    }
                    Err(_) => seen.refused += 1,
                }
            }
            16 => {
                engine.sweep([1, 30, 5_000][rng.below(3) as usize], now);
            }
            17 | 18 => {
                engine.clean([1, 64, 600, 100_000][rng.below(4) as usize], now);
            }
            _ => {
                now += rng.below(9);
                assert_eq!(
                    engine.key_type(key, now),
                    model.key_type(key, now),
                    "{context}"
                );
                assert_eq!(
                    engine.get_string(key, now),
                    model.get_string(key, now),
                    "{context}"
                );
                assert_eq!(engine.get(key, now), model.get(key, now), "{context}");
                assert_eq!(engine.expiry(key, now), model.expiry(key, now));
            }
        }
        let other = format!("key{}", rng.below(KEYS)).into_bytes();
        watching.check(&mut engine, &mut model, &other, now, seen, &context);
        let chunks = engine.split_hash_id(key, now);
        let chunks = chunks.map(|id| engine.collections.get(id).len());
        seen.max_chunks = seen.max_chunks.max(chunks.unwrap_or(1));
        seen.split += usize::from(!split && chunks.is_some());
        let key_type = engine.key_type(key, now);
        let packed_again = split && chunks.is_none();
        seen.packed_again += usize::from(packed_again && key_type == Some(KeyType::Hash));
        seen.sets_packed_again += usize::from(packed_again && key_type == Some(KeyType::Set));
        seen.lists_packed_again += usize::from(packed_again && key_type == Some(KeyType::List));
        let is_sorted = key_type == Some(KeyType::SortedSet);
        seen.sorted_sets_packed_again += usize::from(packed_again && is_sorted);
        let new = !split && chunks.is_some();
        seen.split_sets += usize::from(new && key_type == Some(KeyType::Set));
        seen.split_lists += usize::from(new && key_type == Some(KeyType::List));
        seen.split_sorted_sets += usize::from(new && is_sorted);
        if step % 29 == 0 {
            engine.check_invariants();
            assert_holds(&mut engine, &model.contents(now), now, &context);
        }
    }
    if let Some(snapshot) = taking {
        snapshot.finish(&mut engine, config_of(config), limits, "at the end");
    }
    for key in watching.keys.into_keys() {
        engine.unwatch(&key);
    }
    assert_eq!(engine.watched_keys(), 0);
    // Everything goes, and nothing stays behind.
    let keys: Vec<Vec<u8>> = model.contents(now).into_keys().collect();
    for key in keys {
        assert!(engine.del(&key, now));
    }
    // The first call ends the pass that is under way.
    for _ in 0..2 {
        engine.sweep(usize::MAX, now);
    }
    engine.clean_to_quiescence(1_000, now);
    engine.check_invariants();
    assert_eq!(engine.len(), 0, "seed {seed}");
    assert_eq!(engine.log_stats().live_bytes, 0, "seed {seed}");
    assert_eq!(
        (engine.dying_bytes(), engine.memory_usage().large),
        (0, engine.log.large_bytes())
    );
    assert_eq!(
        engine.memory_usage().collections,
        engine.collections.memory_bytes()
    );
    assert!(engine.memory_usage().collections < 1_000);
}

/// A snapshot is loaded without the limit it was taken under.
fn config_of(config: Config) -> Config {
    Config {
        max_segments: usize::MAX,
        ..config
    }
}

/// Runs a write as the server does: again after the cleaner has made room,
/// until it finds none.
pub(super) fn write<T>(
    engine: &mut Engine,
    now: u64,
    mut write: impl FnMut(&mut Engine) -> Result<T, CollectionError>,
) -> Result<T, CollectionError> {
    let mut tries = 0;
    loop {
        match write(engine) {
            Err(CollectionError::Store(StoreError::OutOfMemory)) => {
                engine.log.search_afresh();
                loop {
                    if !engine.room_pending(now) {
                        return Err(StoreError::OutOfMemory.into());
                    }
                    if engine.clean(256, now).made_room() {
                        break;
                    }
                }
                tries += 1;
                assert!(tries < 1_000, "making room does not come to an end");
            }
            result => return result,
        }
    }
}

/// How many times as many random runs as usual: `SCDB_MODEL_RUNS`, for a
/// longer search in release mode.
pub(super) fn more_runs() -> u64 {
    std::env::var("SCDB_MODEL_RUNS").map_or(1, |factor| factor.parse().unwrap())
}

#[test]
fn collections_behave_like_the_model() {
    let mut seen = Seen::default();
    let (seeds, ops) = if cfg!(miri) {
        (2, 80)
    } else {
        (72 * more_runs(), 4_000)
    };
    for seed in 0..seeds {
        let limits = if seed % 3 == 0 {
            Limits::default()
        } else {
            SMALL
        };
        // With few fields a hash is around the limits of its form all the
        // time, with many it gets large.
        let fields = [400, 60, 400, 24][seed as usize % 4];
        run(seed, TINY, limits, fields, ops, &mut seen);
    }
    if !cfg!(miri) {
        assert!(seen.snapshots > 200, "{seen:?}");
        assert!(seen.split > 400 && seen.packed_again > 40, "{seen:?}");
        assert!(
            seen.split_sets > 300 && seen.sets_packed_again > 20,
            "{seen:?}"
        );
        assert!(
            seen.split_lists > 100 && seen.split_sorted_sets > 300,
            "{seen:?}"
        );
        assert!(seen.sorted_sets_packed_again > 20, "{seen:?}");
        assert!(seen.max_chunks > 60, "{seen:?}");
        assert!(seen.watched_expired > 100, "{seen:?}");
        assert!(seen.watched_changes > 4_000, "{seen:?}");
        assert!(seen.watched_unchanged > 4_000, "{seen:?}");
    }
}

#[test]
#[cfg_attr(miri, ignore = "many operations")]
fn collections_behave_like_the_model_with_large_segments() {
    let mut seen = Seen::default();
    for seed in 10_000..10_000 + 4 * more_runs() {
        run(
            seed,
            Config::default(),
            Limits::default(),
            6_000,
            6_000,
            &mut seen,
        );
    }
    assert!(seen.max_chunks > 40 && seen.snapshots > 8, "{seen:?}");
}

/// Under a limit that is reached all the time: a write is refused as a
/// whole, removing fields never is.
#[test]
#[cfg_attr(miri, ignore = "many operations")]
fn collections_behave_like_the_model_when_memory_is_short() {
    let mut seen = Seen::default();
    for seed in 20_000..20_000 + 40 * more_runs() {
        let config = Config {
            max_segments: 6 + (seed % 5) as usize,
            ..TINY
        };
        run(seed, config, SMALL, 400, 4_000, &mut seen);
    }
    assert!(seen.refused > 400 && seen.split > 120, "{seen:?}");
}

#[test]
fn a_hash_changes_its_form_at_the_limits() {
    let mut engine = Engine::new();
    // 64 fields are packed, one more is not.
    for i in 0..64 {
        assert_eq!(hset(&mut engine, b"h", format!("{i}").as_bytes(), b"1"), 1);
    }
    assert_eq!(engine.split_hash_id(b"h", 0), None);
    hset(&mut engine, b"h", b"0", b"2");
    assert_eq!(engine.split_hash_id(b"h", 0), None);
    hset(&mut engine, b"h", b"64", b"1");
    assert_eq!(engine.chunks(b"h"), 2);
    engine.check_invariants();
    // Back at less than 3/8 of two chunks.
    for i in 0..18 {
        assert!(engine.split_hash_id(b"h", 0).is_some(), "{i}");
        let field = format!("{i}");
        assert_eq!(engine.hash_del(b"h", &[field.as_bytes()], 0), Ok(1));
    }
    assert_eq!(engine.split_hash_id(b"h", 0), None);
    assert_eq!(engine.hash_size(b"h", 0).unwrap().fields, 47);

    // By size: 1024 bytes of elements, tags included.
    hset(&mut engine, b"s", b"a", &[b'v'; 509]);
    hset(&mut engine, b"s", b"b", &[b'v'; 507]);
    let bytes = 2 + 3 + 509 + 2 + 3 + 507;
    assert_eq!(bytes, 1026);
    assert!(engine.split_hash_id(b"s", 0).is_some());
    hset(&mut engine, b"t", b"a", &[b'v'; 509]);
    hset(&mut engine, b"t", b"b", &[b'v'; 505]);
    assert_eq!(engine.split_hash_id(b"t", 0), None);
    // A single field stays packed whatever its size.
    hset(&mut engine, b"u", b"a", &[b'v'; 100_000]);
    assert_eq!(engine.split_hash_id(b"u", 0), None);
    engine.check_invariants();
}

#[test]
fn values_of_the_same_size_are_changed_in_place() {
    let n = if cfg!(miri) { 200 } else { 1_000 };
    let mut engine = Engine::new();
    for i in 0..n {
        hset(&mut engine, b"h", format!("field:{i}").as_bytes(), b"100");
        hset(
            &mut engine,
            b"p",
            format!("field:{}", i % 20).as_bytes(),
            b"100",
        );
    }
    let dead = engine.log_stats().dead_bytes;
    for i in 0..n {
        hset(&mut engine, b"h", format!("field:{i}").as_bytes(), b"127");
        hset(
            &mut engine,
            b"p",
            format!("field:{}", i % 20).as_bytes(),
            b"-9",
        );
    }
    assert_eq!(engine.log_stats().dead_bytes, dead);
    let size = engine.hash_size(b"h", 0).unwrap();
    assert_eq!((size.fields, size.value_bytes), (n, 3 * n));
    assert_eq!(engine.hash_size(b"p", 0).unwrap().value_bytes, 40);
    engine.check_invariants();
}

fn sadd(store: &mut impl SetStore, key: &[u8], member: &[u8]) -> usize {
    store.set_add(key, &[member], 0).unwrap()
}

#[test]
fn a_set_changes_its_form_at_the_limits() {
    let mut engine = Engine::new();
    for i in 0..64 {
        assert_eq!(sadd(&mut engine, b"s", format!("{i}").as_bytes()), 1);
    }
    assert_eq!(engine.split_hash_id(b"s", 0), None);
    assert_eq!(sadd(&mut engine, b"s", b"64"), 1);
    assert_eq!(engine.chunks(b"s"), 2);
    assert_eq!(engine.key_type(b"s", 0), Some(KeyType::Set));
    engine.check_invariants();
    // Back at less than 3/8 of two chunks.
    for i in 0..18 {
        assert!(engine.split_hash_id(b"s", 0).is_some(), "{i}");
        let member = format!("{i}");
        assert_eq!(engine.set_remove(b"s", &[member.as_bytes()], 0), Ok(1));
    }
    assert_eq!(engine.split_hash_id(b"s", 0), None);
    assert_eq!(engine.key_type(b"s", 0), Some(KeyType::Set));
    let size = engine.set_size(b"s", 0).unwrap();
    assert_eq!((size.members, size.bytes), (47, 2 * 47));

    // By size: 1024 bytes, tags and lengths included.
    for (key, second, split) in [(&b"t"[..], 509, false), (b"u", 510, true)] {
        sadd(&mut engine, key, &[b'a'; 509]);
        sadd(&mut engine, key, &vec![b'b'; second]);
        assert_eq!(engine.split_hash_id(key, 0).is_some(), split);
    }
    // A single member stays packed whatever its size.
    sadd(&mut engine, b"v", &[b'm'; 100_000]);
    assert_eq!(engine.split_hash_id(b"v", 0), None);
    engine.check_invariants();
    // The last member takes the key with it.
    assert_eq!(engine.set_remove(b"v", &[&[b'm'; 100_000]], 0), Ok(1));
    assert_eq!(engine.key_type(b"v", 0), None);
}

/// Adding members that are all there writes nothing: no garbage, no copy
/// for a snapshot, and no room is needed for it.
#[test]
fn adding_what_is_there_changes_nothing() {
    for count in [5, if cfg!(miri) { 120 } else { 500 }] {
        let mut engine = engine(TINY, SMALL);
        let names: Vec<Vec<u8>> = (0..count).map(|i| format!("m{i}").into_bytes()).collect();
        let names: Vec<&[u8]> = names.iter().map(|name| &name[..]).collect();
        assert_eq!(engine.set_add(b"s", &names, 0), Ok(count));
        let before = engine.log_stats();
        engine.snapshot_begin(0);
        for some in [&names[..1], &names[1..4], &names[..]] {
            assert_eq!(engine.set_add(b"s", some, 0), Ok(0));
        }
        assert_eq!(engine.snapshot_copied(), 0);
        let after = engine.log_stats();
        assert_eq!(after.dead_bytes, before.dead_bytes);
        assert_eq!(after.live_bytes, before.live_bytes);
        // One that is new among them is added.
        let mut more = names.clone();
        more.push(b"new");
        assert_eq!(engine.set_add(b"s", &more, 0), Ok(1));
        assert!(engine.snapshot_copied() > 0);
        engine.snapshot_end();
        assert_eq!(engine.set_has(b"s", b"new", 0), Ok(true));
        assert_eq!(engine.set_has(b"s", b"newer", 0), Ok(false));
        engine.check_invariants();
    }
}

#[test]
fn many_members_at_once() {
    let n = if cfg!(miri) { 200 } else { 50_000 };
    let names: Vec<Vec<u8>> = (0..n).map(|i| format!("m{i}").into_bytes()).collect();
    let names: Vec<&[u8]> = names.iter().map(|name| &name[..]).collect();
    let mut engine = Engine::new();
    assert_eq!(engine.set_add(b"new", &names, 0), Ok(n));
    assert_eq!(engine.set_add(b"split", &names[..100], 0), Ok(100));
    assert_eq!(engine.set_add(b"split", &names, 0), Ok(n - 100));
    for key in [&b"new"[..], b"split"] {
        let id = engine.split_hash_id(key, 0).unwrap();
        let collection = engine.collections.get(id);
        let shape = engine
            .collections
            .limits
            .shape(&collection.totals, collection.len());
        assert_eq!(shape, Shape::Fits);
    }
    let chunks = engine.chunks(b"new");
    engine.watch(b"new");
    let number = engine.watched_number(b"new", 0);
    assert_eq!(engine.set_add(b"new", &names, 0), Ok(0));
    assert_eq!(engine.chunks(b"new"), chunks);
    assert_eq!(engine.watched_number(b"new", 0), number);
    // The same member over and over does not leave chunks for each time.
    let mut long = names[..100].to_vec();
    long.extend((0..n).map(|_| &b"same"[..]));
    assert_eq!(engine.set_add(b"same", &long, 0), Ok(101));
    assert!(engine.chunks(b"same") <= 4);
    engine.check_invariants();
    assert_eq!(engine.set_remove(b"new", &names, 0), Ok(n));
    assert_eq!(engine.key_type(b"new", 0), None);
    engine.check_invariants();
}

/// Each type has its own operations, and the others refuse the key.
#[test]
fn a_collection_of_another_kind_is_refused() {
    let mut engine = Engine::new();
    for count in [3, if cfg!(miri) { 120 } else { 300 }] {
        for i in 0..count {
            let name = format!("{i}");
            hset(&mut engine, b"h", name.as_bytes(), b"v");
            sadd(&mut engine, b"s", name.as_bytes());
        }
        let wrong = Err(CollectionError::WrongType);
        assert_eq!(engine.hash_set(b"s", &[(b"1", b"v")], false, 0), wrong);
        assert_eq!(engine.set_add(b"h", &[b"1"], 0), wrong);
        assert_eq!(engine.hash_set(b"s", &[], false, 0), wrong);
        assert_eq!(engine.set_add(b"h", &[], 0), wrong);
        assert_eq!(engine.hash_del(b"s", &[b"1"], 0), Err(WrongType));
        assert_eq!(engine.set_remove(b"h", &[b"1"], 0), Err(WrongType));
        assert_eq!(get(&mut engine, b"s", &[b"1"], 0), Err(WrongType));
        assert_eq!(engine.set_has(b"h", b"1", 0), Err(WrongType));
        assert_eq!(engine.hash_size(b"s", 0), Err(WrongType));
        assert_eq!(engine.set_size(b"h", 0), Err(WrongType));
        assert_eq!(all(&mut engine, b"s", 0), Err(WrongType));
        assert_eq!(members(&mut engine, b"h", 0), Err(WrongType));
        assert_eq!(engine.get_string(b"s", 0), Err(WrongType));
        assert_eq!(engine.hash_set_need(b"s", &[(b"1", b"v")], 0), 0);
        assert_eq!(engine.set_add_need(b"h", &[b"1"], 0), 0);
        assert_eq!(all(&mut engine, b"h", 0).unwrap().len(), count);
        assert_eq!(members(&mut engine, b"s", 0).unwrap().len(), count);
    }
    engine.check_invariants();
}

/// One command with many fields: the work is that of one pass over them,
/// and the hash has the form it would have had field by field.
#[test]
fn many_fields_at_once() {
    let n = if cfg!(miri) { 200 } else { 50_000 };
    let names: Vec<Vec<u8>> = (0..n).map(|i| format!("f{i}").into_bytes()).collect();
    let pairs: Vec<(&[u8], &[u8])> = names
        .iter()
        .map(|name| (&name[..], &b"value"[..]))
        .collect();
    let mut engine = Engine::new();
    assert_eq!(engine.hash_set(b"new", &pairs, false, 0), Ok(n));
    hset(&mut engine, b"packed", b"x", b"y");
    assert_eq!(engine.hash_set(b"packed", &pairs, false, 0), Ok(n));
    let few: Vec<_> = pairs[..100].to_vec();
    assert_eq!(engine.hash_set(b"split", &few, false, 0), Ok(100));
    assert_eq!(engine.hash_set(b"split", &pairs, false, 0), Ok(n - 100));
    engine.check_invariants();
    for key in [&b"new"[..], b"packed", b"split"] {
        let id = engine.split_hash_id(key, 0).unwrap();
        let collection = engine.collections.get(id);
        let shape = engine
            .collections
            .limits
            .shape(&collection.totals, collection.len());
        assert_eq!(shape, Shape::Fits);
    }
    // The same field over and over does not leave chunks for each time.
    let same: Vec<(&[u8], &[u8])> = (0..n).map(|_| (&b"same"[..], &b"value"[..])).collect();
    let mut long = few.clone();
    long.extend(&same);
    assert_eq!(engine.hash_set(b"same", &long, false, 0), Ok(101));
    assert!(engine.chunks(b"same") <= 4);
    assert_eq!(engine.hash_set(b"split", &same, false, 0), Ok(1));
    engine.check_invariants();
    // All of them once more, with values of another length: no more chunks.
    let chunks = engine.chunks(b"new");
    let again: Vec<(&[u8], &[u8])> = names
        .iter()
        .map(|name| (&name[..], &b"values"[..]))
        .collect();
    assert_eq!(engine.hash_set(b"new", &again, false, 0), Ok(0));
    assert!(engine.chunks(b"new") <= chunks + chunks / 8);
    engine.check_invariants();
    // All of them removed at once.
    let fields: Vec<&[u8]> = pairs.iter().map(|(field, _)| *field).collect();
    assert_eq!(engine.hash_del(b"new", &fields, 0), Ok(n));
    assert_eq!(engine.key_type(b"new", 0), None);
    assert_eq!(engine.hash_del(b"packed", &fields, 0), Ok(n));
    assert_eq!(engine.split_hash_id(b"packed", 0), None);
    engine.check_invariants();
}

/// The ways to write to a large hash or set differ in what they touch. Who
/// watches the key learns of each, and of none that leaves it as it was.
#[test]
fn every_change_of_a_large_collection_is_noted() {
    fn step(
        engine: &mut Engine,
        key: &[u8],
        changes: bool,
        what: &str,
        command: impl FnOnce(&mut Engine),
    ) {
        let before = engine.watched_number(key, 0);
        command(engine);
        let changed = engine.watched_number(key, 0) != before;
        assert_eq!(changed, changes, "{}: {what}", key.escape_ascii());
    }
    let names: Vec<Vec<u8>> = (0..300).map(|i| format!("f{i}").into_bytes()).collect();
    let pairs: Vec<(&[u8], &[u8])> = names.iter().map(|name| (&name[..], &b"v"[..])).collect();
    let members: Vec<&[u8]> = names.iter().map(|name| &name[..]).collect();
    for snapshot in [false, true] {
        let mut engine = engine(TINY, SMALL);
        engine.hash_set(b"h", &pairs[..40], false, 0).unwrap();
        engine.set_add(b"s", &members[..40], 0).unwrap();
        engine.watch(b"h");
        engine.watch(b"s");
        if snapshot {
            engine.snapshot_begin(0);
        }
        type Write<'a> = (&'a str, bool, &'a [(&'a [u8], &'a [u8])], bool);
        let writes: [Write<'_>; 7] = [
            ("the same length, in place", true, &[(b"f3", b"w")], false),
            ("another length", true, &[(b"f3", b"longer")], false),
            ("a new field", true, &[(b"new", b"v")], true),
            ("one that is there", false, &[(b"new", b"w")], true),
            ("some that are there", true, &pairs[..30], false),
            ("so many that the chunks get more", true, &pairs, false),
            ("nothing", false, &[], false),
        ];
        for (what, changes, pairs, only_new) in writes {
            step(&mut engine, b"h", changes, what, |engine| {
                engine.hash_set(b"h", pairs, only_new, 0).unwrap();
            });
        }
        let adds: [(&str, bool, &[&[u8]]); 5] = [
            ("a new member", true, &[b"new"]),
            ("one that is there", false, &[b"new"]),
            ("some that are there", false, &members[..30]),
            ("so many that the chunks get more", true, &members),
            ("very many that are there", false, &members),
        ];
        for (what, changes, members) in adds {
            step(&mut engine, b"s", changes, what, |engine| {
                engine.set_add(b"s", members, 0).unwrap();
            });
        }
        // Until the chunks are fewer, the collection is packed, and gone.
        let parts = [1, 30, 250, 290, 300];
        for (from, to) in std::iter::once(0).chain(parts).zip(parts) {
            let what = format!("{from} to {to} are removed");
            for key in [b"h", b"s"] {
                let (fields, kind) = (&members[from..to], key == b"s");
                for changes in [true, false] {
                    step(&mut engine, key, changes, &what, |engine| {
                        let removed = match kind {
                            true => engine.set_remove(key, fields, 0),
                            false => engine.hash_del(key, fields, 0),
                        };
                        assert_eq!(removed, Ok(if changes { to - from } else { 0 }));
                    });
                }
            }
            engine.check_invariants();
        }
        for key in [b"h", b"s"] {
            step(&mut engine, key, true, "the last one", |engine| {
                let last = [&b"new"[..]];
                let gone = match key {
                    b"s" => engine.set_remove(key, &last, 0),
                    _ => engine.hash_del(key, &last, 0),
                };
                assert_eq!(gone, Ok(1));
            });
        }
        assert_eq!(engine.len(), 0);
        if snapshot {
            engine.snapshot_end();
        }
    }
}

/// A command that does not fit is refused before anything of it is stored,
/// for a new hash, a packed one and a split one, and it leaves no garbage.
#[test]
fn a_refused_write_changes_nothing() {
    let config = Config {
        max_segments: 8,
        ..TINY
    };
    let names: Vec<Vec<u8>> = (0..600).map(|i| format!("g{i}").into_bytes()).collect();
    let too_many: Vec<(&[u8], &[u8])> = names
        .iter()
        .map(|name| (&name[..], &[b'v'; 40][..]))
        .collect();
    for before in [0usize, 5, 60] {
        let mut engine = engine(config, SMALL);
        let mut model = HashMapStore::new();
        for i in 0..before {
            let field = format!("f{i}");
            hset(&mut engine, b"h", field.as_bytes(), b"old");
            hset(&mut model, b"h", field.as_bytes(), b"old");
        }
        let live = engine.log_stats().live_bytes;
        for _ in 0..if cfg!(miri) { 1 } else { 3 } {
            let answer = write(&mut engine, 0, |engine| {
                engine.hash_set(b"h", &too_many, false, 0)
            });
            assert_eq!(answer, Err(StoreError::OutOfMemory.into()));
            assert_holds(&mut engine, &model.contents(0), 0, "refused");
            assert_eq!(engine.len(), usize::from(before > 0));
            engine.check_invariants();
        }
        if before < 60 {
            // (A split hash may have been given more chunks.)
            engine.clean_to_quiescence(1_000, 0);
            assert_eq!(engine.log_stats().live_bytes, live);
        }
        // Less than that still fits.
        let some = &too_many[..100];
        let answer = write(&mut engine, 0, |engine| {
            engine.hash_set(b"h", some, false, 0)
        });
        assert_eq!(answer, Ok(100));
        engine.check_invariants();
    }
}

/// What [`Engine::hash_set_need`] is for: writes accepted together because
/// their needs are free are all stored, whatever the hashes look like and
/// however full the log is, and take no more than that.
#[test]
fn writes_whose_need_is_free_are_stored() {
    /// One key in four each, named `key:0` to `key:3`.
    fn is_set(key: &[u8]) -> bool {
        key.ends_with(b"1")
    }
    fn is_list(key: &[u8]) -> bool {
        key.ends_with(b"2")
    }
    /// The end of the list that a write with these values is for.
    fn end_of(values: &[&[u8]]) -> End {
        match values[0].len() % 2 {
            0 => End::Front,
            _ => End::Back,
        }
    }
    let (mut accepted, mut refused, mut grown, mut tight) = (0, 0, 0, 0);
    let seeds = if cfg!(miri) { 2 } else { 24 * more_runs() };
    for seed in 0..seeds {
        let mut rng = Rng(seed);
        let config = Config {
            max_segments: 12 + 4 * (seed % 4) as usize,
            ..TINY
        };
        let limits = if seed % 3 == 0 {
            Limits::default()
        } else {
            SMALL
        };
        let mut engine = engine(config, limits);
        let mut model = HashMapStore::new();
        let fields = [6, 40, 200, 1_000][rng.below(4) as usize];
        for round in 0..if cfg!(miri) { 12 } else { 300 } {
            let context = format!("seed {seed}, round {round}");
            // A batch of writes, accepted against what is free now.
            let free = engine.free_bytes();
            let mut left = free;
            let mut needs: HashMap<Vec<u8>, usize> = HashMap::new();
            let mut batch = Vec::new();
            for _ in 0..1 + rng.below(4) {
                let key = format!("key:{}", rng.below(4)).into_bytes();
                let count = [1, 1, 1, 3, 12, 60][rng.below(6) as usize];
                let pairs: Vec<(Vec<u8>, Vec<u8>)> = (0..count)
                    .map(|_| {
                        let field = format!("f{}", rng.below(fields)).into_bytes();
                        let len = match rng.below(40) {
                            0 => 300 + rng.below(1_500),
                            1..10 => 0,
                            _ => rng.below(30),
                        };
                        (field, vec![b'a' + rng.below(26) as u8; len as usize])
                    })
                    .collect();
                let borrowed: Vec<(&[u8], &[u8])> =
                    pairs.iter().map(|(f, v)| (&f[..], &v[..])).collect();
                let values: Vec<&[u8]> = borrowed.iter().map(|(_, value)| *value).collect();
                let own = if is_list(&key) {
                    engine.list_push_need(&key, end_of(&values), &values, 0)
                } else if is_set(&key) {
                    let members: Vec<&[u8]> = borrowed.iter().map(|(field, _)| *field).collect();
                    engine.set_add_need(&key, &members, 0)
                } else {
                    engine.hash_set_need(&key, &borrowed, 0)
                };
                let earlier = needs.entry(key.clone()).or_default();
                if own + *earlier <= left {
                    left -= own + *earlier;
                    *earlier += own;
                    batch.push((key, pairs));
                    accepted += 1;
                } else {
                    refused += 1;
                }
            }
            for (key, pairs) in &batch {
                let pairs: Vec<(&[u8], &[u8])> =
                    pairs.iter().map(|(f, v)| (&f[..], &v[..])).collect();
                let members: Vec<&[u8]> = pairs.iter().map(|(field, _)| *field).collect();
                let values: Vec<&[u8]> = pairs.iter().map(|(_, value)| *value).collect();
                let answer = write(&mut engine, 0, |engine| match key {
                    key if is_list(key) => engine.list_push(key, end_of(&values), &values, 0),
                    key if is_set(key) => engine.set_add(key, &members, 0),
                    key => engine.hash_set(key, &pairs, false, 0),
                });
                let expected = match key {
                    key if is_list(key) => model.list_push(key, end_of(&values), &values, 0),
                    key if is_set(key) => model.set_add(key, &members, 0),
                    key => model.hash_set(key, &pairs, false, 0),
                };
                assert_eq!(answer, expected, "{context}");
            }
            engine.check_invariants();
            // Chunks given up are released by the cleaner.
            engine.clean_to_quiescence(1_000, 0);
            let taken = free.saturating_sub(engine.free_bytes());
            assert!(
                taken <= free - left,
                "{context}: {taken} of {}",
                free - left
            );
            grown += usize::from(taken > 0);
            tight += usize::from(taken > 0 && 3 * taken > free - left);

            // Now and then something goes, so that there is garbage.
            if rng.one_in(3) {
                let key = format!("key:{}", rng.below(4)).into_bytes();
                let names: Vec<Vec<u8>> = (0..rng.below(fields / 2 + 1))
                    .map(|_| format!("f{}", rng.below(fields)).into_bytes())
                    .collect();
                let names: Vec<&[u8]> = names.iter().map(|name| &name[..]).collect();
                if rng.one_in(8) {
                    assert_eq!(engine.del(&key, 0), model.del(&key, 0));
                } else if is_list(&key) {
                    let (end, count) = (end_of(&[&key[..names.len() % 2]]), names.len());
                    assert_eq!(
                        pop(&mut engine, &key, end, count, 0),
                        pop(&mut model, &key, end, count, 0)
                    );
                } else if is_set(&key) {
                    assert_eq!(
                        engine.set_remove(&key, &names, 0),
                        model.set_remove(&key, &names, 0)
                    );
                } else {
                    assert_eq!(
                        engine.hash_del(&key, &names, 0),
                        model.hash_del(&key, &names, 0)
                    );
                }
            }
        }
        assert_holds(&mut engine, &model.contents(0), 0, "the end");
    }
    println!("{accepted} accepted, {refused} refused, {grown} grown, {tight} tight");
    if !cfg!(miri) {
        assert!(accepted > 10_000 && refused > 200 && tight > 100);
    }
}

/// [`Engine::hash_changes_need`] and the same for the other types: before
/// each of many changes of one collection that are made one after the
/// other, what the ones before it have taken and what it needs itself are no
/// more than was said for all of them.
#[test]
fn many_changes_of_a_collection_take_no_more_than_their_need() {
    /// A set has members without a value, which differ in length instead; a
    /// list has the values. In a sorted set the value is the score, behind a
    /// `?` if it is not known yet when the need is asked for.
    enum Change {
        Set(Vec<(Vec<u8>, Vec<u8>)>),
        Remove(Vec<Vec<u8>>),
        Expiry(SetExpiry),
        Del,
    }
    /// The end of the list that this change is for.
    fn end_of(values: &[&[u8]]) -> End {
        match values[0].len() % 2 {
            0 => End::Front,
            _ => End::Back,
        }
    }
    fn scored<'a>(pairs: &[(&'a [u8], &[u8])], all: bool) -> Vec<(&'a [u8], Option<f64>)> {
        let score = |value: &[u8]| {
            let text = std::str::from_utf8(value).unwrap();
            let known = all || !text.starts_with('?');
            known.then(|| text.trim_start_matches('?').parse().unwrap())
        };
        pairs.iter().map(|(m, value)| (*m, score(value))).collect()
    }
    let (mut most, mut changes_made) = ([0.0f64; 4], 0);
    let seeds = if cfg!(miri) { 2 } else { 48 * more_runs() };
    for seed in 0..seeds {
        let mut rng = Rng(seed);
        let limits = if seed % 3 == 0 {
            Limits::default()
        } else {
            SMALL
        };
        let config = Config {
            max_segments: 4_000,
            ..TINY
        };
        let mut engine = engine(config, limits);
        let fields = [6, 40, 200, 1_000][rng.below(4) as usize];
        for round in 0..if cfg!(miri) { 4 } else { 60 } {
            let kind = rng.below(4) as usize;
            let (is_set, is_list, is_sorted) = (kind == 1, kind == 2, kind == 3);
            let kinds = ["hash", "set", "list", "sorted"];
            let key = format!("{}:{}", kinds[kind], rng.below(3));
            let key = key.into_bytes();
            let longest = [1, 12, 30, 2_000][rng.below(4) as usize];
            let count = [3, 30, 200][rng.below(3) as usize];
            let removes = rng.one_in(2);
            let name = |n: u64| {
                let padding = if is_set || is_sorted {
                    n * 7 % longest
                } else {
                    0
                };
                format!("f{n}{}", "m".repeat(padding as usize)).into_bytes()
            };
            let changes: Vec<Change> = (0..1 + rng.below(count))
                .map(|_| match rng.below(40) {
                    0 => Change::Del,
                    1..4 => Change::Expiry(SetExpiry::At(1_000)),
                    4..7 => Change::Expiry(SetExpiry::Never),
                    7..12 if removes => Change::Remove(
                        (0..1 + rng.below(fields))
                            .map(|_| name(rng.below(fields)))
                            .collect(),
                    ),
                    _ => Change::Set(
                        (0..[1, 1, 1, 3, 12, 60][rng.below(6) as usize])
                            .map(|_| {
                                let field = name(rng.below(fields));
                                if is_sorted {
                                    let unknown = if rng.one_in(3) { "?" } else { "" };
                                    let score = format!("{unknown}{}", rng.below(1_000));
                                    return (field, score.into_bytes());
                                }
                                let length = if is_set { 0 } else { rng.below(longest) };
                                (field, vec![b'v'; length as usize])
                            })
                            .collect(),
                    ),
                })
                .collect();
            let all: Vec<(&[u8], &[u8])> = changes
                .iter()
                .flat_map(|change| match change {
                    Change::Set(pairs) => &pairs[..],
                    _ => &[],
                })
                .map(|(field, value)| (&field[..], &value[..]))
                .collect();
            let members: Vec<&[u8]> = all.iter().map(|pair| pair.0).collect();
            let values: Vec<&[u8]> = all.iter().map(|pair| pair.1).collect();
            let need = if is_sorted {
                engine.sorted_changes_need(&key, &scored(&all, false), 0)
            } else if is_list {
                engine.list_changes_need(&key, &values, 0)
            } else if is_set {
                engine.set_changes_need(&key, &members, 0)
            } else {
                engine.hash_changes_need(&key, &all, 0)
            };
            let free = engine.free_bytes();
            let mut removed = false;
            for (nth, change) in changes.iter().enumerate() {
                // As a write does that finds the log full.
                engine.clean_to_quiescence(10_000, 0);
                let taken = free.saturating_sub(engine.free_bytes());
                let own = match change {
                    Change::Set(pairs) if is_sorted => {
                        let pairs: Vec<(&[u8], &[u8])> =
                            pairs.iter().map(|(m, s)| (&m[..], &s[..])).collect();
                        let unknown = scored(&pairs, false);
                        let own = engine.sorted_add_need(&key, &unknown, 0);
                        let pairs: Vec<(&[u8], f64)> = scored(&pairs, true)
                            .iter()
                            .map(|(member, score)| (*member, score.unwrap()))
                            .collect();
                        let rule = SortedAddRule::default();
                        engine.sorted_add(&key, &pairs, rule, 0).unwrap();
                        own
                    }
                    Change::Set(pairs) if is_list => {
                        let values: Vec<&[u8]> = pairs.iter().map(|pair| &pair.1[..]).collect();
                        let end = end_of(&values);
                        let own = engine.list_push_need(&key, end, &values, 0);
                        engine.list_push(&key, end, &values, 0).unwrap();
                        own
                    }
                    Change::Set(pairs) if is_set => {
                        let members: Vec<&[u8]> = pairs.iter().map(|pair| &pair.0[..]).collect();
                        let own = engine.set_add_need(&key, &members, 0);
                        engine.set_add(&key, &members, 0).unwrap();
                        own
                    }
                    Change::Set(pairs) => {
                        let pairs: Vec<(&[u8], &[u8])> =
                            pairs.iter().map(|(f, v)| (&f[..], &v[..])).collect();
                        let own = engine.hash_set_need(&key, &pairs, 0);
                        engine.hash_set(&key, &pairs, false, 0).unwrap();
                        own
                    }
                    Change::Remove(names) => {
                        let names: Vec<&[u8]> = names.iter().map(|name| &name[..]).collect();
                        if is_list {
                            pop(&mut engine, &key, end_of(&names), names.len(), 0).unwrap();
                        } else if is_sorted {
                            engine.sorted_remove(&key, &names, 0).unwrap();
                        } else if is_set {
                            engine.set_remove(&key, &names, 0).unwrap();
                        } else {
                            engine.hash_del(&key, &names, 0).unwrap();
                        }
                        // (Lists have no such case.)
                        removed = !is_list;
                        0
                    }
                    Change::Expiry(expiry) => {
                        let own = engine.set_expiry_need(&key, *expiry, 0);
                        engine.set_expiry(&key, *expiry, 0).unwrap();
                        own
                    }
                    Change::Del => {
                        engine.del(&key, 0);
                        0
                    }
                };
                // A deadline for a collection that no write here has made larger
                // is not in the need of the writes.
                if !all.is_empty() {
                    // Chunks put together are not foreseen.
                    let own = if removed { 0 } else { own };
                    assert!(
                        taken + own <= need,
                        "seed {seed}, round {round}, change {nth}: {taken} + {own} of {need}"
                    );
                    let most = &mut most[kind];
                    *most = most.max((taken + own) as f64 / need as f64);
                }
                changes_made += 1;
            }
            engine.check_invariants();
        }
    }
    println!("{changes_made} changes, at most {most:.2?} of the need");
    if !cfg!(miri) {
        assert!(changes_made > 10_000 && most.iter().all(|&most| most > 0.4));
    }
}

/// With the log full to the last byte and nothing to clean, fields can
/// still be removed, until nothing is left.
#[test]
fn removing_fields_needs_no_memory() {
    for fields in [6, if cfg!(miri) { 80 } else { 300 }] {
        let config = Config {
            max_segments: if cfg!(miri) { 5 } else { 8 },
            ..TINY
        };
        let mut engine = engine(config, SMALL);
        for i in 0..fields {
            hset(&mut engine, b"h", format!("f{i}").as_bytes(), b"0123456789");
        }
        let mut next = 0u32;
        loop {
            let key = next.to_le_bytes();
            let answer = write(&mut engine, 0, |engine| {
                Ok(engine.set(&key, b"filler", SetOptions::new(), 0)?)
            });
            if answer.is_err() {
                break;
            }
            next += 1;
        }
        for i in 0..fields {
            let field = format!("f{i}");
            assert_eq!(engine.hash_del(b"h", &[field.as_bytes()], 0), Ok(1), "{i}");
            assert_eq!(engine.hash_size(b"h", 0).unwrap().fields, fields - i - 1);
            // Looks at every item there is.
            if !cfg!(miri) || i % 20 == 0 || i + 1 == fields {
                engine.check_invariants();
            }
        }
        assert_eq!(engine.key_type(b"h", 0), None);
    }
}

/// A client cannot bring its fields into one chunk by choosing them: the
/// hash that decides is keyed. Fields that all collide under a hash without
/// a key (here the one of the index) spread like any others.
#[test]
#[cfg_attr(miri, ignore = "looks for collisions")]
fn chosen_fields_do_not_share_a_chunk() {
    let mut engine = Engine::new();
    let mut fields = Vec::new();
    let mut i = 0u64;
    while fields.len() < 4_000 {
        let field = format!("{i:x}-").into_bytes();
        if crate::engine::hash_key(&field).is_multiple_of(256) {
            fields.push(field);
        }
        i += 1;
    }
    for field in &fields {
        hset(&mut engine, b"h", field, b"0123456789");
    }
    let id = engine.split_hash_id(b"h", 0).unwrap();
    let collection = engine.collections.get(id);
    assert!(collection.len() > 60);
    let longest = (0..collection.len())
        .map(|chunk| {
            let item = Item::parse(engine.log.bytes(collection.chunk(chunk).unwrap()));
            element::entries(item.value(), Kind::Hash).count()
        })
        .max()
        .unwrap();
    // A chunk not divided yet has up to twice the average, about 48.
    assert!(longest < 200, "{longest} fields in one chunk");
}

/// If fields do collide, all of them are in one chunk, however many chunks
/// there are. Everything stays correct and the steps stay bounded; what it
/// costs is that a change writes all of them anew.
#[test]
fn fields_that_collide_share_a_chunk() {
    let n = if cfg!(miri) { 80 } else { 2_000 };
    let mut engine = engine(Config::default(), Limits::default());
    engine.collections.collide(0x5555_5555_5555_5555);
    let mut model = HashMapStore::new();
    for i in 0..n {
        let field = format!("field-{i}");
        let before = engine.chunks(b"h");
        assert_eq!(hset(&mut engine, b"h", field.as_bytes(), b"value"), 1);
        assert!(engine.chunks(b"h") <= before + 2);
        hset(&mut model, b"h", field.as_bytes(), b"value");
    }
    engine.check_invariants();
    assert_holds(&mut engine, &model.contents(0), 0, "collisions");
    // Over the largest item of the log it is a block of its own, which the
    // cleaner never has to copy.
    if !cfg!(miri) {
        assert!(engine.memory_usage().large > n * 12);
    }
    for i in 0..n {
        let field = format!("field-{i}");
        let before = engine.chunks(b"h");
        assert_eq!(engine.hash_del(b"h", &[field.as_bytes()], 0), Ok(1));
        assert!(engine.chunks(b"h") + 2 >= before);
    }
    engine.check_invariants();
    assert_eq!(engine.len(), 0);
}

/// Removing a large hash is done at once; its items are released by the
/// cleaner, a bounded number per step.
#[test]
fn a_removed_hash_is_released_in_steps() {
    let n = if cfg!(miri) { 200 } else { 20_000 };
    for how in 0..3 {
        let mut engine = Engine::new();
        for i in 0..n {
            hset(
                &mut engine,
                b"h",
                format!("field-{i}").as_bytes(),
                b"0123456789",
            );
        }
        let chunks = engine.chunks(b"h");
        let live = engine.log_stats().live_bytes;
        match how {
            0 => assert!(engine.del(b"h", 0)),
            1 => {
                engine.set(b"h", b"v", SetOptions::new(), 0).unwrap();
            }
            _ => {
                engine.set_expiry(b"h", SetExpiry::At(5), 0).unwrap();
                assert_eq!(engine.key_type(b"h", 6), None);
            }
        }
        assert!(engine.dying_bytes() > 0 && engine.clean_pending());
        assert!(engine.log_stats().live_bytes + 100 > live);
        engine.check_invariants();
        let mut steps = 0;
        while engine.dying_bytes() > 0 {
            let before = engine.log_stats().live_bytes;
            engine.clean(1_024, 6);
            // 16 entries' worth of budget.
            assert!(before - engine.log_stats().live_bytes < 16 * 5_000);
            steps += 1;
        }
        assert!(steps >= chunks / 16, "{steps} steps for {chunks} chunks");
        engine.clean(1_024, 6);
        engine.check_invariants();
        assert!(engine.log_stats().live_bytes < 100);
    }
}

/// The record of a hash and the table of its chunks are small next to the
/// chunks, and a small hash has neither.
#[test]
#[cfg_attr(miri, ignore = "many fields")]
fn the_memory_outside_the_log_is_small() {
    let mut engine = Engine::new();
    for i in 0..1_000 {
        hset(&mut engine, format!("h{i}").as_bytes(), b"f", b"v");
    }
    assert_eq!(engine.memory_usage().collections, 0);
    for i in 0..100_000 {
        hset(
            &mut engine,
            b"h",
            format!("field-{i}").as_bytes(),
            b"0123456789",
        );
    }
    let outside = engine.memory_usage().collections;
    let id = engine.split_hash_id(b"h", 0).unwrap();
    let stored = engine.collections.get(id).stored;
    assert!(outside * 60 < stored, "{outside} bytes next to {stored}");
}

#[test]
fn a_reader_stops_when_it_is_told_to() {
    for n in [10, if cfg!(miri) { 150 } else { 500 }] {
        let mut engine = Engine::new();
        for i in 0..n {
            hset(&mut engine, b"h", format!("{i}").as_bytes(), b"v");
        }
        let mut left = 7;
        engine
            .hash_each(b"h", 0, &mut |_, _| {
                left -= 1;
                if left == 0 {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            })
            .unwrap();
        assert_eq!(left, 0);
        let mut calls = 0;
        engine
            .hash_get(b"h", &[b"1", b"2", b"3"], 0, &mut |_| {
                calls += 1;
                ControlFlow::Break(())
            })
            .unwrap();
        assert_eq!(calls, 1);
    }
}

#[test]
fn a_hash_that_is_not_complete_is_noticed() {
    let mut engine = Engine::new();
    let n = if cfg!(miri) { 300 } else { 500 };
    for i in 0..n {
        hset(&mut engine, b"h", format!("{i}").as_bytes(), b"v");
    }
    engine.snapshot_begin(0);
    while engine.snapshot_step(64) != SnapshotProgress::Complete {}
    let mut stream = Vec::new();
    engine.snapshot_swap_buffer(&mut stream);
    let entries: Vec<_> = snapshot::entries(&stream).map(Result::unwrap).collect();
    assert!(entries.len() > 3);
    let load = |entries: &[snapshot::Entry<'_>]| -> Result<usize, LoadError> {
        let mut engine = Engine::new();
        for entry in entries {
            engine.load(*entry, 0).unwrap();
        }
        engine.load_end()?;
        engine.check_invariants();
        Ok(engine.hash_size(b"h", 0).unwrap().fields)
    };
    assert_eq!(load(&entries), Ok(n));
    for missing in (1..entries.len()).step_by(if cfg!(miri) { 4 } else { 1 }) {
        let mut some = entries.clone();
        some.remove(missing);
        assert_eq!(load(&some), Err(LoadError::Inconsistent));
    }
    // Without the record of the key, as if it had expired: nothing.
    assert_eq!(load(&entries[1..]), Ok(0));
}
