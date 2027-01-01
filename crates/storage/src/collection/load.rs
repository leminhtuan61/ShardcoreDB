//! Loading collections, and everything else, from a snapshot.
//!
//! A split collection comes as the record of its key and then in parts, one per
//! chunk it had, anywhere behind that record. The record says how many there
//! are and, for a hash or a set, what the hash of the fields is keyed with, so
//! each part becomes the chunk it was: loading writes every chunk once, and
//! takes no more room than the collection had.
//!
//! A file can be damaged or made up. What it says about the layout is checked,
//! since a field in the wrong chunk would not be found, and no memory is taken
//! for what has not been read.

use super::field_key::FieldKey;
use super::hash::{chunk_item, totals_of};
use super::order::{FIRST_LEAF, Leaf};
use super::sorted::{Place, places};
use super::table::{CHUNK_KEY_LEN, Totals, chunk_of};
use super::{End, Kind, element, split_id};
use crate::engine::{Engine, hash_key};
use crate::item::{Item, item_size};
use crate::log::ItemRef;
use crate::snapshot::Entry;
use crate::{Demand, Room, SetCondition, SetExpiry, SetOptions, ShardStore, StoreError};

/// Why an entry of a snapshot could not be loaded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoadError {
    /// The store cannot take it.
    Store(StoreError),
    /// A collection is not what the record of its key says: it lacks parts or
    /// entries or has too many, or holds a field twice or where it does not
    /// belong.
    Inconsistent,
}

impl From<StoreError> for LoadError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl std::fmt::Display for LoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Store(error) => error.fmt(f),
            Self::Inconsistent => {
                write!(f, "a collection is not what the record of its key says")
            }
        }
    }
}

impl std::error::Error for LoadError {}

/// Whether `elements` are encoded in the one way in which the engine writes them
/// and looks for them, and no field or member is there twice.
fn entries_are_sound(elements: &[u8], kind: Kind) -> bool {
    let mut fields = Vec::new();
    for entry in element::entries(elements, kind) {
        let value = entry.value(elements);
        fields.push(entry.field(elements));
        let value_is_canonical = match kind {
            Kind::SortedSet => element::is_canonical_score(value),
            _ => value.is_empty() || element::is_canonical(value),
        };
        if !element::is_canonical(entry.field(elements)) || !value_is_canonical {
            return false;
        }
    }
    if kind == Kind::List {
        return true;
    }
    fields.sort_unstable();
    fields.windows(2).all(|pair| pair[0] != pair[1])
}

impl Engine {
    /// Stores one entry of a snapshot (see
    /// [`snapshot::entries`](crate::snapshot::entries)). The entries of a
    /// snapshot are loaded in their order, into an engine that holds none
    /// of their keys, and [`load_end`](Self::load_end) is called after the
    /// last one: until then the last parts of a collection may be missing.
    ///
    /// A caller may leave keys out, for instance those that have expired.
    /// The parts of a collection that is not there are ignored.
    ///
    /// # The memory limit
    ///
    /// What an engine with the same [limit](Engine::with_memory_limit) held
    /// is loaded, all of it, and nothing is evicted for it, whatever the
    /// policy. It can take more room here than it took there, since its items
    /// come in another order and leave other ends of segments unused. So
    /// loading may take more than the limit: one segment, and 1/255 of the
    /// limit. The engine is [over its limit](Engine::over_limit) then, and
    /// behaves like a full one until enough has gone: writes that need
    /// room are refused or evict, and [`clean`](Engine::clean) brings it
    /// back. It takes up to one segment more for that while it copies.
    ///
    /// The items of a snapshot that are larger together than the limit do not
    /// fit. Then the cleaner is run until there is room or nothing left to
    /// reclaim. An engine that evicts keeps what fits: it evicts strings it
    /// has loaded, but no collection.
    ///
    /// # Errors
    ///
    /// [`LoadError`]. The engine is then not to be used.
    pub fn load(&mut self, entry: Entry<'_>, now_ms: u64) -> Result<(), LoadError> {
        self.log.set_loading(true);
        let result = self.load_entry(entry, now_ms);
        self.log.set_loading(false);
        result
    }

    fn load_entry(&mut self, entry: Entry<'_>, now_ms: u64) -> Result<(), LoadError> {
        match entry {
            Entry::String(record) => {
                let options = SetOptions {
                    condition: SetCondition::Always,
                    expiry: record.deadline_ms.map_or(SetExpiry::Never, SetExpiry::At),
                };
                self.with_room(now_ms, |engine| {
                    engine.set(record.key, record.value, options, now_ms)
                })?;
            }
            Entry::Packed {
                kind,
                key,
                elements,
                deadline_ms,
            } => self.load_packed(kind, key, elements, deadline_ms, now_ms)?,
            Entry::Split {
                kind,
                key,
                entries,
                parts,
                field_key,
                deadline_ms,
            } => {
                let field_key = FieldKey::from_bytes(field_key);
                // A split hash or set has two chunks at least, a list can come
                // down to one. The numbers of chunks have 32 bits.
                let (least, sound) = match kind {
                    Kind::Hash | Kind::Set | Kind::SortedSet => (2, true),
                    Kind::List => (1, field_key == FieldKey::NONE),
                };
                if entries == 0 || !(least..=1 << 32).contains(&parts) || !sound {
                    return Err(LoadError::Inconsistent);
                }
                self.del(key, now_ms);
                self.with_room(now_ms, |engine| {
                    let expected = (parts as usize, entries);
                    engine.create_split(kind, key, field_key, expected, deadline_ms)
                })?;
            }
            Entry::Part {
                kind,
                key,
                number,
                elements,
            } => self.load_part(kind, key, number as usize, elements, now_ms)?,
        }
        Ok(())
    }

    /// Finishes what [`load`](Self::load) has begun: checks that every
    /// collection is complete.
    ///
    /// An engine that evicts and has no room left does not evict ahead of
    /// need until something has been written or removed: a restart costs no
    /// key.
    ///
    /// # Errors
    ///
    /// [`LoadError`]. The engine is then not to be used.
    pub fn load_end(&mut self) -> Result<(), LoadError> {
        if self.collections.any_incomplete() {
            return Err(LoadError::Inconsistent);
        }
        self.log.set_barren();
        Ok(())
    }

    fn load_packed(
        &mut self,
        kind: Kind,
        key: &[u8],
        elements: &[u8],
        deadline_ms: Option<u64>,
        now_ms: u64,
    ) -> Result<(), LoadError> {
        self.del(key, now_ms);
        let limits = self.collections.limits;
        let entries = element::entries(elements, kind).count();
        if entries == 0 || !entries_are_sound(elements, kind) {
            return Err(LoadError::Inconsistent);
        }
        let hash = hash_key(key);
        if entries == 1
            || (elements.len() <= limits.packed_bytes && entries <= limits.packed_entries)
        {
            self.with_room(now_ms, |engine| {
                engine.insert_key(key, hash, elements, deadline_ms, kind.packed())
            })?;
            return Ok(());
        }
        // Written by an engine with a higher limit for this form.
        self.with_room(now_ms, |engine| {
            engine.with_work(kind, |engine, work| {
                work.push_elements(elements);
                match kind {
                    Kind::Hash | Kind::Set | Kind::SortedSet => {
                        engine.set_in_packed(None, key, hash, work, false)?;
                    }
                    Kind::List => {
                        engine.push_to_packed(None, key, End::Back, work)?;
                    }
                }
                Ok(())
            })
        })?;
        if let Some(deadline_ms) = deadline_ms {
            self.with_room(now_ms, |engine| {
                engine.set_expiry(key, SetExpiry::At(deadline_ms), now_ms)
            })?;
        }
        Ok(())
    }

    /// Makes `elements` chunk `number` of the collection `key` holds.
    fn load_part(
        &mut self,
        kind: Kind,
        key: &[u8],
        number: usize,
        elements: &[u8],
        now_ms: u64,
    ) -> Result<(), LoadError> {
        let Some((_, item)) = self.lookup(key, hash_key(key), now_ms) else {
            return Ok(());
        };
        let item = Item::parse(self.log.bytes(item));
        if item.tag() != kind.split() {
            return Err(LoadError::Inconsistent);
        }
        let id = split_id(&item);
        let collection = self.collections.get(id);
        let field_key = collection.field_key;
        // Without a number of chunks to come it has them all.
        let chunks = collection.expected_chunks().unwrap_or(0);
        let belongs = |entry: element::Entry| {
            let hash = (self.collections).hash_field(field_key, entry.field(elements));
            chunk_of(hash, chunks) == number
        };
        let placed = || match kind {
            Kind::Hash | Kind::Set => element::entries(elements, kind).all(belongs),
            // A chunk without elements is not kept.
            Kind::List => !elements.is_empty(),
            // This is known, and checked, when all are there.
            Kind::SortedSet => true,
        };
        if kind == Kind::SortedSet && number >= FIRST_LEAF {
            return self.load_leaf(id, elements, now_ms);
        }
        if number >= chunks
            || collection.chunk(number).is_some()
            || !placed()
            || !entries_are_sound(elements, kind)
        {
            return Err(LoadError::Inconsistent);
        }
        let chunk = self.with_room(now_ms, |engine| engine.append_chunk(id, number, elements))?;
        let totals = totals_of(&self.collections, elements, kind);
        let size = item_size(CHUNK_KEY_LEN, elements.len(), false);
        self.take_in(id, number, chunk, size, totals)
    }

    /// Makes `elements` a leaf of a sorted set, whose number in the file says
    /// nothing but that.
    fn load_leaf(&mut self, id: u32, elements: &[u8], now_ms: u64) -> Result<(), LoadError> {
        let collection = self.collections.get(id);
        let number = FIRST_LEAF + collection.order().end();
        if collection.expected_chunks().is_none()
            || elements.is_empty()
            || !entries_are_sound(elements, Kind::SortedSet)
        {
            return Err(LoadError::Inconsistent);
        }
        let chunk = self.with_room(now_ms, |engine| engine.append_chunk(id, number, elements))?;
        let size = item_size(CHUNK_KEY_LEN, elements.len(), false);
        self.take_in(id, number, chunk, size, Totals::default())
    }

    fn take_in(
        &mut self,
        id: u32,
        number: usize,
        chunk: ItemRef,
        size: usize,
        totals: Totals,
    ) -> Result<(), LoadError> {
        let sound = self.collections.take_in(id, number, chunk, size, totals);
        let collection = self.collections.get(id);
        let complete = collection.expected_chunks().is_none();
        if sound && (collection.kind != Kind::SortedSet || !complete || self.put_in_order(id)) {
            Ok(())
        } else {
            Err(LoadError::Inconsistent)
        }
    }

    /// Finds the order of the leaves of a sorted set when all its chunks have
    /// been loaded. Returns `false` if they do not have the same entries as the
    /// other chunks, each once: then the members are in the right ones of those
    /// as well.
    fn put_in_order(&mut self, id: u32) -> bool {
        let collection = self.collections.get(id);
        if collection.len() < 2 {
            return false;
        }
        let elements = |number: u32| {
            let number = FIRST_LEAF + number as usize;
            chunk_item(&self.log, &self.collections, id, number)
                .1
                .value()
        };
        let mut leaves: Vec<Leaf> = (0..collection.order().end() as u32)
            .map(|number| Leaf {
                number,
                count: places(elements(number)).count() as u32,
                score: Place::first(elements(number)).score,
            })
            .collect();
        leaves.sort_unstable_by(|a, b| {
            Place::first(elements(a.number)).compare(&Place::first(elements(b.number)))
        });
        let (mut entries, mut last) = (0, None::<Place<'_>>);
        for place in leaves.iter().flat_map(|leaf| places(elements(leaf.number))) {
            let chunk = self.collections.chunk_for(id, place.member);
            let (_, item) = chunk_item(&self.log, &self.collections, id, chunk);
            let in_order = last.is_none_or(|last| last.compare(&place).is_lt());
            let same = element::find(item.value(), place.member, Kind::SortedSet)
                .map(|entry| element::score_of(entry.value(item.value())))
                .is_some_and(|score| score.to_bits() == place.score.to_bits());
            if !in_order || !same {
                return false;
            }
            (entries, last) = (entries + 1, Some(place));
        }
        if entries != collection.totals.entries {
            return false;
        }
        self.collections
            .change_order(id, |order| order.replace(0, &leaves));
        true
    }

    /// Runs `write`, and again for as long as it fails for want of memory
    /// and the cleaner, or eviction on an engine that evicts, finds some.
    fn with_room<T>(
        &mut self,
        now_ms: u64,
        mut write: impl FnMut(&mut Self) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let mut demand = Demand::default();
        loop {
            match write(self) {
                Err(StoreError::OutOfMemory) if self.evicts() => loop {
                    match self.evict_step(&mut demand, now_ms) {
                        Room::Made => break,
                        Room::Working => {}
                        Room::Full => return Err(StoreError::OutOfMemory),
                    }
                },
                Err(StoreError::OutOfMemory) if self.apply_room(now_ms, &mut |_| {}) => {}
                result => return result,
            }
        }
    }

    /// The number of the split collection `key` holds.
    #[cfg(test)]
    pub(crate) fn split_hash_id(&mut self, key: &[u8], now_ms: u64) -> Option<u32> {
        let (_, item) = self.lookup(key, hash_key(key), now_ms)?;
        let item = Item::parse(self.log.bytes(item));
        item.tag().is_split().then(|| super::split_id(&item))
    }
}
