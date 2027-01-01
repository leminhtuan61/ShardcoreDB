//! Loading collections, and everything else, from a snapshot.
//!
//! A split hash comes as the record of its key and then in parts, one per
//! chunk it had, anywhere behind that record. The hash of a field is keyed
//! with a number of the engine that wrote the snapshot, so the fields of a
//! part go to many chunks here. Writing each of these anew for one field
//! would cost far more than reading the file; so the parts of a key, which
//! mostly follow each other, are collected and stored a megabyte at a time.

use std::collections::HashMap;

use super::hash::Work;
use super::table::Totals;
use super::{CollectionError, element};
use crate::engine::{Engine, hash_key};
use crate::item::{Item, Tag};
use crate::snapshot::Entry;
use crate::{Demand, Room, SetCondition, SetExpiry, SetOptions, ShardStore, StoreError};

/// Bytes of parts collected before they are stored.
const BATCH: usize = 1 << 20;

/// The most chunks a hash is created with because the record of its key
/// says that it is large. Beyond this it grows as its parts arrive.
const MAX_PREPARED: usize = 1 << 20;

/// Why an entry of a snapshot could not be loaded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoadError {
    /// The store cannot take it.
    Store(StoreError),
    /// A hash has more or fewer fields than the record of its key says.
    WrongCount,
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
            Self::WrongCount => write!(f, "a hash does not have the number of fields it should"),
        }
    }
}

impl std::error::Error for LoadError {}

/// What is kept between the calls of [`Engine::load`].
#[derive(Default)]
pub(crate) struct Loading {
    /// The key of the parts collected.
    key: Vec<u8>,
    elements: Vec<u8>,
    /// The number of fields each split hash should have in the end.
    expected: HashMap<u32, u64>,
}

impl Engine {
    /// Stores one entry of a snapshot (see
    /// [`snapshot::entries`](crate::snapshot::entries)). The entries of a
    /// snapshot are loaded in their order, into an engine that holds none
    /// of their keys, and [`load_end`](Self::load_end) is called after the
    /// last one: until then the last parts of a hash may be missing.
    ///
    /// A caller may leave keys out, for instance those that have expired.
    /// The parts of a hash that is not there are ignored.
    ///
    /// Storing the parts of a hash leaves garbage. If the memory limit is
    /// reached, the cleaner is run until there is room or nothing left to
    /// reclaim. An engine that evicts keeps what fits: it evicts strings it
    /// has loaded, but no hash.
    ///
    /// # Errors
    ///
    /// [`LoadError`]. The engine is then not to be used.
    pub fn load(&mut self, entry: Entry<'_>, now_ms: u64) -> Result<(), LoadError> {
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
            Entry::Hash {
                key,
                elements,
                deadline_ms,
            } => self.load_packed(key, elements, deadline_ms, now_ms)?,
            Entry::SplitHash {
                key,
                fields,
                load,
                deadline_ms,
            } => {
                self.del(key, now_ms);
                let id = self.with_room(now_ms, |engine| {
                    engine.prepare_split(key, fields, load, deadline_ms)
                })?;
                self.loading
                    .get_or_insert_default()
                    .expected
                    .insert(id, fields);
            }
            Entry::HashPart { key, elements } => {
                let loading = self.loading.get_or_insert_default();
                if loading.key != key || loading.elements.len() + elements.len() > BATCH {
                    self.store_parts(now_ms)?;
                    let loading = self.loading.get_or_insert_default();
                    loading.key.clear();
                    loading.key.extend_from_slice(key);
                }
                self.loading
                    .get_or_insert_default()
                    .elements
                    .extend_from_slice(elements);
            }
        }
        Ok(())
    }

    /// Finishes what [`load`](Self::load) has begun: stores the parts not
    /// stored yet and checks that every hash is complete.
    ///
    /// # Errors
    ///
    /// [`LoadError`]. The engine is then not to be used.
    pub fn load_end(&mut self, now_ms: u64) -> Result<(), LoadError> {
        self.store_parts(now_ms)?;
        let Some(loading) = self.loading.take() else {
            return Ok(());
        };
        for (id, fields) in loading.expected {
            // A hash that has expired meanwhile is gone or on its way.
            if let Some(collection) = self.collections.find(id)
                && !collection.is_dying()
                && collection.totals.entries as u64 != fields
            {
                return Err(LoadError::WrongCount);
            }
        }
        Ok(())
    }

    fn load_packed(
        &mut self,
        key: &[u8],
        elements: &[u8],
        deadline_ms: Option<u64>,
        now_ms: u64,
    ) -> Result<(), LoadError> {
        self.del(key, now_ms);
        let limits = self.collections.limits;
        let entries = element::entries(elements).count();
        if entries == 0 {
            return Ok(());
        }
        let hash = hash_key(key);
        if entries == 1
            || (elements.len() <= limits.packed_bytes && entries <= limits.packed_entries)
        {
            self.with_room(now_ms, |engine| {
                engine.insert_key(key, hash, elements, deadline_ms, Tag::HASH)
            })?;
            return Ok(());
        }
        // Written by an engine with a higher limit for this form.
        self.with_room(now_ms, |engine| {
            engine.with_work(|engine, work| {
                work.push_elements(elements);
                engine.set_in_packed(None, key, hash, work, false)
            })
        })?;
        if let Some(deadline_ms) = deadline_ms {
            self.with_room(now_ms, |engine| {
                engine.set_expiry(key, SetExpiry::At(deadline_ms), now_ms)
            })?;
        }
        Ok(())
    }

    /// Creates a split hash without fields, with the chunks it will need.
    fn prepare_split(
        &mut self,
        key: &[u8],
        fields: u64,
        load: u64,
        deadline_ms: Option<u64>,
    ) -> Result<u32, StoreError> {
        let limits = self.collections.limits;
        let chunks = limits
            .chunks_for(&Totals {
                entries: usize::try_from(fields).unwrap_or(usize::MAX),
                load: usize::try_from(load).unwrap_or(usize::MAX),
                ..Totals::default()
            })
            .min(MAX_PREPARED);
        self.create_split(key, chunks, deadline_ms)
    }

    /// Stores the parts collected.
    fn store_parts(&mut self, now_ms: u64) -> Result<(), LoadError> {
        let Some(loading) = &mut self.loading else {
            return Ok(());
        };
        if loading.elements.is_empty() {
            return Ok(());
        }
        let key = std::mem::take(&mut loading.key);
        let mut elements = std::mem::take(&mut loading.elements);
        let result = self.with_room(now_ms, |engine| {
            engine.with_work(|engine, work| {
                work.push_elements(&elements);
                engine.add_parts(&key, work, now_ms)
            })
        });
        elements.clear();
        if let Some(loading) = &mut self.loading {
            (loading.key, loading.elements) = (key, elements);
        }
        Ok(result?)
    }

    fn add_parts(&mut self, key: &[u8], work: &mut Work, now_ms: u64) -> Result<(), StoreError> {
        let Some((_, item)) = self.lookup(key, hash_key(key), now_ms) else {
            return Ok(());
        };
        if Item::parse(self.log.bytes(item)).tag() != Tag::SPLIT_HASH {
            return Ok(());
        }
        match self.set_pairs(key, work, false, now_ms) {
            Ok(_) => Ok(()),
            Err(CollectionError::Store(error)) => Err(error),
            Err(CollectionError::WrongType) => unreachable!("the key holds a hash"),
        }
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

    /// The number of the split hash `key` holds.
    #[cfg(test)]
    pub(crate) fn split_hash_id(&mut self, key: &[u8], now_ms: u64) -> Option<u32> {
        let (_, item) = self.lookup(key, hash_key(key), now_ms)?;
        let item = Item::parse(self.log.bytes(item));
        (item.tag() == Tag::SPLIT_HASH).then(|| super::split_id(&item))
    }
}
