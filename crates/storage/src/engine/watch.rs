//! Keys that somebody watches: whether they have changed.
//!
//! The engine keeps a table of the watched keys, and for each a number that
//! is raised by every change: when the key is written, also with the value
//! it has, when its deadline is set or dropped, and when it is removed, also
//! because it has expired or to make room. Every change goes through
//! [`Engine::mark`], [`Engine::remove`], the sweep or `begin_change` of a
//! split collection; moving items, by the cleaner, goes through none of them. A
//! command that changes nothing raises nothing, except that a write to a
//! split collection that fails for want of memory can count as one.
//!
//! The table goes by the hash of a key. If two keys have the same one, a
//! change of either counts for both: a watched key can then be taken to have
//! changed although it has not, never the other way round.

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

use super::{Engine, hash_key};
use crate::item::{Item, Tag};
use crate::log::ItemRef;

/// The watched keys. There is a table only while there are any.
#[derive(Debug, Default)]
pub(crate) struct Watched {
    keys: HashMap<u64, Entry, BuildHasherDefault<Hashed>>,
    /// Changes of watched keys so far. The number of a key is what this was
    /// at its last change.
    changes: u64,
}

#[derive(Debug)]
struct Entry {
    watchers: usize,
    number: u64,
}

/// Takes a hash for what it is.
#[derive(Debug, Default)]
pub(crate) struct Hashed(u64);

impl Hasher for Hashed {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _: &[u8]) {
        unreachable!("the table is only asked for hashes");
    }

    fn write_u64(&mut self, hash: u64) {
        self.0 = hash;
    }
}

impl Engine {
    /// Watches `key` until [`unwatch`](Self::unwatch) has been called as
    /// often as this. The key need not exist.
    pub fn watch(&mut self, key: &[u8]) {
        let watched = self.watched.get_or_insert_default();
        let changes = watched.changes;
        let entry = watched.keys.entry(hash_key(key)).or_insert(Entry {
            watchers: 0,
            number: changes,
        });
        entry.watchers += 1;
    }

    /// Takes back one [`watch`](Self::watch) of `key`.
    pub fn unwatch(&mut self, key: &[u8]) {
        let Some(watched) = &mut self.watched else {
            debug_assert!(false, "the key is not watched");
            return;
        };
        let hash = hash_key(key);
        if let Some(entry) = watched.keys.get_mut(&hash) {
            entry.watchers -= 1;
            if entry.watchers == 0 {
                watched.keys.remove(&hash);
            }
        } else {
            debug_assert!(false, "the key is not watched");
        }
        if watched.keys.is_empty() {
            self.watched = None;
        }
    }

    /// A number that is another one after every change of `key`, as long as
    /// it is watched without a break. That a key has expired by `now_ms` is
    /// a change, which this brings about if nothing has before. 0 for a key
    /// that is not watched.
    pub fn watched_number(&mut self, key: &[u8], now_ms: u64) -> u64 {
        let hash = hash_key(key);
        self.lookup(key, hash, now_ms);
        let watched = self.watched.as_ref();
        let entry = watched.and_then(|watched| watched.keys.get(&hash));
        entry.map_or(0, |entry| entry.number)
    }

    /// For how many keys [`watch`](Self::watch) has been called and not
    /// taken back.
    pub fn watched_keys(&self) -> usize {
        self.watched
            .as_ref()
            .map_or(0, |watched| watched.keys.len())
    }

    /// Bytes the table takes.
    pub(crate) fn watched_bytes(&self) -> usize {
        self.watched.as_ref().map_or(0, |watched| {
            size_of::<Watched>() + watched.keys.capacity() * (size_of::<(u64, Entry)>() + 1)
        })
    }

    /// The key of the item at `item_ref` is changed. Not for chunks of a
    /// split collection, whose key is in an item of its own.
    #[inline]
    pub(crate) fn note_change(&mut self, item_ref: ItemRef) {
        if let Some(watched) = &mut self.watched {
            watched.note_change(&Item::parse(self.log.bytes(item_ref)));
        }
    }
}

impl Watched {
    /// The key of `item` is changed, unless the item is a chunk.
    #[cold]
    pub(crate) fn note_change(&mut self, item: &Item<'_>) {
        if item.tag() != Tag::CHUNK
            && let Some(entry) = self.keys.get_mut(&hash_key(item.key()))
        {
            self.changes += 1;
            entry.number = self.changes;
        }
    }
}
