//! [`Engine`]: the slab-and-segments implementation of [`ShardStore`].

use xxhash_rust::xxh3::xxh3_64;

use crate::index::{Index, IndexConfig, Pos};
use crate::item::{self, Item};
use crate::slab::{DEFAULT_PAGE_SIZE, ItemRef, Slab};
use crate::{
    KeyExpiry, SetCondition, SetExpiry, SetOptions, SetOutcome, ShardStore, StoreError,
    check_lengths, is_expired,
};

/// The storage engine of one shard.
///
/// Items live in a slab arena with size classes; a segmented hash index maps
/// keys to them. See the [crate documentation](crate#the-engine) for the
/// design and the memory cost per key.
///
/// ```
/// use overkilldb_storage::{Engine, SetOptions, SetOutcome, ShardStore};
///
/// let mut shard = Engine::new();
/// assert_eq!(shard.set(b"k", b"v", SetOptions::new(), 0), Ok(SetOutcome::Stored));
/// assert_eq!(shard.get(b"k", 0), Some(&b"v"[..]));
/// ```
pub struct Engine {
    index: Index,
    slab: Slab,
}

/// Where the memory of an [`Engine`] goes, in bytes.
///
/// The figures are computed from the engine's own data structures: what it
/// has reserved from the allocator, plus an estimate of 16 bytes of allocator
/// bookkeeping per heap block. They do not depend on the process or the
/// operating system.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoryUsage {
    /// Slab pages (all of them, including chunks that are currently free) and
    /// the page table.
    pub slab: usize,
    /// Items too large for the slab, which are allocated individually.
    pub large: usize,
    /// The hash index: directory and segments.
    pub index: usize,
}

impl MemoryUsage {
    /// Sum of all parts.
    pub const fn total(&self) -> usize {
        self.slab + self.large + self.index
    }
}

/// Construction parameters; only tests use anything but the default.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Config {
    pub(crate) page_size: usize,
    pub(crate) index: IndexConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            page_size: DEFAULT_PAGE_SIZE,
            index: IndexConfig::default(),
        }
    }
}

impl Default for Engine {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Engine")
            .field("len", &self.len())
            .field("memory", &self.memory_usage())
            .finish()
    }
}

#[inline]
fn hash_key(key: &[u8]) -> u64 {
    xxh3_64(key)
}

impl Engine {
    /// Creates an empty engine. It takes under 2 KiB; slab pages are only
    /// reserved by the first write.
    pub fn new() -> Self {
        Self::with_config(Config::default())
    }

    pub(crate) fn with_config(config: Config) -> Self {
        Self {
            index: Index::new(config.index),
            slab: Slab::new(config.page_size),
        }
    }

    /// Current memory footprint of the engine.
    pub fn memory_usage(&self) -> MemoryUsage {
        MemoryUsage {
            slab: self.slab.page_bytes(),
            large: self.slab.large_bytes(),
            index: self.index.memory_bytes() + size_of::<Self>(),
        }
    }

    /// Finds the live item stored under `key`. An expired item is removed on
    /// the way (lazy expiry) and reported as absent.
    fn lookup(&mut self, key: &[u8], hash: u64, now_ms: u64) -> Option<(Pos, ItemRef)> {
        let slab = &self.slab;
        let pos = self
            .index
            .find(hash, |item| Item::parse(slab.bytes(item)).key() == key)?;
        let item_ref = self.index.item(pos);
        let item = Item::parse(self.slab.bytes(item_ref));
        if item.deadline_ms().is_some_and(|d| is_expired(d, now_ms)) {
            let size = item.size();
            self.index.remove(pos);
            self.slab.free(item_ref, size);
            return None;
        }
        Some((pos, item_ref))
    }
}

impl ShardStore for Engine {
    fn get(&mut self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        let (_, item_ref) = self.lookup(key, hash_key(key), now_ms)?;
        Some(Item::parse(self.slab.bytes(item_ref)).value())
    }

    fn set(
        &mut self,
        key: &[u8],
        value: &[u8],
        options: SetOptions,
        now_ms: u64,
    ) -> Result<SetOutcome, StoreError> {
        check_lengths(key, value)?;
        let hash = hash_key(key);
        let existing = self.lookup(key, hash, now_ms);

        let allowed = match options.condition {
            SetCondition::Always => true,
            SetCondition::IfAbsent => existing.is_none(),
            SetCondition::IfPresent => existing.is_some(),
        };
        if !allowed {
            return Ok(SetOutcome::ConditionNotMet);
        }

        let deadline_ms = match options.expiry {
            SetExpiry::Never => None,
            SetExpiry::At(deadline_ms) => Some(deadline_ms),
        };
        let size = item::item_size(key.len(), value.len(), deadline_ms.is_some());

        match existing {
            Some((pos, old_ref)) => {
                let old_size = Item::parse(self.slab.bytes(old_ref)).size();
                if Slab::fits_in_place(old_size, size) {
                    // Same size class: overwrite the chunk, the index entry
                    // stays as it is.
                    item::write(self.slab.bytes_mut(old_ref), key, value, deadline_ms);
                } else {
                    let new_ref = self.slab.alloc(size);
                    item::write(self.slab.bytes_mut(new_ref), key, value, deadline_ms);
                    self.index.set_item(pos, new_ref);
                    self.slab.free(old_ref, old_size);
                }
            }
            None => {
                let new_ref = self.slab.alloc(size);
                item::write(self.slab.bytes_mut(new_ref), key, value, deadline_ms);
                let slab = &self.slab;
                self.index.insert(hash, new_ref, |item| {
                    hash_key(Item::parse(slab.bytes(item)).key())
                });
            }
        }
        Ok(SetOutcome::Stored)
    }

    fn del(&mut self, key: &[u8], now_ms: u64) -> bool {
        let Some((pos, item_ref)) = self.lookup(key, hash_key(key), now_ms) else {
            return false;
        };
        let size = Item::parse(self.slab.bytes(item_ref)).size();
        self.index.remove(pos);
        self.slab.free(item_ref, size);
        true
    }

    fn expiry(&mut self, key: &[u8], now_ms: u64) -> KeyExpiry {
        let Some((_, item_ref)) = self.lookup(key, hash_key(key), now_ms) else {
            return KeyExpiry::Missing;
        };
        match Item::parse(self.slab.bytes(item_ref)).deadline_ms() {
            None => KeyExpiry::Never,
            Some(deadline_ms) => KeyExpiry::At(deadline_ms),
        }
    }

    fn len(&self) -> usize {
        self.index.len()
    }
}

#[cfg(test)]
impl Engine {
    /// Verifies the invariants that tie the index and the slab together, on
    /// top of the index's own.
    pub(crate) fn check_invariants(&self) {
        let slab = &self.slab;
        let items = self
            .index
            .check(|item| hash_key(Item::parse(slab.bytes(item)).key()));
        // Every live allocation is referenced by exactly one index entry.
        assert_eq!(items.len(), self.slab.live());
        let mut refs: Vec<u64> = items.iter().map(|item| item.raw()).collect();
        refs.sort_unstable();
        refs.dedup();
        assert_eq!(refs.len(), items.len(), "two entries share an item");
    }

    pub(crate) fn segment_count(&self) -> usize {
        self.index.segment_count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::slab::MAX_CHUNK;

    crate::conformance::conformance_tests!(Engine::new());

    /// Small pages and tiny segments, so a few hundred keys exercise page
    /// turnover, splits, rebases and the depth limit.
    pub(crate) const TINY: Config = Config {
        page_size: MAX_CHUNK,
        index: IndexConfig {
            min_groups: 1,
            max_groups: 2,
            max_depth: 7,
            max_rel_depth: 2,
        },
    };

    mod tiny {
        use super::*;
        crate::conformance::conformance_tests!(Engine::with_config(TINY));
    }

    fn key(i: u32) -> [u8; 16] {
        let mut key = *b"key:000000000000";
        key[4..].copy_from_slice(format!("{i:012}").as_bytes());
        key
    }

    #[test]
    fn many_keys_roundtrip() {
        let n = if cfg!(miri) { 150 } else { 50_000 };
        for config in [Config::default(), TINY] {
            let mut engine = Engine::with_config(config);
            for i in 0..n {
                let opts = SetOptions::new().expire_at(1_000 + u64::from(i % 7));
                assert_eq!(
                    engine.set(&key(i), &i.to_le_bytes(), opts, 0),
                    Ok(SetOutcome::Stored)
                );
            }
            assert_eq!(engine.len(), n as usize);
            engine.check_invariants();
            for i in 0..n {
                assert_eq!(engine.get(&key(i), 1_000), Some(&i.to_le_bytes()[..]));
            }
            // At t = 1004 the keys with deadline 1000..=1003 are expired.
            for i in 0..n {
                let expected = (i % 7 >= 4).then_some(i.to_le_bytes());
                assert_eq!(
                    engine.get(&key(i), 1_004),
                    expected.as_ref().map(|v| &v[..])
                );
            }
            engine.check_invariants();
            for i in 0..n {
                assert_eq!(engine.del(&key(i), 1_004), i % 7 >= 4);
            }
            assert!(engine.is_empty());
            engine.check_invariants();
        }
    }

    #[test]
    fn overwrite_in_place_and_across_classes() {
        let mut engine = Engine::with_config(TINY);
        let mut expected = Vec::new();
        // Value sizes chosen to stay in a class, cross classes, become large,
        // become wide, and come back.
        let sizes = [
            0usize, 1, 8, 9, 40, 41, 3_000, 4_070, 4_090, 5_000, 70_000, 5_000, 2, 0,
        ];
        for round in 0..3 {
            for (i, &size) in sizes.iter().enumerate() {
                let value = vec![(i + round) as u8; size];
                let opts = if (i + round) % 2 == 0 {
                    SetOptions::new()
                } else {
                    SetOptions::new().expire_at(50)
                };
                assert_eq!(engine.set(b"k", &value, opts, 0), Ok(SetOutcome::Stored));
                assert_eq!(engine.get(b"k", 0), Some(&value[..]));
                assert_eq!(engine.len(), 1);
                engine.check_invariants();
                expected = value;
            }
        }
        assert_eq!(engine.get(b"k", 0), Some(&expected[..]));
    }

    #[test]
    fn long_keys() {
        let mut engine = Engine::with_config(TINY);
        let keys: Vec<Vec<u8>> = [0usize, 1, 255, 256, 257, 1_000, 5_000, 70_000]
            .iter()
            .map(|&len| vec![b'k'; len])
            .collect();
        for (i, key) in keys.iter().enumerate() {
            let opts = SetOptions::if_absent().expire_at(10);
            assert_eq!(engine.set(key, &[i as u8], opts, 0), Ok(SetOutcome::Stored));
        }
        engine.check_invariants();
        for (i, key) in keys.iter().enumerate() {
            assert_eq!(engine.get(key, 10), Some(&[i as u8][..]));
            assert_eq!(engine.expiry(key, 10), KeyExpiry::At(10));
        }
        for key in &keys {
            assert!(engine.del(key, 10));
        }
        assert!(engine.is_empty());
        engine.check_invariants();
    }

    #[test]
    fn freed_memory_is_reused() {
        let n = if cfg!(miri) { 200 } else { 20_000 };
        let mut engine = Engine::with_config(TINY);
        for i in 0..n {
            engine
                .set(&key(i), &[0; 32], SetOptions::new().expire_at(5), 0)
                .unwrap();
        }
        let full = engine.memory_usage();
        // Everything expires; reading each key collects it.
        for i in 0..n {
            assert_eq!(engine.get(&key(i), 6), None);
        }
        assert!(engine.is_empty());
        let empty = engine.memory_usage();
        assert_eq!(empty.slab, full.slab, "slab pages are kept for reuse");
        // (With the handful of keys Miri gets, the segments are already minimal.)
        if !cfg!(miri) {
            assert!(empty.index < full.index / 4, "segments shrink when emptied");
        }

        // A second, different generation of keys fits in the same pages.
        for i in n..2 * n {
            engine
                .set(&key(i), &[0; 32], SetOptions::new().expire_at(50), 6)
                .unwrap();
        }
        assert_eq!(engine.memory_usage().slab, full.slab);
        engine.check_invariants();
    }

    #[test]
    fn empty_engine_is_small() {
        let engine = Engine::new();
        let usage = engine.memory_usage();
        assert_eq!((usage.slab, usage.large), (0, 0));
        assert!(usage.total() < 2048, "{usage:?}");
    }
}
