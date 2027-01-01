//! A full shard and its own snapshot: it loads under the limit it was taken
//! under, whatever is in it and whatever the policy, and nothing goes for it.
//! How much more than the limit that takes, what is refused, and how a shard
//! goes on that is above its limit after loading.

use super::tests::{SMALL, TINY, engine as engine_with};
use super::*;
use crate::engine::{Config, Engine};
use crate::evict_tests::idle::comes_to_rest;
use crate::item::item_size;
use crate::log::Log;
use crate::snapshot::{self, Entry, Record};
use crate::snapshot_tests::Rng;
use crate::{Demand, EvictionPolicy, LoadError, Room, SetOptions, SnapshotProgress};

const SEGMENT: usize = TINY.segment_size;
/// The largest item that is stored in the log.
const MAX_ITEM: usize = Log::max_item_for(SEGMENT);

fn engine(max_segments: usize, policy: EvictionPolicy) -> Engine {
    let config = Config {
        max_segments,
        ..TINY
    };
    let mut engine = engine_with(config, SMALL);
    engine.set_eviction(policy);
    engine
}

/// The stream of a whole snapshot.
fn taken(engine: &mut Engine) -> Vec<u8> {
    engine.snapshot_begin(0);
    while engine.snapshot_step(1 << 10) != SnapshotProgress::Complete {}
    let mut stream = Vec::new();
    engine.snapshot_swap_buffer(&mut stream);
    engine.snapshot_end();
    stream
}

/// Loads a stream and returns the most it took of what the limit counts.
fn load(engine: &mut Engine, stream: &[u8]) -> Result<usize, LoadError> {
    let mut most = 0;
    for entry in snapshot::entries(stream) {
        engine.load(entry.unwrap(), 0)?;
        most = most.max(engine.log.taken());
    }
    engine.load_end()?;
    Ok(most)
}

/// The records of a stream in an order that does not depend on where the
/// keys were. Two engines hold the same if these are the same.
fn records(stream: &[u8]) -> Vec<&[u8]> {
    let mut rest = stream;
    let mut records: Vec<_> = snapshot::entries(stream)
        .map(|entry| {
            let (record, after) = rest.split_at(entry.unwrap().encoded_len());
            rest = after;
            record
        })
        .collect();
    records.sort_unstable();
    records
}

/// A write as the server executes it, which makes room for as long as that
/// helps. Returns whether it was carried out.
fn write<T>(
    engine: &mut Engine,
    mut write: impl FnMut(&mut Engine) -> Result<T, CollectionError>,
) -> bool {
    let mut demand = Demand::default();
    for _ in 0..10_000 {
        match write(engine) {
            Ok(_) => return true,
            Err(error) => assert_eq!(error, StoreError::OutOfMemory.into()),
        }
        let made = if engine.evicts() {
            loop {
                match engine.evict_step(&mut demand, 0) {
                    Room::Made => break true,
                    Room::Working => {}
                    Room::Full => break false,
                }
            }
        } else {
            let mut made = false;
            while !(made && engine.refused_fits()) && engine.room_pending(0) {
                made |= engine.clean(SEGMENT / 4, 0).made_room();
            }
            made
        };
        if !made {
            return false;
        }
    }
    panic!("making room does not come to an end");
}

/// Bytes of the live items, in the log and outside.
fn live(engine: &Engine) -> usize {
    engine.log_stats().live_bytes + engine.log.large_item_bytes()
}

/// What a shard is filled with.
#[derive(Clone, Copy, Debug)]
enum What {
    Strings,
    Hash,
    Sets,
    List,
    SortedSet,
    Mixed,
}

/// One type each.
const ALL: [What; 5] = [
    What::Strings,
    What::Hash,
    What::Sets,
    What::List,
    What::SortedSet,
];

/// How long its values and members are, in bytes: from and below.
#[derive(Clone, Copy, Debug)]
struct Sizes(usize, usize);

const SMALL_ONES: Sizes = Sizes(1, 40);
const SPREAD: Sizes = Sizes(1, MAX_ITEM);
/// Two of them leave a large end of a segment unused, or fill it.
const NEAR_MAX: Sizes = Sizes(MAX_ITEM / 2, MAX_ITEM - 30);
/// On both sides of the largest item of the log.
const BOTH: Sizes = Sizes(1, 2 * MAX_ITEM);
/// Not in the log but for the keys of large collections.
const LARGE: Sizes = Sizes(MAX_ITEM, 3 * MAX_ITEM);

/// A source of writes and deletes.
struct Load {
    rng: Rng,
    what: What,
    sizes: Sizes,
    names: u64,
}

impl Load {
    fn name(&mut self) -> Vec<u8> {
        format!("n{}", self.rng.below(self.names)).into_bytes()
    }

    fn write(&mut self, engine: &mut Engine) -> bool {
        let what = match self.what {
            What::Mixed => ALL[self.rng.below(ALL.len() as u64) as usize],
            what => what,
        };
        let name = self.name();
        let Sizes(from, below) = self.sizes;
        let len = from + self.rng.below((below - from) as u64) as usize;
        let value = vec![b'v'; len];
        let set = [b's', b'0' + self.rng.below(5) as u8];
        let options = match self.rng.one_in(3) {
            true => SetOptions::new().expire_at(1 << 40),
            false => SetOptions::new(),
        };
        let end = match self.rng.one_in(3) {
            true => End::Front,
            false => End::Back,
        };
        let score = self.rng.below(1_000) as f64 / 4.0;
        write(engine, |engine| match what {
            What::Strings => Ok(engine.set(&name, &value, options, 0).map(|_| 0)?),
            What::Hash => engine.hash_set(b"h", &[(&name, &value)], false, 0),
            What::List => engine.list_push(b"l", end, &[&value], 0),
            What::SortedSet => {
                let member = [&name[..], &value].concat();
                let rule = SortedAddRule::default();
                let added = engine.sorted_add(b"z", &[(&member, score)], rule, 0);
                added.map(|added| added.added)
            }
            _ => engine.set_add(&set, &[&[&name[..], &value].concat()], 0),
        })
    }

    fn delete(&mut self, engine: &mut Engine) {
        let name = self.name();
        engine.del(&name, 0);
        let _ = engine.hash_del(b"h", &[&name], 0);
        let end = match self.rng.one_in(2) {
            true => End::Front,
            false => End::Back,
        };
        let _ = engine.list_pop(b"l", end, 1, 0, &mut |_| {});
        if self.rng.one_in(200) {
            engine.del(b"s1", 0);
            engine.del(b"z", 0);
        }
    }

    /// Writes until `percent` of what the writes may take are live, or until
    /// ten writes were refused.
    fn fill(&mut self, engine: &mut Engine, max_segments: usize, percent: usize) {
        let target = (max_segments - 1) * SEGMENT * percent / 100;
        let mut refused = 0;
        for i in 0..6 * self.names {
            if live(engine) >= target || refused == 10 {
                break;
            }
            refused += u32::from(!self.write(engine));
            if i % 8 == 0 {
                engine.clean(SEGMENT, 0);
            }
        }
    }

    /// Changes what is there, at the same level.
    fn change(&mut self, engine: &mut Engine, max_segments: usize, percent: usize) {
        for _ in 0..self.names / 2 {
            self.delete(engine);
            self.write(engine);
        }
        self.fill(engine, max_segments, percent);
    }
}

/// Loads what `source` holds into an engine like it, and checks that all of it
/// is there.
fn loads_again(
    source: &mut Engine,
    max_segments: usize,
    policy: EvictionPolicy,
    context: &str,
) -> Engine {
    let stream = taken(source);
    let mut loaded = engine(max_segments, policy);
    let most = load(&mut loaded, &stream).unwrap_or_else(|error| {
        panic!("{context}, loaded with {policy:?}: {error}");
    });
    assert!(most <= loaded.log.most_loaded(), "{context}");
    // What the limit for loading counts on, for each type of key.
    assert!(live(&loaded) <= live(source), "{context}");
    assert_eq!(loaded.eviction_stats().evicted_keys, 0, "{context}");
    loaded.check_invariants();
    let again = taken(&mut loaded);
    assert!(
        records(&stream) == records(&again),
        "{context}: not the same"
    );
    loaded
}

/// Fills a shard to `percent`, loads its snapshot, and goes on with the shard
/// that was loaded, above its limit or not. Returns how often it was above.
fn fill_and_load(
    what: What,
    sizes: Sizes,
    max_segments: usize,
    policy: EvictionPolicy,
    percent: usize,
) -> usize {
    let Sizes(from, below) = sizes;
    let average = (from + below) / 2 + 16;
    let mut load = Load {
        rng: Rng((max_segments * 1_000 + percent) as u64),
        what,
        sizes,
        names: (max_segments * SEGMENT / average * 2) as u64,
    };
    let mut source = engine(max_segments, policy);
    load.fill(&mut source, max_segments, percent);
    let mut above = 0;
    for round in 0..if cfg!(miri) { 2 } else { 3 } {
        let context =
            format!("{what:?}, {sizes:?}, {max_segments}, {policy:?}, {percent}%, {round}");
        if round > 0 {
            load.change(&mut source, max_segments, percent);
        }
        source.check_invariants();
        // Which policy loads it is another matter than which has filled it.
        let other = EvictionPolicy::ALL[round];
        if other != policy && !cfg!(miri) {
            loads_again(&mut source, max_segments, other, &context);
        }
        source = loads_again(&mut source, max_segments, policy, &context);
        above += usize::from(source.over_limit());
    }
    above
}

/// What a shard held that refused writes, or evicted for them, it holds again
/// after a restart.
#[test]
fn a_full_shard_loads_its_own_snapshot() {
    let mut above = 0;
    if cfg!(miri) {
        for policy in [EvictionPolicy::NoEviction, EvictionPolicy::AllKeysClock] {
            above += fill_and_load(What::Mixed, SPREAD, 5, policy, 100);
        }
    } else {
        for what in ALL.into_iter().chain([What::Mixed]) {
            for sizes in [SMALL_ONES, SPREAD, NEAR_MAX, BOTH, LARGE] {
                for policy in EvictionPolicy::ALL {
                    for max_segments in [4, 9, 40] {
                        above += fill_and_load(what, sizes, max_segments, policy, 100);
                    }
                }
            }
        }
    }
    // It is not because there was room that they all loaded. How many are
    // above depends on the order of the fields, which is another one in every
    // run, and with few shards it can be none.
    assert!(above > 0 || cfg!(miri));
}

/// The same for shards that are not full, or only just.
#[test]
#[cfg_attr(miri, ignore = "the same code as for a full shard")]
fn a_shard_that_is_almost_full_loads_its_own_snapshot() {
    for what in [
        What::Strings,
        What::Hash,
        What::List,
        What::SortedSet,
        What::Mixed,
    ] {
        for sizes in [SPREAD, NEAR_MAX, BOTH] {
            for percent in [70, 80, 90, 95, 98] {
                for max_segments in [8, 32] {
                    let policy = EvictionPolicy::NoEviction;
                    fill_and_load(what, sizes, max_segments, policy, percent);
                }
            }
        }
    }
}

/// The same with the sizes of a server.
#[test]
#[cfg_attr(miri, ignore = "many items")]
fn a_full_shard_of_a_server_loads_its_own_snapshot() {
    for policy in EvictionPolicy::ALL {
        for (from, below) in [(1, 4_000), (2_100, 4_070), (1, 9_000)] {
            let mut source = Engine::with_memory_limit(8 << 20);
            source.set_eviction(policy);
            let mut load = Load {
                rng: Rng(below as u64),
                what: What::Mixed,
                sizes: Sizes(from, below),
                names: (16 << 20) / ((from + below) / 2) as u64,
            };
            for _ in 0..4 * load.names {
                load.write(&mut source);
            }
            let stream = taken(&mut source);
            let mut loaded = Engine::with_memory_limit(8 << 20);
            loaded.set_eviction(policy);
            self::load(&mut loaded, &stream).unwrap();
            assert_eq!(loaded.eviction_stats().evicted_keys, 0);
            assert!(records(&stream) == records(&taken(&mut loaded)));
            // For a share of this size these are two segments.
            assert!(loaded.log.most_loaded() <= 10 << 20);
            assert!(loaded.log.taken() <= loaded.log.most_loaded());
        }
    }
}

/// The value with which the item of a key of four bytes has `size` bytes.
fn value_for(size: usize) -> Vec<u8> {
    let value = vec![7; size - item_size(4, 0, false)];
    assert_eq!(item_size(4, value.len(), false), size);
    value
}

/// Items of `bytes` in all, in the order that wastes the most: as soon as as
/// little as possible is in a segment, the next item does not fit.
fn worst_order(bytes: usize) -> Vec<usize> {
    let least = SEGMENT - MAX_ITEM + 1;
    let mut sizes = Vec::new();
    let mut left = bytes;
    while left > 0 {
        let mut segment = least.min(left);
        left -= segment;
        while segment > 0 {
            // No item is smaller than its header.
            let size = match segment {
                ..=MAX_ITEM => segment,
                _ if segment < MAX_ITEM + 64 => segment / 2,
                _ => MAX_ITEM,
            };
            sizes.push(size);
            segment -= size;
        }
    }
    sizes
}

/// A string of this size under a key made of its number.
fn load_item(engine: &mut Engine, number: usize, size: usize) -> Result<(), LoadError> {
    let record = Record {
        key: &(number as u32).to_le_bytes(),
        value: &value_for(size),
        deadline_ms: None,
    };
    engine.load(Entry::String(record), 0)
}

/// An engine that holds strings of exactly its limit, in the order that takes
/// the most memory.
fn above_its_limit(max_segments: usize, policy: EvictionPolicy) -> (Engine, Vec<usize>) {
    let mut engine = engine(max_segments, policy);
    let limit = max_segments * SEGMENT;
    let sizes = worst_order(limit);
    for (number, &size) in sizes.iter().enumerate() {
        load_item(&mut engine, number, size).unwrap();
        assert!(engine.log.taken() <= engine.log.most_loaded());
    }
    engine.load_end().unwrap();
    engine.check_invariants();
    assert_eq!(live(&engine), limit);
    assert_eq!(engine.eviction_stats().evicted_keys, 0);
    assert!(engine.over_limit());
    (engine, sizes)
}

/// No shard has more in it than its limit, so as much is loaded, whatever it
/// takes. That is more than one segment above the limit if there are many
/// segments, and never more than what is documented. One byte more is not
/// loaded.
#[test]
fn as_much_as_the_limit_is_loaded_in_any_order() {
    let counts = if cfg!(miri) { &[5][..] } else { &[4, 20, 60] };
    for &max_segments in counts {
        for policy in EvictionPolicy::ALL {
            let (mut engine, sizes) = above_its_limit(max_segments, policy);
            // The ends of the segments that are full. That they take so much
            // is why the bound grows with the limit.
            let unused = max_segments * (MAX_ITEM - 1);
            assert!(engine.log.taken() >= max_segments * SEGMENT + unused);
            let more = load_item(&mut engine, sizes.len(), 32);
            if policy == EvictionPolicy::AllKeysClock {
                // Strings that were loaded go for it.
                assert_eq!(more, Ok(()));
                assert!(engine.eviction_stats().evicted_keys > 0);
            } else {
                assert_eq!(more, Err(LoadError::Store(StoreError::OutOfMemory)));
                assert_eq!(engine.len(), sizes.len());
            }
            engine.check_invariants();
        }
    }
}

/// A snapshot of a shard with a higher limit is refused if there is more in
/// it than the limit here, and has not taken more memory than any other by
/// then. With a policy it is loaded as far as it fits, and what was kept
/// loads again.
#[test]
fn a_snapshot_larger_than_the_limit_does_not_load() {
    let segments = if cfg!(miri) { 5 } else { 20 };
    let filled_with = |what| {
        let mut load = Load {
            rng: Rng(1),
            what,
            sizes: SPREAD,
            names: (segments * SEGMENT / 100) as u64,
        };
        let mut source = engine(2 * segments, EvictionPolicy::NoEviction);
        load.fill(&mut source, 2 * segments, 90);
        assert!(live(&source) > segments * SEGMENT);
        taken(&mut source)
    };

    let mut refused = engine(segments, EvictionPolicy::NoEviction);
    let error = load(&mut refused, &filled_with(What::Mixed)).unwrap_err();
    assert_eq!(error, LoadError::Store(StoreError::OutOfMemory));
    assert!(refused.log.taken() <= refused.log.most_loaded());
    assert!(live(&refused) > segments * SEGMENT - 2 * MAX_ITEM);

    // Only strings are evicted.
    let policy = EvictionPolicy::AllKeysClock;
    let mut evicting = engine(segments, policy);
    let most = load(&mut evicting, &filled_with(What::Strings)).unwrap();
    assert!(most <= evicting.log.most_loaded());
    assert!(evicting.eviction_stats().evicted_keys > 0);
    evicting.check_invariants();
    loads_again(&mut evicting, segments, policy, "what was kept");
}

/// Without a policy a shard above its limit answers reads, refuses what needs
/// room, and has nothing to do until something is deleted. Then the cleaner
/// brings it back under its limit, which it keeps from there on.
#[test]
fn a_shard_above_its_limit_is_a_full_one() {
    let max_segments = if cfg!(miri) { 5 } else { 20 };
    let limit = max_segments * SEGMENT;
    for policy in [EvictionPolicy::NoEviction, EvictionPolicy::VolatileClock] {
        // Nothing has a deadline, so this policy has nothing to evict.
        let (mut engine, sizes) = above_its_limit(max_segments, policy);
        let most = engine.log.most_loaded() + SEGMENT;
        comes_to_rest(&mut engine, 0);
        assert!(engine.over_limit());
        let mut left: Vec<usize> = (0..sizes.len()).collect();
        let mut rng = Rng(3);
        let new = b"a new key";
        while engine.over_limit() {
            let number = left.swap_remove(rng.below(left.len() as u64) as usize);
            let key = (number as u32).to_le_bytes();
            assert_eq!(engine.get(&key, 0), Some(&value_for(sizes[number])[..]));
            // Until there is less in it than its limit, it takes nothing.
            if left.len() + 1 == sizes.len() {
                let stored = write(&mut engine, |engine| {
                    Ok(engine.set(new, b"1", SetOptions::new(), 0)?)
                });
                assert!(!stored);
                // What takes no room goes on.
                let value = vec![8; value_for(sizes[number]).len()];
                engine.set(&key, &value, SetOptions::new(), 0).unwrap();
            }
            assert!(engine.del(&key, 0));
            comes_to_rest(&mut engine, 0);
            assert!(engine.log.taken() <= most);
            engine.check_invariants();
        }
        assert_eq!(engine.eviction_stats().evicted_keys, 0);
        assert_eq!(engine.len(), left.len());
        // It took no more deletes than that.
        assert!(live(&engine) > limit / 3);
        let mut stored = 0;
        for i in 0..10_000u32 {
            let key = [&new[..], &i.to_le_bytes()].concat();
            if !write(&mut engine, |engine| {
                Ok(engine.set(&key, &[1; 100], SetOptions::new(), 0)?)
            }) {
                break;
            }
            stored += 1;
            assert!(engine.log.taken() <= limit);
        }
        assert!(stored > 0);
        engine.check_invariants();
        comes_to_rest(&mut engine, 0);
        loads_again(&mut engine, max_segments, policy, "in the end");
    }
}

/// A command that writes several parts of a hash is refused as a whole above
/// the limit, also if the head has room for it and the limit for some of the
/// parts: nothing is left behind.
#[test]
#[cfg_attr(miri, ignore = "many fields, loaded many times")]
fn a_shard_above_its_limit_refuses_all_of_a_write() {
    let max_segments = 6;
    let mut source = engine_with(TINY, SMALL);
    let free = |engine: &Engine| engine.log_segments() * SEGMENT - engine.log_stats().live_bytes;
    let (stream, mut shard) = (0..)
        .find_map(|i| {
            let field = format!("field:{i}").into_bytes();
            source
                .hash_set(b"h", &[(&field, &field)], false, 0)
                .unwrap();
            if i < 100 {
                return None;
            }
            let stream = taken(&mut source);
            let mut shard = engine(max_segments, EvictionPolicy::NoEviction);
            load(&mut shard, &stream).unwrap();
            (free(&shard) > SEGMENT / 4 * 3).then_some((stream, shard))
        })
        .unwrap();
    // A block of its own takes the rest of the limit but for two parts.
    let rest = max_segments * SEGMENT - live(&shard) - 300;
    load_item(&mut shard, 0, rest).unwrap();
    shard.load_end().unwrap();
    assert!(shard.over_limit());

    let fields: Vec<Vec<u8>> = (0..12).map(|i| format!("new:{i}").into_bytes()).collect();
    let pairs: Vec<(&[u8], &[u8])> = fields.iter().map(|f| (&f[..], &[b'v'; 40][..])).collect();
    // What is at the end of a closed segment is no garbage.
    let used = |engine: &Engine| {
        let stats = engine.log_stats();
        (stats.live_bytes, stats.dead_bytes - stats.dead_tail_bytes)
    };
    let before = used(&shard);
    let refused = shard.hash_set(b"h", &pairs, false, 0);
    assert_eq!(refused, Err(StoreError::OutOfMemory.into()));
    assert_eq!(used(&shard), before);
    assert!(!write(&mut shard, |shard| shard.hash_set(b"h", &pairs, false, 0)));
    assert_eq!(used(&shard), before);
    shard.check_invariants();
    // What is in the way is the block.
    assert!(shard.del(&0u32.to_le_bytes(), 0));
    assert!(write(&mut shard, |shard| shard.hash_set(b"h", &pairs, false, 0)));
    assert!(records(&taken(&mut shard)).len() >= records(&stream).len());
    shard.check_invariants();
}

/// With a policy the same shard evicts: for a write that needs room, and ahead
/// of the next ones as soon as there has been a change, but not before.
/// Collections stay, and a shard with nothing else in it is at rest above its
/// limit.
#[test]
fn a_shard_above_its_limit_evicts() {
    let max_segments = if cfg!(miri) { 5 } else { 20 };
    let policy = EvictionPolicy::AllKeysClock;
    let (mut engine, sizes) = above_its_limit(max_segments, policy);
    assert!(write(&mut engine, |engine| {
        Ok(engine.set(b"new", &[1; 100], SetOptions::new(), 0)?)
    }));
    assert_eq!(engine.get(b"new", 0), Some(&[1; 100][..]));
    engine.check_invariants();

    let (mut engine, _) = above_its_limit(max_segments, policy);
    comes_to_rest(&mut engine, 0);
    assert!(engine.over_limit());
    assert_eq!(engine.eviction_stats().evicted_keys, 0);
    assert!(engine.del(&0u32.to_le_bytes(), 0));
    comes_to_rest(&mut engine, 0);
    assert!(!engine.over_limit());
    let evicted = engine.eviction_stats().evicted_keys as usize;
    assert!(0 < evicted && evicted < sizes.len() / 2 + 16, "{evicted}");
    engine.check_invariants();

    // About the same sizes, each the only member of a set.
    let mut engine = self::engine(max_segments, policy);
    for (number, size) in worst_order(max_segments * SEGMENT).into_iter().enumerate() {
        let key = (number as u32).to_le_bytes();
        let mut elements = Vec::new();
        element::encode(&mut elements, &vec![b'm'; size - item_size(4, 4, false)]);
        let entry = Entry::Packed {
            kind: Kind::Set,
            key: &key,
            elements: &elements,
            deadline_ms: None,
        };
        engine.load(entry, 0).unwrap();
    }
    engine.load_end().unwrap();
    assert!(engine.over_limit());
    comes_to_rest(&mut engine, 0);
    assert!(engine.over_limit());
    assert!(!write(&mut engine, |engine| {
        Ok(engine.set(b"new", &[1; 100], SetOptions::new(), 0)?)
    }));
    comes_to_rest(&mut engine, 0);
    assert_eq!(engine.eviction_stats().evicted_keys, 0);
    engine.check_invariants();
}
