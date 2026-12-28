//! Snapshots taken while the engine is being written to.
//!
//! The model tests run a random sequence of operations on an [`Engine`] and
//! on the [`HashMapStore`] model, with steps of the expiry sweep and of the
//! log cleaner in between, start snapshots at random moments and advance
//! them in random steps between the operations. Whatever happened in
//! the meantime, the records of a snapshot must be exactly the keys the
//! model held, and that were live, at the moment the snapshot began.

use std::collections::HashMap;

use crate::engine::{Config, Engine};
use crate::index::IndexConfig;
use crate::log::MAX_ITEM;
use crate::snapshot::{self, record_len};
use crate::{
    HashMapStore, KeyExpiry, SetCondition, SetExpiry, SetOptions, ShardStore, SnapshotProgress,
};

/// SplitMix64.
pub(crate) struct Rng(pub(crate) u64);

impl Rng {
    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub(crate) fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }

    pub(crate) fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }
}

/// Tiny index and log segments: a few hundred keys go through growth,
/// splits, rebases, the depth limit, shrinking, log segment turnover and
/// cleaning.
const TINY: Config = Config {
    segment_size: 4096,
    max_segments: usize::MAX,
    index: IndexConfig {
        min_groups: 1,
        max_groups: 2,
        max_depth: 6,
        max_rel_depth: 2,
    },
};

/// Key `id`: mostly short, some at the 255/256 boundary of the compact item
/// header, some large items on their own.
fn key_bytes(id: u64) -> Vec<u8> {
    let len = match id % 53 {
        1 => 255,
        2 => 256,
        3 => MAX_ITEM + 50,
        other => 3 + other as usize % 30,
    };
    let mut key = vec![b'k'; len];
    key[len - 3..].copy_from_slice(&[id as u8, (id >> 8) as u8, (id >> 16) as u8]);
    key
}

type Image = HashMap<Vec<u8>, (Vec<u8>, Option<u64>)>;

/// What a snapshot begun at `now` must contain: the model's keys that are
/// live at that moment.
fn image_of(model: &HashMapStore, now: u64) -> Image {
    model
        .entries()
        .filter(|(_, _, deadline)| deadline.is_none_or(|d| now <= d))
        .map(|(key, value, deadline)| (key.to_vec(), (value.to_vec(), deadline)))
        .collect()
}

/// A snapshot in progress, as its consumer sees it.
pub(crate) struct Taking {
    expected: Image,
    began_at: u64,
    stream: Vec<u8>,
    pub(crate) complete: bool,
}

impl Taking {
    pub(crate) fn begin(engine: &mut Engine, model: &HashMapStore, now: u64) -> Self {
        engine.snapshot_begin(now);
        Self {
            expected: image_of(model, now),
            began_at: now,
            stream: Vec::new(),
            complete: false,
        }
    }

    pub(crate) fn drain(&mut self, engine: &mut Engine) {
        let mut buffer = Vec::new();
        engine.snapshot_swap_buffer(&mut buffer);
        self.stream.extend_from_slice(&buffer);
        assert_eq!(engine.snapshot_buffered(), 0);
    }

    /// Finishes the walk, ends the snapshot and checks the stream.
    pub(crate) fn finish(mut self, engine: &mut Engine, config: Config, context: &str) {
        while !self.complete {
            self.complete = engine.snapshot_step(64) == SnapshotProgress::Complete;
        }
        let records = engine.snapshot_records();
        self.drain(engine);
        engine.snapshot_end();
        assert!(!engine.snapshot_active());
        assert_eq!(engine.memory_usage().snapshot, 0);

        let mut image = Image::new();
        for record in snapshot::records(&self.stream) {
            let record = record.unwrap_or_else(|error| panic!("{context}: {error}"));
            let previous = image.insert(
                record.key.to_vec(),
                (record.value.to_vec(), record.deadline_ms),
            );
            assert!(
                previous.is_none(),
                "{context}: a key is in the snapshot twice"
            );
        }
        assert_eq!(image.len() as u64, records, "{context}: record count");
        if image != self.expected {
            let missing = self
                .expected
                .keys()
                .filter(|key| !image.contains_key(*key))
                .count();
            let unexpected = image
                .keys()
                .filter(|key| !self.expected.contains_key(*key))
                .count();
            let changed = image
                .iter()
                .filter(|(key, entry)| self.expected.get(*key).is_some_and(|e| e != *entry))
                .count();
            panic!(
                "{context}: the snapshot is not the state at its start: {missing} keys missing, \
                 {unexpected} unexpected, {changed} with another value or deadline (of {})",
                self.expected.len()
            );
        }

        // Loading it gives a store that answers like the model did.
        let mut loaded = Engine::with_config(config);
        for record in snapshot::records(&self.stream) {
            let record = record.unwrap();
            let expiry = record.deadline_ms.map_or(SetExpiry::Never, SetExpiry::At);
            let options = SetOptions {
                condition: SetCondition::IfAbsent,
                expiry,
            };
            loaded
                .set(record.key, record.value, options, self.began_at)
                .unwrap();
        }
        assert_eq!(loaded.len(), self.expected.len(), "{context}");
        for (key, (value, deadline)) in &self.expected {
            assert_eq!(
                loaded.get(key, self.began_at),
                Some(&value[..]),
                "{context}"
            );
            let expiry = deadline.map_or(KeyExpiry::Never, KeyExpiry::At);
            assert_eq!(loaded.expiry(key, self.began_at), expiry, "{context}");
        }
        loaded.check_invariants();
    }
}

/// One random run: `ops` operations on `keys` distinct keys, with snapshots
/// started, advanced and finished at random points in between: about
/// `snapshots` of them, give or take a factor of four. Returns how many
/// were taken.
fn run(seed: u64, config: Config, keys: u64, ops: usize, snapshots: u64) -> u64 {
    let mut rng = Rng(seed);
    let mut engine = Engine::with_config(config);
    let mut model = HashMapStore::new();
    let mut now = 1_000u64;
    let mut taking: Option<Taking> = None;
    let mut taken = 0;
    // How eager the snapshot is: from "a segment every few operations" to
    // "hardly ever", which leaves most keys that change to be copied ahead
    // of their change.
    let step_one_in = [1, 3, 20, 400][rng.below(4) as usize];
    let begin_one_in = (ops as u64 / snapshots).max(1) * [1, 2, 8][rng.below(3) as usize] / 2;
    // A few seeds start close to the point where the snapshot numbers wrap.
    if seed.is_multiple_of(5) {
        engine.set_snapshot_epoch(u16::MAX - 2);
    }

    for step in 0..ops {
        let context = format!("seed {seed}, operation {step}");
        // The snapshot's side of things.
        match &mut taking {
            None => {
                if rng.one_in(begin_one_in) {
                    taking = Some(Taking::begin(&mut engine, &model, now));
                    taken += 1;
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
                if (snapshot.complete && rng.one_in(4)) || rng.one_in(begin_one_in * 4) {
                    taking.take().unwrap().finish(&mut engine, config, &context);
                }
            }
        }

        // The store's side.
        let id = if rng.one_in(2) {
            rng.below(24)
        } else {
            rng.below(keys)
        };
        let key = key_bytes(id);
        let expiry = match rng.below(10) {
            0..3 => SetExpiry::Never,
            3..7 => SetExpiry::At(now + rng.below(60)),
            7 => SetExpiry::At(now - 1 - rng.below(5)),
            _ => SetExpiry::Keep,
        };
        match rng.below(25) {
            0..8 => {
                let len = match rng.below(16) {
                    0 => MAX_ITEM - 64 + rng.below(128) as usize,
                    1 => 65_500 + rng.below(100) as usize,
                    2 => 448 + rng.below(128) as usize,
                    _ => rng.below(96) as usize,
                };
                let value = vec![rng.next() as u8; len];
                let condition = match rng.below(6) {
                    0..3 => SetCondition::Always,
                    3..5 => SetCondition::IfAbsent,
                    _ => SetCondition::IfPresent,
                };
                let options = SetOptions { condition, expiry };
                assert_eq!(
                    engine.set(&key, &value, options, now),
                    model.set(&key, &value, options, now),
                    "{context}"
                );
            }
            8..11 => assert_eq!(engine.get(&key, now), model.get(&key, now), "{context}"),
            11..14 => assert_eq!(engine.del(&key, now), model.del(&key, now), "{context}"),
            14 => assert_eq!(
                engine.expiry(&key, now),
                model.expiry(&key, now),
                "{context}"
            ),
            15..18 => assert_eq!(
                engine.set_expiry(&key, expiry, now),
                model.set_expiry(&key, expiry, now),
                "{context}"
            ),
            18..20 => {
                let budget = [1, 30, 300, 5_000][rng.below(4) as usize];
                engine.sweep(budget, now);
                model.sweep(usize::MAX, now);
            }
            20..23 => {
                // The cleaner moves items in the log, and drops expired
                // ones, whether or not a snapshot has serialized them.
                let budget = [1, 64, 600, 100_000][rng.below(4) as usize];
                engine.clean(budget, now);
                model.sweep(usize::MAX, now);
            }
            _ => now += rng.below(25),
        }
        assert!(engine.len() >= model.len(), "{context}");
        if step % 97 == 0 {
            engine.check_invariants();
        }
    }

    if let Some(snapshot) = taking {
        snapshot.finish(&mut engine, config, &format!("seed {seed}, at the end"));
    }
    engine.check_invariants();
    // The store itself is none the worse for it.
    for id in 0..keys {
        let key = key_bytes(id);
        assert_eq!(engine.get(&key, now), model.get(&key, now), "seed {seed}");
        assert_eq!(
            engine.expiry(&key, now),
            model.expiry(&key, now),
            "seed {seed}"
        );
    }
    assert_eq!(engine.len(), model.len());
    taken
}

#[test]
fn key_universe_is_distinct() {
    let mut keys: Vec<Vec<u8>> = (0..5_000).map(key_bytes).collect();
    keys.sort();
    keys.dedup();
    assert_eq!(keys.len(), 5_000);
}

/// Tiny segments: every few writes grow, split or shrink a segment while a
/// snapshot is under way.
#[test]
fn snapshot_is_the_state_at_its_start_tiny_config() {
    let (seeds, ops) = if cfg!(miri) { (3, 250) } else { (300, 4_000) };
    let taken: u64 = (0..seeds).map(|seed| run(seed, TINY, 500, ops, 16)).sum();
    assert!(taken >= 4 * seeds, "only {taken} snapshots were taken");
}

/// The default configuration, with enough keys for segments to reach their
/// full size and split.
#[test]
#[cfg_attr(miri, ignore = "writes 20000 keys per seed")]
fn snapshot_is_the_state_at_its_start_default_config() {
    let taken: u64 = (1_000..1_012)
        .map(|seed| run(seed, Config::default(), 20_000, 40_000, 4))
        .sum();
    assert!(taken >= 12, "only {taken} snapshots were taken");
}

#[test]
fn keys_that_expired_before_the_snapshot_began_are_left_out() {
    for config in [Config::default(), TINY] {
        let mut engine = Engine::with_config(config);
        for i in 0..300u32 {
            let options = match i % 3 {
                0 => SetOptions::new(),
                1 => SetOptions::new().expire_at(100),
                _ => SetOptions::new().expire_at(200),
            };
            engine.set(&i.to_le_bytes(), b"value", options, 0).unwrap();
        }
        // Nobody has looked at the keys since they expired: they are still
        // stored, but they are not part of the image.
        engine.snapshot_begin(101);
        assert_eq!(engine.len(), 300);
        while engine.snapshot_step(16) == SnapshotProgress::Walking {}
        let mut stream = Vec::new();
        engine.snapshot_swap_buffer(&mut stream);
        engine.snapshot_end();
        let mut ids: Vec<u32> = snapshot::records(&stream)
            .map(|record| {
                let record = record.unwrap();
                let id = u32::from_le_bytes(record.key.try_into().unwrap());
                let deadline = (id % 3 == 2).then_some(200);
                assert_eq!(
                    (record.value, record.deadline_ms),
                    (&b"value"[..], deadline)
                );
                id
            })
            .collect();
        ids.sort_unstable();
        let expected: Vec<u32> = (0..300).filter(|i| i % 3 != 1).collect();
        assert_eq!(ids, expected);
        // A deadline that is reached exactly at the start is still live.
        engine.snapshot_begin(200);
        while engine.snapshot_step(1_000) == SnapshotProgress::Walking {}
        assert_eq!(engine.snapshot_records(), 200);
        engine.snapshot_end();
    }
}

#[test]
fn an_abandoned_snapshot_leaves_no_trace_in_the_next_one() {
    let mut engine = Engine::with_config(TINY);
    for i in 0..200u32 {
        engine
            .set(&i.to_le_bytes(), b"old", SetOptions::new(), 0)
            .unwrap();
    }
    engine.snapshot_begin(0);
    engine.snapshot_step(40);
    assert!(engine.snapshot_buffered() > 0);
    engine.snapshot_end();
    assert_eq!(engine.snapshot_buffered(), 0);
    assert_eq!(engine.snapshot_records(), 0);

    for i in 0..200u32 {
        engine
            .set(&i.to_le_bytes(), b"new", SetOptions::new(), 0)
            .unwrap();
    }
    engine.snapshot_begin(0);
    while engine.snapshot_step(40) == SnapshotProgress::Walking {}
    let mut stream = Vec::new();
    engine.snapshot_swap_buffer(&mut stream);
    engine.snapshot_end();
    assert_eq!(snapshot::records(&stream).count(), 200);
    assert!(snapshot::records(&stream).all(|record| record.unwrap().value == b"new"));
}

#[test]
fn bytes_handed_in_with_a_buffer_stay_in_front_of_the_records() {
    let mut engine = Engine::new();
    engine.set(b"k", b"v", SetOptions::new(), 0).unwrap();
    engine.snapshot_begin(0);
    let mut buffer = b"header".to_vec();
    engine.snapshot_swap_buffer(&mut buffer);
    assert!(buffer.is_empty());
    assert_eq!(engine.snapshot_buffered(), 6);
    assert_eq!(engine.snapshot_step(1), SnapshotProgress::Complete);
    engine.snapshot_swap_buffer(&mut buffer);
    engine.snapshot_end();
    assert_eq!(&buffer[..6], b"header");
    let records: Vec<_> = snapshot::records(&buffer[6..])
        .map(Result::unwrap)
        .collect();
    assert_eq!(records.len(), 1);
    assert_eq!((records[0].key, records[0].value), (&b"k"[..], &b"v"[..]));
}

#[test]
#[should_panic(expected = "already in progress")]
fn a_second_snapshot_cannot_begin_while_one_is_in_progress() {
    let mut engine = Engine::new();
    engine.snapshot_begin(0);
    engine.snapshot_begin(0);
}

/// The memory a snapshot needs is a buffer of a few segments' worth of
/// records, whatever the size of the store and however hard it is written to
/// meanwhile, as long as the consumer takes the buffer when it passes a
/// limit.
#[test]
#[cfg_attr(miri, ignore = "loads 400K keys")]
fn snapshot_memory_is_bounded_by_a_few_segments_not_by_the_store() {
    const KEYS: u64 = 400_000;
    /// The consumer takes the buffer once it holds more than this.
    const LIMIT: usize = 256 * 1024;
    /// One walk step: a full-size segment of the default configuration.
    const STEP_SLOTS: usize = 4096;
    const VALUE: [u8; 32] = [0x5A; 32];

    fn key(i: u64) -> [u8; 16] {
        let mut key = [0u8; 16];
        key[..8].copy_from_slice(&i.to_le_bytes());
        key[8..].copy_from_slice(&i.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes());
        key
    }

    let mut engine = Engine::new();
    for i in 0..KEYS {
        let options = SetOptions::new().expire_at(1_000_000 + i % 1_000);
        engine.set(&key(i), &VALUE, options, 0).unwrap();
    }
    let before = engine.memory_usage();
    assert_eq!(before.snapshot, 0);

    // The most records one segment can hold (7 of 8 slots of 512 groups).
    // A walk step stops once it has dealt with `STEP_SLOTS` slots, so it
    // adds less than two such segments; a write adds one record at most.
    let segment = 512 * 7 * record_len(16, VALUE.len(), true);
    // A `Vec` that grows by doubling holds at most twice what was put in.
    let bound = 2 * (LIMIT + 2 * segment) + 1024;

    let mut rng = Rng(42);
    let mut taken = 0usize;
    let mut records = 0u64;
    let mut peak = 0;
    let mut spare = Vec::new();
    let mut take = |engine: &mut Engine, spare: &mut Vec<u8>| {
        engine.snapshot_swap_buffer(spare);
        taken += spare.len();
        records += snapshot::records(spare).count() as u64;
        spare.clear();
    };

    engine.snapshot_begin(0);
    let mut complete = false;
    let mut writes = 0u64;
    let mut cleaned = 0usize;
    while !complete {
        // Sixteen writes to random keys for every walk step: many keys are
        // serialized ahead of a write, not by the walk.
        for _ in 0..16 {
            if engine.snapshot_buffered() > LIMIT {
                take(&mut engine, &mut spare);
            }
            let k = key(rng.below(KEYS));
            match rng.below(4) {
                0 => {
                    engine.del(&k, 0);
                }
                1 => {
                    engine.set_expiry(&k, SetExpiry::Never, 0).unwrap();
                }
                2 => {
                    engine
                        .set(&key(KEYS + writes), &VALUE, SetOptions::new(), 0)
                        .unwrap();
                }
                _ => {
                    engine.set(&k, b"changed", SetOptions::new(), 0).unwrap();
                }
            }
            writes += 1;
            peak = peak.max(engine.memory_usage().snapshot);
        }
        // The deletes and rewrites above leave garbage in the log. A
        // cleaner step moves items, which adds nothing to the buffer.
        if engine.snapshot_buffered() > LIMIT {
            take(&mut engine, &mut spare);
        }
        cleaned += engine.clean(64 * 1024, 0).relocated;
        peak = peak.max(engine.memory_usage().snapshot);
        if engine.snapshot_buffered() <= LIMIT {
            complete = engine.snapshot_step(STEP_SLOTS) == SnapshotProgress::Complete;
            peak = peak.max(engine.memory_usage().snapshot);
        }
    }
    take(&mut engine, &mut spare);
    assert_eq!(records, engine.snapshot_records());
    engine.snapshot_end();

    // Every key of the start is in the stream, changed or deleted since or
    // not.
    assert_eq!(records, KEYS);
    assert_eq!(taken, KEYS as usize * record_len(16, VALUE.len(), true));
    println!(
        "{KEYS} keys, {taken} bytes of records, {writes} writes and {cleaned} items moved by the \
         cleaner meanwhile: the buffer peaked at {peak} bytes (bound {bound})"
    );
    assert!(
        peak <= bound,
        "the buffer reached {peak} bytes, over {bound}"
    );
    assert!(peak > 0);
    // The bound is a small fraction of the store and of the stream.
    assert!(bound * 10 < taken, "{bound} against {taken}");
    assert!(bound * 10 < before.total());
    assert_eq!(engine.memory_usage().snapshot, 0);
    engine.check_invariants();
}

/// A change to a key during a snapshot costs one record, that key's, and
/// not its index segment: overwriting, deleting and re-deadlining every key
/// of a large store before the walk has begun adds exactly one record per
/// key, and the walk then has nothing left to add for them.
#[test]
fn a_change_copies_one_key_not_its_segment() {
    let keys: u64 = if cfg!(miri) { 300 } else { 50_000 };
    let mut engine = Engine::new();
    let mut model = HashMapStore::new();
    let key = |i: u64| format!("key:{i:08}").into_bytes();
    for i in 0..keys {
        let options = SetOptions::new().expire_at(10_000 + i);
        engine.set(&key(i), &[1; 32], options, 0).unwrap();
        model.set(&key(i), &[1; 32], options, 0).unwrap();
    }
    let record = record_len(12, 32, true);
    let mut snapshot = Taking::begin(&mut engine, &model, 5);
    let mut rng = Rng(7);
    let mut added = 0u64;
    for i in 0..keys {
        let before = engine.snapshot_buffered();
        let k = key(i);
        match rng.below(5) {
            0 => assert!(engine.del(&k, 5)),
            1 => assert!(engine.set_expiry(&k, SetExpiry::At(20_000), 5).unwrap()),
            2 => assert!(engine.set_expiry(&k, SetExpiry::Never, 5).unwrap()),
            3 => {
                // The same size: written in place.
                engine
                    .set(&k, &[2; 32], SetOptions::new().expire_at(1), 5)
                    .unwrap();
            }
            _ => {
                engine.set(&k, b"short", SetOptions::new(), 5).unwrap();
            }
        }
        // A second change to the same key copies nothing more.
        engine.set(&k, b"again", SetOptions::new(), 5).unwrap();
        // Nor does a key that did not exist when the snapshot began.
        engine
            .set(&key(keys + i), b"new", SetOptions::new(), 5)
            .unwrap();
        assert_eq!(engine.snapshot_buffered() - before, record, "key {i}");
        added += 1;
        if engine.snapshot_buffered() > 1 << 16 {
            snapshot.drain(&mut engine);
        }
    }
    assert_eq!(engine.snapshot_copied(), added);
    assert_eq!(engine.snapshot_records(), added);
    // The walk finds every key of the start already copied.
    while !snapshot.complete {
        snapshot.complete = engine.snapshot_step(4096) == SnapshotProgress::Complete;
    }
    assert_eq!(engine.snapshot_records(), keys);
    engine.check_invariants();
    snapshot.finish(&mut engine, Config::default(), "every key changed");
}

/// When the 16-bit snapshot numbers wrap around, items written during the
/// snapshot that last had number 1 must not pass for items written during
/// the new snapshot number 1.
#[test]
fn items_written_long_ago_are_not_mistaken_after_the_numbers_wrap() {
    let keys: u64 = if cfg!(miri) { 100 } else { 2_000 };
    let mut engine = Engine::with_config(TINY);
    let mut model = HashMapStore::new();
    // Snapshot number 1, during which every key is written.
    engine.snapshot_begin(0);
    for i in 0..keys {
        let k = key_bytes(i);
        engine.set(&k, b"v", SetOptions::new(), 0).unwrap();
        model.set(&k, b"v", SetOptions::new(), 0).unwrap();
    }
    engine.snapshot_end();
    // 65,535 snapshots later the numbers wrap and this is number 1 again.
    engine.set_snapshot_epoch(u16::MAX);
    Taking::begin(&mut engine, &model, 0).finish(&mut engine, TINY, "after the wrap");
    // And the next one is number 2.
    Taking::begin(&mut engine, &model, 0).finish(&mut engine, TINY, "after the wrap, again");
}
