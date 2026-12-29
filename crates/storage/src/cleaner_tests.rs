//! The log and its cleaner under random workloads.
//!
//! The model tests run a random sequence of writes, overwrites of the same
//! and of another size, deletes, deadline changes, sweep steps, cleaner
//! steps and snapshot steps on an [`Engine`] and on the [`HashMapStore`]
//! model. After **every** step:
//!
//! * every key of the universe reads back as the model says (value and
//!   deadline, or absent);
//! * every index entry points at a well-formed entry of the log, no two at
//!   the same one, and the live bytes counted per log segment equal a
//!   recount from the index ([`Engine::check_invariants`]).
//!
//! A snapshot taken along the way must be the state at its start, whatever
//! the cleaner moved or dropped meanwhile.

use crate::engine::{CleanStep, Config, Engine};
use crate::index::IndexConfig;
use crate::item::item_size;
use crate::snapshot_tests::{Rng, Taking};
use crate::{
    HashMapStore, SetCondition, SetExpiry, SetOptions, SetOutcome, ShardStore, SnapshotProgress,
    StoreError,
};

/// 4 KiB log segments (items over 512 bytes are large items) and tiny index
/// segments: a few hundred small keys fill, close, clean and release log
/// segments all the time.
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

/// Key `id`: mostly short, a few long, one in 31 a large item on its own.
fn key_bytes(id: u64) -> Vec<u8> {
    let len = match id % 31 {
        1 => 255,
        2 => 256,
        3 => 700,
        other => 3 + other as usize % 20,
    };
    let mut key = vec![b'k'; len];
    key[len - 3..].copy_from_slice(&[id as u8, (id >> 8) as u8, (id >> 16) as u8]);
    key
}

/// What a run did, to check that it did reach what it is meant to test.
#[derive(Default)]
struct Totals {
    cleaned: CleanStep,
    /// Overwrites that had to keep the log exactly as it was.
    in_place: usize,
    snapshots: u64,
}

impl Totals {
    fn add(&mut self, step: CleanStep) {
        self.cleaned.relocated += step.relocated;
        self.cleaned.expired += step.expired;
        self.cleaned.segments_freed += step.segments_freed;
    }

    fn merge(&mut self, other: &Totals) {
        self.add(other.cleaned);
        self.in_place += other.in_place;
        self.snapshots += other.snapshots;
    }
}

/// Every key of the universe reads back as the model says, and the log and
/// the index agree with each other.
fn verify(engine: &Engine, model: &HashMapStore, keys: &[Vec<u8>], now: u64, context: &str) {
    for key in keys {
        assert_eq!(
            engine.peek_entry(key, now),
            model.peek_entry(key, now),
            "{context}: key {:?}",
            &key[key.len() - 3..]
        );
    }
    engine.check_invariants();
}

/// One random run of `ops` steps on `keys` keys, verified every
/// `verify_every` steps, with about `snapshots` snapshots taken along the
/// way (give or take a factor of four).
fn run(
    seed: u64,
    config: Config,
    keys: u64,
    ops: usize,
    verify_every: usize,
    snapshots: u64,
) -> Totals {
    let mut rng = Rng(seed);
    let mut engine = Engine::with_config(config);
    let mut model = HashMapStore::new();
    let universe: Vec<Vec<u8>> = (0..keys).map(key_bytes).collect();
    let mut now = 1_000u64;
    let mut taking: Option<Taking> = None;
    let mut totals = Totals::default();
    // From a cleaner that runs all the time to one that hardly ever does,
    // which lets the garbage pile up.
    let clean_weight = [2, 8, 8, 20][rng.below(4) as usize];
    let snapshot_one_in = (ops as u64 / snapshots).max(1) * [1, 2, 8][rng.below(3) as usize] / 2;
    let step_one_in = [1, 3, 20][rng.below(3) as usize];
    // Value lengths that repeat, so that an overwrite often has exactly the
    // size of what it replaces, around the largest item of the tiny log, and
    // far above it.
    let lengths = [
        0usize, 1, 8, 8, 20, 20, 64, 100, 100, 200, 440, 470, 500, 530, 3_000,
    ];

    for step in 0..ops {
        let context = format!("seed {seed}, step {step}");

        // The snapshot's side of things.
        match &mut taking {
            None => {
                if rng.one_in(snapshot_one_in) {
                    taking = Some(Taking::begin(&mut engine, &model, now));
                    totals.snapshots += 1;
                }
            }
            Some(snapshot) => {
                if !snapshot.complete && rng.one_in(step_one_in) {
                    let budget = [1, 8, 64, 100_000][rng.below(4) as usize];
                    snapshot.complete = engine.snapshot_step(budget) == SnapshotProgress::Complete;
                }
                if rng.one_in(5) {
                    snapshot.drain(&mut engine);
                }
                if (snapshot.complete && rng.one_in(4)) || rng.one_in(snapshot_one_in * 2) {
                    taking.take().unwrap().finish(&mut engine, config, &context);
                }
            }
        }

        // The store's side.
        let id = if rng.one_in(3) {
            rng.below(12)
        } else {
            rng.below(keys)
        };
        let key = &universe[id as usize];
        let expiry = match rng.below(10) {
            0..3 => SetExpiry::Never,
            3..7 => SetExpiry::At(now + rng.below(80)),
            7 => SetExpiry::At(now - 1 - rng.below(5)),
            _ => SetExpiry::Keep,
        };
        match rng.below(30 + clean_weight) {
            0..8 => {
                let len = lengths[rng.below(lengths.len() as u64) as usize];
                let value = vec![rng.next() as u8; len];
                let condition = match rng.below(6) {
                    0..4 => SetCondition::Always,
                    4 => SetCondition::IfAbsent,
                    _ => SetCondition::IfPresent,
                };
                let options = SetOptions { condition, expiry };
                assert_eq!(
                    engine.set(key, &value, options, now),
                    model.set(key, &value, options, now),
                    "{context}"
                );
            }
            8..13 => {
                // An overwrite that keeps the size of the item, like a
                // counter that keeps its number of digits: it must be done
                // in place, so the log is byte for byte as large as before.
                let old = model.peek_entry(key, now).map(|(value, deadline)| {
                    (
                        value.len(),
                        item_size(key.len(), value.len(), deadline.is_some()),
                    )
                });
                let keep = SetOptions {
                    condition: SetCondition::Always,
                    expiry: SetExpiry::Keep,
                };
                let value = vec![rng.next() as u8; old.map_or(8, |(len, _)| len)];
                let before = (engine.log_stats(), engine.memory_usage());
                assert_eq!(
                    engine.set(key, &value, keep, now),
                    Ok(SetOutcome::Stored),
                    "{context}"
                );
                model.set(key, &value, keep, now).unwrap();
                // (With a snapshot in progress the buffer may grow: the
                // index segment is serialized before the first change.)
                if old.is_some() && taking.is_none() {
                    assert_eq!(
                        (engine.log_stats(), engine.memory_usage()),
                        before,
                        "{context}: an overwrite of the same size changed the log"
                    );
                    totals.in_place += 1;
                }
            }
            13..16 => assert_eq!(engine.del(key, now), model.del(key, now), "{context}"),
            16..21 => {
                // A deadline that replaces a deadline is written in place
                // too.
                let in_place = matches!(expiry, SetExpiry::At(_))
                    && matches!(model.peek_entry(key, now), Some((_, Some(_))))
                    && taking.is_none();
                let before = (engine.log_stats(), engine.memory_usage());
                assert_eq!(
                    engine.set_expiry(key, expiry, now),
                    model.set_expiry(key, expiry, now),
                    "{context}"
                );
                if in_place {
                    assert_eq!(
                        (engine.log_stats(), engine.memory_usage()),
                        before,
                        "{context}: a new deadline changed the log"
                    );
                    totals.in_place += 1;
                }
            }
            21..24 => assert_eq!(
                engine.get(key, now).map(<[u8]>::to_vec),
                model.get(key, now).map(<[u8]>::to_vec),
                "{context}"
            ),
            24..26 => {
                let budget = [1, 30, 300, 5_000][rng.below(4) as usize];
                engine.sweep(budget, now);
                model.sweep(usize::MAX, now);
            }
            26..30 => now += rng.below(25),
            _ => {
                let before = engine.len();
                let cleaned = if rng.one_in(12) {
                    engine.clean_to_quiescence(700, now)
                } else {
                    let budget = [1, 64, 300, 4_096, 100_000][rng.below(5) as usize];
                    engine.clean(budget, now)
                };
                // The cleaner removes nothing but the expired keys it
                // reports.
                assert_eq!(engine.len(), before - cleaned.expired, "{context}");
                totals.add(cleaned);
                // The model lets go of its expired keys all at once.
                model.sweep(usize::MAX, now);
            }
        }
        // Whatever the engine has not come across yet is still counted.
        assert!(engine.len() >= model.len(), "{context}");
        if step % verify_every == 0 {
            verify(&engine, &model, &universe, now, &context);
        }
    }

    if let Some(snapshot) = taking {
        snapshot.finish(&mut engine, config, &format!("seed {seed}, at the end"));
    }
    verify(
        &engine,
        &model,
        &universe,
        now,
        &format!("seed {seed}, at the end"),
    );

    // Cleaned to the end, the log holds little more than what is live.
    engine.clean_to_quiescence(4_096, now);
    assert!(!engine.clean_pending());
    verify(
        &engine,
        &model,
        &universe,
        now,
        &format!("seed {seed}, cleaned"),
    );
    let stats = engine.log_stats();
    let held = engine.log_segments() * config.segment_size;
    assert!(
        stats.dead_bytes <= (held / 5).max(config.segment_size) + 2 * config.segment_size,
        "seed {seed}: {stats:?} with {held} bytes held"
    );
    totals
}

fn tiny_runs(seeds: std::ops::Range<u64>, ops: usize, verify_every: usize) {
    let count = seeds.end - seeds.start;
    let mut totals = Totals::default();
    for seed in seeds {
        totals.merge(&run(seed, TINY, 120, ops, verify_every, 24));
    }
    println!(
        "{count} seeds of {ops} steps: {} items moved, {} expired keys dropped and {} segments \
         freed by the cleaner; {} overwrites in place; {} snapshots",
        totals.cleaned.relocated,
        totals.cleaned.expired,
        totals.cleaned.segments_freed,
        totals.in_place,
        totals.snapshots
    );
    if !cfg!(miri) {
        // The runs did reach what they are meant to test.
        assert!(totals.cleaned.relocated > 50 * count as usize);
        assert!(totals.cleaned.segments_freed > 5 * count as usize);
        assert!(totals.cleaned.expired > count as usize);
        assert!(totals.in_place > 50 * count as usize);
        assert!(totals.snapshots > 4 * count);
    }
}

/// Tiny segments, every step verified (under Miri, where a verification
/// takes seconds, every fiftieth).
#[test]
fn log_and_cleaner_match_the_model_tiny_config() {
    if cfg!(miri) {
        tiny_runs(0..2, 300, 50);
    } else {
        tiny_runs(0..60, 2_000, 1);
    }
}

/// The same with many more seeds.
///
/// Ignored by default because it takes minutes in a debug build. CI runs it
/// in release mode:
///
/// ```sh
/// cargo test -p shardcoredb-storage --release -- --ignored --nocapture many_seeds
/// ```
#[test]
#[ignore = "2000 seeds; run in release mode"]
fn log_and_cleaner_match_the_model_many_seeds() {
    tiny_runs(10_000..12_000, 3_000, 1);
}

/// The default configuration: 1 MiB segments and full-size index segments,
/// with enough data for the cleaner to have segments to choose from.
#[test]
#[cfg_attr(miri, ignore = "writes megabytes per seed")]
fn log_and_cleaner_match_the_model_default_config() {
    let mut totals = Totals::default();
    for seed in 2_000..2_003 {
        totals.merge(&run(seed, Config::default(), 30_000, 200_000, 20_000, 6));
    }
    println!(
        "{} items moved, {} expired keys dropped and {} segments freed by the cleaner; {} \
         overwrites in place; {} snapshots",
        totals.cleaned.relocated,
        totals.cleaned.expired,
        totals.cleaned.segments_freed,
        totals.in_place,
        totals.snapshots
    );
    assert!(totals.cleaned.relocated > 10_000);
    assert!(totals.cleaned.segments_freed >= 6);
    assert!(totals.in_place > 10_000);
    assert!(totals.snapshots >= 3);
}

fn key(i: u32) -> [u8; 16] {
    let mut key = *b"key:000000000000";
    key[4..].copy_from_slice(format!("{i:012}").as_bytes());
    key
}

/// A cleaner step does a bounded amount of work, and steps add up to the
/// whole job.
#[test]
fn a_cleaner_step_is_bounded_by_its_budget() {
    let n = if cfg!(miri) { 600 } else { 20_000 };
    let mut engine = Engine::with_config(TINY);
    for i in 0..n {
        engine.set(&key(i), &[7; 40], SetOptions::new(), 0).unwrap();
    }
    // Delete three keys of four: 64-byte items, so every segment is left
    // with a quarter of its entries.
    for i in (0..n).filter(|i| i % 4 != 0) {
        assert!(engine.del(&key(i), 0));
    }
    assert!(engine.clean_pending());
    let before = engine.memory_usage().log;
    let mut steps = 0;
    loop {
        let step = engine.clean(640, 0);
        // 640 bytes of budget are ten 64-byte entries.
        assert!(step.relocated <= 10, "{step:?}");
        assert_eq!(step.expired, 0);
        steps += 1;
        if !step.pending {
            break;
        }
    }
    assert!(steps > n as usize / 40, "the job took only {steps} steps");
    engine.check_invariants();
    // A quarter of the bytes are live; the cleaner stops with up to a
    // segment's worth of garbage left, which counts in a log this small.
    let after = engine.memory_usage().log;
    assert!(
        after < before * 3 / 5,
        "{after} bytes of log after {before}"
    );
    for i in 0..n {
        let expected = (i % 4 == 0).then_some(&[7u8; 40][..]);
        assert_eq!(engine.get(&key(i), 0), expected);
    }
}

/// Segments in which everything has expired are emptied by walking them:
/// the index sweep is not needed, and nothing is copied.
#[test]
fn segments_of_expired_items_are_emptied_without_a_sweep() {
    // Enough keys for each generation to fill several segments.
    let configs: &[(Config, u32)] = if cfg!(miri) {
        &[(TINY, 200)]
    } else {
        &[(Config::default(), 60_000), (TINY, 20_000)]
    };
    for &(config, n) in configs {
        let mut engine = Engine::with_config(config);
        // A generation that expires at 100 or shortly before, then one that
        // expires at 200, then keys that never do.
        for i in 0..3 * n {
            let options = match i / n {
                0 => SetOptions::new().expire_at(100 - u64::from(i % 5)),
                1 => SetOptions::new().expire_at(200),
                _ => SetOptions::new(),
            };
            engine.set(&key(i), &[9; 40], options, 0).unwrap();
        }
        let loaded = engine.memory_usage().log;
        let segments = engine.log_segments();
        // Items with a deadline are 72 bytes.
        let per_segment = (config.segment_size / item_size(16, 40, true)) as u32;
        assert!(n > 3 * per_segment);

        // Nothing has expired: the cleaner has nothing to do.
        let idle = engine.clean_to_quiescence(4_096, 100);
        assert_eq!(idle, CleanStep::default());
        assert_eq!(engine.log_segments(), segments);

        // The first generation has expired. No sweep, no read: the cleaner
        // alone finds its segments and drops what is in them. The segment
        // where the first generation ends and the second begins holds a
        // later deadline, so it is left to the sweep.
        let cleaned = engine.clean_to_quiescence(4_096, 101);
        engine.check_invariants();
        assert_eq!(cleaned.segments_freed as u32, n / per_segment);
        assert_eq!(cleaned.expired as u32, n / per_segment * per_segment);
        assert_eq!(cleaned.relocated, 0, "expired items were copied");
        assert_eq!(engine.len() as u32, 3 * n - cleaned.expired as u32);
        assert_eq!(engine.log_segments(), segments - cleaned.segments_freed);
        // (One of the freed segments is kept as a spare.)
        assert!(engine.memory_usage().log <= loaded + config.segment_size + 64);
        // The other generations are untouched.
        for i in n..3 * n {
            assert_eq!(engine.get(&key(i), 101), Some(&[9u8; 40][..]));
        }

        // A deadline that is moved keeps its segment from being dropped,
        // and the key in it alive.
        let moved = n + 2 * per_segment;
        assert_eq!(
            engine.set_expiry(&key(moved), SetExpiry::At(1_000), 101),
            Ok(true)
        );
        let cleaned = engine.clean_to_quiescence(4_096, 201);
        // The second generation fills n / per_segment segments and a part,
        // of which the first and the last are shared with other
        // generations.
        assert_eq!(cleaned.relocated, 0);
        assert!(
            cleaned.segments_freed as u32 >= n / per_segment - 3,
            "{cleaned:?}"
        );
        assert_eq!(engine.get(&key(moved), 201), Some(&[9u8; 40][..]));
        assert_eq!(engine.get(&key(moved + 1), 201), None);
        engine.check_invariants();
        for i in 2 * n..3 * n {
            assert_eq!(engine.get(&key(i), 201), Some(&[9u8; 40][..]));
        }
    }
}

/// While a snapshot is in progress, a cleaner step adds to the snapshot
/// buffer only the records of the expired keys it removes, which the
/// snapshot still needs; moving the other entries adds nothing. The
/// cleaner gets through, and the snapshot is the state at its start.
#[test]
fn a_cleaner_step_copies_only_the_keys_it_removes() {
    let n = if cfg!(miri) { 300 } else { 6_000 };
    // Index segments that always split when they are full, so that none
    // holds more than 14 keys.
    let config = Config {
        index: IndexConfig {
            max_depth: 20,
            ..TINY.index
        },
        ..TINY
    };
    let mut engine = Engine::with_config(config);
    let mut model = HashMapStore::new();
    for i in 0..n {
        let options = if i % 2 == 0 {
            SetOptions::new()
        } else {
            SetOptions::new().expire_at(50)
        };
        engine.set(&key(i), &[7; 40], options, 0).unwrap();
        model.set(&key(i), &[7; 40], options, 0).unwrap();
    }
    for i in (0..n).filter(|i| i % 4 >= 2) {
        assert!(engine.del(&key(i), 0));
        model.del(&key(i), 0);
    }
    assert!(engine.clean_pending());

    let record = crate::snapshot::record_len(16, 40, true);
    let mut snapshot = Taking::begin(&mut engine, &model, 10);
    let mut total = CleanStep::default();
    loop {
        snapshot.drain(&mut engine);
        // At 60 the keys with a deadline have expired: the cleaner drops
        // them, although the snapshot, begun at 10, must still show them.
        let step = engine.clean(100_000, 60);
        assert!(
            engine.snapshot_buffered() <= step.expired * record,
            "one step removed {} keys and put {} bytes into the snapshot buffer",
            step.expired,
            engine.snapshot_buffered()
        );
        total.relocated += step.relocated;
        total.expired += step.expired;
        if !step.pending {
            break;
        }
    }
    assert!(total.relocated > 0 && total.expired > 0, "{total:?}");
    engine.check_invariants();
    snapshot.finish(&mut engine, config, "cleaning during a snapshot");
}

/// Moving an entry changes no key, so it serializes nothing for a snapshot
/// in progress; the walk finds the entry where it has been moved to.
#[test]
fn a_relocation_serializes_nothing() {
    let n = if cfg!(miri) { 600 } else { 6_000 };
    let mut engine = Engine::with_config(TINY);
    let mut model = HashMapStore::new();
    for i in 0..n {
        engine.set(&key(i), &[7; 40], SetOptions::new(), 0).unwrap();
        model.set(&key(i), &[7; 40], SetOptions::new(), 0).unwrap();
    }
    for i in (0..n).filter(|i| i % 2 == 1) {
        assert!(engine.del(&key(i), 0));
        model.del(&key(i), 0);
    }
    assert!(engine.clean_pending());

    let snapshot = Taking::begin(&mut engine, &model, 10);
    assert_eq!(engine.snapshot_buffered(), 0);
    let mut relocated = 0;
    loop {
        let step = engine.clean(1_000, 10);
        assert_eq!(step.expired, 0);
        relocated += step.relocated;
        assert_eq!(engine.snapshot_buffered(), 0, "{relocated} entries moved");
        if !step.pending {
            break;
        }
    }
    assert!(relocated > 0);
    assert_eq!(engine.snapshot_records(), 0);
    engine.check_invariants();
    snapshot.finish(&mut engine, TINY, "entries moved during a snapshot");
}

/// A log that may hold only a few segments: when it is full, writes fail
/// with an error and change nothing; deleting and cleaning make room again.
#[test]
fn a_full_log_refuses_writes_and_recovers() {
    const MAX_SEGMENTS: usize = if cfg!(miri) { 5 } else { 8 };
    // Reading every key back takes seconds under Miri.
    let verify_every = if cfg!(miri) { 64 } else { 16 };
    let config = Config {
        max_segments: MAX_SEGMENTS,
        ..TINY
    };
    let mut engine = Engine::with_config(config);
    let mut model = HashMapStore::new();
    let value = [5u8; 40];

    // Fill it up.
    let mut stored = 0u32;
    loop {
        match engine.set(&key(stored), &value, SetOptions::new(), 0) {
            Ok(outcome) => assert_eq!(outcome, SetOutcome::Stored),
            Err(error) => {
                assert_eq!(error, StoreError::OutOfMemory);
                break;
            }
        }
        model
            .set(&key(stored), &value, SetOptions::new(), 0)
            .unwrap();
        stored += 1;
        assert!(stored < 10_000, "the log never filled up");
    }
    // All segments but the one kept for the cleaner are full of 64-byte
    // items.
    assert_eq!(stored as usize, (MAX_SEGMENTS - 1) * (4096 / 64));
    let universe: Vec<Vec<u8>> = (0..stored + 200).map(|i| key(i).to_vec()).collect();
    verify(&engine, &model, &universe, 0, "full");
    assert!(!engine.clean_pending(), "there is nothing to clean");

    // Every kind of write that needs room fails, and leaves things as they
    // were: a new key, a value of another size, larger or smaller, and a
    // deadline for a key that has none.
    let full = (engine.memory_usage().log, engine.log_stats(), engine.len());
    assert_eq!(
        engine.set(&key(stored), &value, SetOptions::new(), 0),
        Err(StoreError::OutOfMemory)
    );
    assert_eq!(
        engine.set(&key(0), &[5; 41], SetOptions::new(), 0),
        Err(StoreError::OutOfMemory)
    );
    assert_eq!(
        engine.set(&key(0), &[5; 39], SetOptions::new(), 0),
        Err(StoreError::OutOfMemory)
    );
    assert_eq!(
        engine.set_expiry(&key(1), SetExpiry::At(500), 0),
        Err(StoreError::OutOfMemory)
    );
    assert_eq!(
        (engine.memory_usage().log, engine.log_stats(), engine.len()),
        full
    );
    verify(&engine, &model, &universe, 0, "after refused writes");

    // What needs no room still works: reads and overwrites of the same
    // size (also one that trades eight bytes of value for a deadline). An
    // item too large for the log does not live in it, but counts towards
    // what the shard may hold all the same.
    assert_eq!(engine.get(&key(3), 0), Some(&value[..]));
    for (i, options, len) in [
        (4, SetOptions::new(), 40),
        (5, SetOptions::new().expire_at(900), 32),
    ] {
        engine.set(&key(i), &vec![6; len], options, 0).unwrap();
        model.set(&key(i), &vec![6; len], options, 0).unwrap();
    }
    assert_eq!(engine.set_expiry(&key(5), SetExpiry::At(950), 0), Ok(true));
    model.set_expiry(&key(5), SetExpiry::At(950), 0).unwrap();
    assert_eq!(
        engine.set(b"large", &[1; 2_000], SetOptions::new(), 0),
        Err(StoreError::OutOfMemory)
    );
    verify(&engine, &model, &universe, 0, "after writes in place");

    // Delete one key in eight: far less than the cleaner usually waits
    // for, but the log is out of segments, so it goes to work.
    for i in (0..stored).filter(|i| i % 8 == 7) {
        assert!(engine.del(&key(i), 0));
        model.del(&key(i), 0);
    }
    // The freed bytes are scattered over full segments: a write may or may
    // not find room before the cleaner has run, but it must not do harm.
    let early = engine.set(&key(stored), &value, SetOptions::new(), 0);
    if early.is_ok() {
        model
            .set(&key(stored), &value, SetOptions::new(), 0)
            .unwrap();
    }
    verify(&engine, &model, &universe, 0, "after deletes");

    let mut steps = 0;
    while engine.clean(256, 0).pending {
        steps += 1;
        assert!(steps < 100_000, "the cleaner does not come to an end");
        assert!(engine.log_segments() <= MAX_SEGMENTS);
        if steps % verify_every == 0 {
            verify(&engine, &model, &universe, 0, "while cleaning");
        }
    }
    verify(&engine, &model, &universe, 0, "cleaned");

    // The room the cleaner made is there for new keys: most of what was
    // deleted fits again.
    let mut again = 0u32;
    for i in stored + 1..stored + 200 {
        match engine.set(&key(i), &value, SetOptions::new(), 0) {
            Ok(_) => {
                model.set(&key(i), &value, SetOptions::new(), 0).unwrap();
                again += 1;
            }
            Err(error) => {
                assert_eq!(error, StoreError::OutOfMemory);
                // Let the cleaner at what the refused write closed.
                engine.clean_to_quiescence(256, 0);
            }
        }
    }
    let deleted = stored / 8;
    assert!(
        again >= deleted / 2,
        "{again} keys fit after {deleted} were deleted"
    );
    verify(&engine, &model, &universe, 0, "refilled");
    assert!(engine.log_segments() <= MAX_SEGMENTS);
}

/// What a caller does with a write that was refused while the log holds
/// garbage: it runs the cleaner until a segment has been released and
/// tries again. Every write then succeeds for as long as what is alive
/// fits, however the garbage is spread.
#[test]
fn a_refused_write_succeeds_once_the_cleaner_has_released_a_segment() {
    const MAX_SEGMENTS: usize = if cfg!(miri) { 5 } else { 8 };
    let rounds = if cfg!(miri) { 8 } else { 40 };
    let config = Config {
        max_segments: MAX_SEGMENTS,
        ..TINY
    };
    let mut engine = Engine::with_config(config);
    let mut model = HashMapStore::new();
    // A quarter of what the log may hold is alive, and is written over and
    // over with values of changing size, without a cleaner step in
    // between: garbage only goes when a write finds no room.
    let keys = (MAX_SEGMENTS * 4096 / 4 / 64) as u32;
    let universe: Vec<Vec<u8>> = (0..keys).map(|i| key(i).to_vec()).collect();
    let mut rng = Rng(0x0dea);
    let mut retried = 0;
    for round in 0..rounds {
        for _ in 0..keys {
            let key = key(rng.below(u64::from(keys)) as u32);
            let value = vec![round as u8; 24 + rng.below(32) as usize];
            let mut attempts = 0;
            loop {
                match engine.set(&key, &value, SetOptions::new(), 0) {
                    Ok(outcome) => {
                        assert_eq!(outcome, SetOutcome::Stored);
                        break;
                    }
                    Err(error) => assert_eq!(error, StoreError::OutOfMemory),
                }
                // Refused: there must be garbage to collect, and collecting
                // it must release a segment.
                assert!(engine.clean_pending(), "refused with nothing to clean");
                let mut freed = 0;
                while freed == 0 {
                    let step = engine.clean(256, 0);
                    freed += step.segments_freed;
                    assert!(freed > 0 || step.pending, "the cleaner gave up");
                }
                attempts += 1;
                assert!(attempts < 100, "the write never found room");
            }
            retried += usize::from(attempts > 0);
            model.set(&key, &value, SetOptions::new(), 0).unwrap();
            assert!(engine.log_segments() <= MAX_SEGMENTS);
        }
        verify(&engine, &model, &universe, 0, "after a round of overwrites");
    }
    assert!(retried > 0, "the log never filled up");
    assert!(engine.cleaner_stats().segments > 0);
    assert!(engine.cleaner_stats().copied_bytes > 0);
}

/// [`Engine::with_memory_limit`]: the limit is in bytes, rounded down to
/// whole segments, of which one is kept for the cleaner.
#[test]
#[cfg_attr(miri, ignore = "stores megabytes")]
fn the_memory_limit_is_what_the_items_may_take_up() {
    const MIB: usize = 1 << 20;
    for (limit, segments) in [(6 * MIB + 5, 6), (1, 4), (Engine::MIN_MEMORY_LIMIT, 4)] {
        let mut engine = Engine::with_memory_limit(limit);
        let value = [7u8; 1000];
        let item = item_size(16, value.len(), false);
        let mut stored = 0usize;
        while engine
            .set(&key(stored as u32), &value, SetOptions::new(), 0)
            .is_ok()
        {
            stored += 1;
            assert!(
                stored < 100_000,
                "the limit of {limit} bytes is not enforced"
            );
        }
        // All segments but the cleaner's are full, up to the end of each
        // that is too short for another item.
        assert_eq!(stored, (segments - 1) * (MIB / item), "limit {limit}");
        assert_eq!(engine.log_stats().segments, segments - 1);
        assert!(engine.memory_usage().log <= segments * (MIB + 4096));
    }
}
