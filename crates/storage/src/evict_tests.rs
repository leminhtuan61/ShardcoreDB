//! What a full engine does that has been told to evict.
//!
//! Every test that writes more than fits calls
//! [`Engine::check_invariants`], which also checks that the segments and the
//! large items are within the limit. The hit ratios are another matter: see
//! `tests/eviction_sim.rs`.

use std::collections::VecDeque;

use proptest::prelude::*;

use crate::engine::{Config, Engine};
use crate::index::IndexConfig;
use crate::snapshot_tests::{Rng, Taking};
use crate::{
    CollectionStore, Demand, EvictionPolicy, HashMapStore, KeyExpiry, KeyType, Room, SetCondition,
    SetExpiry, SetOptions, SetOutcome, ShardStore, StoreError,
};

/// What is refused, and with what left; what one write costs.
mod bounds;
/// The steps of the event loop come to an end.
pub(crate) mod idle;

/// 4 KiB log segments, so the largest item of the log is 512 bytes. Under
/// Miri a quarter of that, as what these tests cost is the number of items it
/// takes to fill an engine: each write takes Miri some tens of milliseconds.
const SEGMENT: usize = if cfg!(miri) { 1024 } else { 4096 };
/// Items of [`put`] are 64 bytes: 64 of them fill a segment, or 16.
const ITEM: usize = 64;
const PER_SEGMENT: u32 = (SEGMENT / ITEM) as u32;
const VALUE: [u8; 40] = [7; 40];
/// Far more steps than any demand for room can take here.
const MAX_STEPS: usize = 10_000;

/// How often a test does something: less under Miri.
const fn or_miri(times: u32, miri: u32) -> u32 {
    if cfg!(miri) { miri } else { times }
}

/// The same for the segments of an engine.
const fn segments(of: usize, miri: usize) -> usize {
    if cfg!(miri) { miri } else { of }
}

fn config(max_segments: usize) -> Config {
    Config {
        segment_size: SEGMENT,
        max_segments,
        index: IndexConfig {
            min_groups: 1,
            max_groups: 2,
            max_depth: 9,
            max_rel_depth: 2,
        },
    }
}

fn engine(max_segments: usize, policy: EvictionPolicy) -> Engine {
    let mut engine = Engine::with_config(config(max_segments));
    engine.set_eviction(policy);
    engine
}

fn allkeys(max_segments: usize) -> Engine {
    engine(max_segments, EvictionPolicy::AllKeysClock)
}

fn volatile(max_segments: usize) -> Engine {
    engine(max_segments, EvictionPolicy::VolatileClock)
}

/// `key:` and twelve digits. Not with `format!`, which was most of what these
/// tests cost under Miri.
fn key(mut i: u32) -> [u8; 16] {
    let mut key = *b"key:000000000000";
    let mut at = key.len();
    while i > 0 {
        at -= 1;
        key[at] += (i % 10) as u8;
        i /= 10;
    }
    key
}

/// The bytes the limit counts.
fn used(engine: &Engine) -> usize {
    let stats = engine.log_stats();
    let large = stats.live_bytes - engine.log_live_per_segment().iter().sum::<usize>();
    engine.log_segments() * SEGMENT + large
}

/// A write as the server executes it. Returns the number of steps towards
/// room as well.
fn write_with(
    engine: &mut Engine,
    key: &[u8],
    value: &[u8],
    options: SetOptions,
    now_ms: u64,
    relieve: &mut dyn FnMut(&mut Engine),
) -> (Result<SetOutcome, StoreError>, usize) {
    let mut demand = Demand::default();
    let mut steps = 0;
    loop {
        match engine.set(key, value, options, now_ms) {
            Err(StoreError::OutOfMemory) => loop {
                relieve(engine);
                steps += 1;
                assert!(steps < MAX_STEPS, "making room does not come to an end");
                match engine.evict_step(&mut demand, now_ms) {
                    Room::Made => break,
                    Room::Working => {}
                    Room::Full => return (Err(StoreError::OutOfMemory), steps),
                }
            },
            result => return (result, steps),
        }
    }
}

fn write(
    engine: &mut Engine,
    key: &[u8],
    value: &[u8],
    options: SetOptions,
    now_ms: u64,
) -> Result<SetOutcome, StoreError> {
    write_with(engine, key, value, options, now_ms, &mut |_| {}).0
}

/// Writes key `i` with an item of 64 bytes.
fn put(engine: &mut Engine, i: u32) -> Result<SetOutcome, StoreError> {
    write(engine, &key(i), &VALUE, SetOptions::new(), 0)
}

/// The same with a deadline: 72 bytes.
fn put_until(engine: &mut Engine, i: u32, deadline: u64, now: u64) {
    let options = SetOptions::new().expire_at(deadline);
    write(engine, &key(i), &VALUE, options, now).unwrap();
}

/// Writes `count` keys from `first` on and uses each: they are kept when a
/// walk comes by, and the clock has to turn over the keys kept before them.
fn replace_what_is_kept(engine: &mut Engine, first: u32, count: u32) {
    for i in first..first + count {
        put(engine, i).unwrap();
        engine.get(&key(i), 0);
        if i % 16 == 0 {
            engine.clean(4096, 0);
        }
    }
}

fn has(engine: &Engine, i: u32) -> bool {
    engine.peek(&key(i), 0).is_some()
}

fn evicted(engine: &Engine) -> u64 {
    engine.eviction_stats().evicted_keys
}

const PLAIN: SetOptions = SetOptions::new();

// ---- A full engine goes on accepting writes ----

#[test]
fn a_full_engine_accepts_every_write_and_stays_within_its_limit() {
    let sizes: &[usize] = if cfg!(miri) { &[5] } else { &[4, 5, 8, 16, 64] };
    for &max in sizes {
        // With and without the steps of the event loop in between.
        for step_every in [0, 16] {
            let mut engine = allkeys(max);
            let writes = or_miri(20, 5) * max as u32 * PER_SEGMENT;
            for i in 0..writes {
                assert_eq!(put(&mut engine, i), Ok(SetOutcome::Stored));
                assert_eq!(engine.peek(&key(i), 0), Some(&VALUE[..]));
                assert!(used(&engine) <= max * SEGMENT);
                if step_every != 0 && i % step_every == 0 {
                    engine.clean(4096, 0);
                }
                if i % 97 == 0 {
                    engine.check_invariants();
                }
            }
            engine.check_invariants();
            assert_eq!(engine.len() as u64 + evicted(&engine), u64::from(writes));
            // Nor does it evict more than it has to: the open segments and
            // the one of the cleaner aside, most of the log is live.
            let floor = (max - 3) * PER_SEGMENT as usize * 3 / 4;
            assert!(engine.len() >= floor, "{max}: {} keys", engine.len());
        }
    }
}

#[test]
fn an_engine_with_room_evicts_nothing() {
    let mut engine = allkeys(16);
    for i in 0..12 * PER_SEGMENT {
        put(&mut engine, i).unwrap();
        engine.clean(4096, 0);
    }
    assert_eq!(evicted(&engine), 0);
    assert_eq!(engine.len(), 12 * PER_SEGMENT as usize);
    assert!(!engine.clean_pending());
}

#[test]
fn garbage_goes_before_keys() {
    // Overwrites of keys that take up half the log: there is always a
    // segment to clean, so no key has to go.
    let mut engine = allkeys(16);
    let keys = 6 * PER_SEGMENT;
    for i in 0..keys {
        put(&mut engine, i).unwrap();
    }
    let mut rng = Rng(1);
    for n in 0..or_miri(40, 4) * keys {
        let i = rng.below(u64::from(keys)) as u32;
        // Another length each time, so the value is not replaced in place.
        let value = vec![1; 30 + (n % 9) as usize];
        write(&mut engine, &key(i), &value, PLAIN, 0).unwrap();
        if n % 8 == 0 {
            engine.clean(4096, 0);
        }
    }
    engine.check_invariants();
    assert_eq!(evicted(&engine), 0);
    assert_eq!(engine.len(), keys as usize);
}

#[test]
fn keys_in_use_survive_a_scan() {
    const SEGMENTS: usize = segments(32, 8);
    let mut engine = allkeys(SEGMENTS);
    let hot = SEGMENTS as u32 / 4 * PER_SEGMENT;
    for i in 0..hot {
        put(&mut engine, i).unwrap();
    }
    let mut rng = Rng(2);
    // Ten times the capacity of keys that are written once, with four
    // reads of the hot set for each.
    let mut lost = 0u64;
    let mut reads = 0u64;
    for i in 0..or_miri(10, 2) * SEGMENTS as u32 * PER_SEGMENT {
        put(&mut engine, 1_000_000 + i).unwrap();
        for _ in 0..4 {
            let i = rng.below(u64::from(hot)) as u32;
            reads += 1;
            if engine.get(&key(i), 0).is_none() {
                lost += 1;
                put(&mut engine, i).unwrap();
            }
        }
        if i % 16 == 0 {
            engine.clean(4096, 0);
        }
    }
    engine.check_invariants();
    assert!(lost * 1_000 < reads, "{lost} of {reads} reads missed");
}

// ---- The mark of use ----

#[test]
fn what_counts_as_a_use() {
    let options = |condition| SetOptions {
        condition,
        ..SetOptions::new()
    };
    let fresh = || {
        let mut engine = allkeys(16);
        engine.set(b"k", b"value", PLAIN, 0).unwrap();
        assert!(!engine.is_marked(b"k", 0), "a new key starts without it");
        engine
    };
    type Use = fn(&mut Engine);
    let uses: [(&str, Use); 8] = [
        ("get", |e| {
            e.get(b"k", 0).unwrap();
        }),
        ("get, of a store that also holds hashes", |e| {
            e.get_string(b"k", 0).unwrap().unwrap();
        }),
        ("overwrite in place", |e| {
            e.set(b"k", b"other", PLAIN, 0).unwrap();
        }),
        ("overwrite with another size", |e| {
            e.set(b"k", b"longer than before", PLAIN, 0).unwrap();
        }),
        ("overwrite with a large value", |e| {
            e.set(b"k", &[1; 2_000], PLAIN, 0).unwrap();
        }),
        ("a deadline", |e| {
            assert!(e.set_expiry(b"k", SetExpiry::At(100), 0).unwrap());
        }),
        ("a deadline replaced", |e| {
            assert!(e.set_expiry(b"k", SetExpiry::At(100), 0).unwrap());
            assert!(e.set_expiry(b"k", SetExpiry::At(200), 0).unwrap());
        }),
        ("NX on a key that exists", |e| {
            let options = SetOptions {
                condition: SetCondition::IfAbsent,
                ..SetOptions::new()
            };
            assert_eq!(
                e.set(b"k", b"x", options, 0),
                Ok(SetOutcome::ConditionNotMet)
            );
        }),
    ];
    for (name, act) in uses {
        let mut engine = fresh();
        act(&mut engine);
        assert!(engine.is_marked(b"k", 0), "{name}");
        engine.check_invariants();
    }

    let mut engine = fresh();
    assert_eq!(engine.expiry(b"k", 0), KeyExpiry::Never);
    assert!(engine.peek(b"k", 0).is_some());
    engine.peek_expiry(b"k", 0);
    assert_eq!(engine.key_type(b"k", 0), Some(KeyType::String));
    engine.prefetch_index(b"k");
    engine.prefetch_item(b"k");
    assert_eq!(
        engine.set(b"new", b"x", options(SetCondition::IfPresent), 0),
        Ok(SetOutcome::ConditionNotMet)
    );
    assert!(!engine.is_marked(b"k", 0), "neither TTL, EXISTS nor a hint");

    // A key that was deleted, or that has expired, is new again.
    let mut engine = fresh();
    engine.get(b"k", 0);
    assert!(engine.del(b"k", 0));
    engine.set(b"k", b"value", PLAIN, 0).unwrap();
    assert!(!engine.is_marked(b"k", 0));
    engine.get(b"k", 0);
    engine.set_expiry(b"k", SetExpiry::At(5), 0).unwrap();
    engine.set(b"k", b"value", PLAIN, 6).unwrap();
    assert!(!engine.is_marked(b"k", 6));
}

#[test]
fn without_a_policy_nothing_is_marked() {
    let mut engine = Engine::with_config(config(16));
    engine.set(b"k", b"value", PLAIN, 0).unwrap();
    engine.get(b"k", 0);
    engine.set(b"k", b"longer", PLAIN, 0).unwrap();
    engine.set_expiry(b"k", SetExpiry::At(100), 0).unwrap();
    assert!(!engine.is_marked(b"k", 0));
}

/// Cleaning for garbage copies the mark; an evicting walk takes it off.
#[test]
fn the_mark_survives_the_cleaner_and_not_the_clock() {
    let mut engine = allkeys(64);
    for i in 0..16 * PER_SEGMENT {
        put(&mut engine, i).unwrap();
    }
    let kept = |i: u32| i.is_multiple_of(4);
    for i in 0..16 * PER_SEGMENT {
        if !kept(i) {
            engine.del(&key(i), 0);
        } else if i % 8 == 0 {
            engine.get(&key(i), 0);
        }
    }
    let cleaned = engine.clean_to_quiescence(4096, 0);
    assert!(cleaned.relocated > PER_SEGMENT as usize);
    for i in (0..16 * PER_SEGMENT).filter(|&i| kept(i)) {
        assert_eq!(engine.is_marked(&key(i), 0), i % 8 == 0, "key {i}");
    }
    assert_eq!(evicted(&engine), 0);

    // Mark some and fill the log with others in use: one round of the clock
    // leaves the old keys without the mark, the next one without a place.
    let mut engine = allkeys(16);
    for i in 0..4 * PER_SEGMENT {
        put(&mut engine, i).unwrap();
        engine.get(&key(i), 0);
    }
    let mut next = 1_000_000;
    let mut cleared = false;
    while has(&engine, 0) {
        replace_what_is_kept(&mut engine, next, 1);
        next += 1;
        cleared |= has(&engine, 0) && !engine.is_marked(&key(0), 0);
        assert!(next < 1_000_000 + 100 * 16 * PER_SEGMENT, "it never goes");
    }
    assert!(cleared, "the key went with its mark on");
}

/// Keys that were used once stay as long as nothing else is used: the keys
/// written meanwhile have not shown that they are worth more.
#[test]
fn keys_kept_once_stay_until_others_are_used() {
    let mut engine = allkeys(16);
    for i in 0..4 * PER_SEGMENT {
        put(&mut engine, i).unwrap();
        engine.get(&key(i), 0);
    }
    for i in 0..or_miri(50, 2) * 16 * PER_SEGMENT {
        put(&mut engine, 1_000_000 + i).unwrap();
    }
    assert!((0..4 * PER_SEGMENT).all(|i| has(&engine, i)));
    assert_eq!(engine.eviction_stats().evicted_used_keys, 0);
    replace_what_is_kept(&mut engine, 2_000_000, or_miri(10, 3) * 16 * PER_SEGMENT);
    assert!((0..4 * PER_SEGMENT).all(|i| !has(&engine, i)));
}

/// If everything carries the mark and nothing but writes happens, a write
/// takes what it can get, and says so.
#[test]
fn keys_in_use_go_when_there_is_nothing_else() {
    let mut engine = allkeys(16);
    for i in 0..or_miri(200, 30) * PER_SEGMENT {
        put(&mut engine, i).unwrap();
        engine.get(&key(i), 0);
    }
    engine.check_invariants();
    let stats = engine.eviction_stats();
    assert!(stats.evicted_used_keys > 0);
    assert!(stats.evicted_used_keys <= stats.evicted_keys);
    assert_eq!(stats.evicted_bytes, stats.evicted_keys * ITEM as u64);
}

// ---- The key of the write itself ----

#[test]
fn a_write_does_not_evict_its_own_key() {
    // Every write replaces an item with one of another size, and depends on
    // what is there: its deadline (KEEPTTL) or that it is there (XX).
    for policy in [EvictionPolicy::AllKeysClock, EvictionPolicy::VolatileClock] {
        let mut engine = engine(8, policy);
        let mut rng = Rng(3);
        let keep = SetOptions {
            condition: SetCondition::IfPresent,
            expiry: SetExpiry::Keep,
        };
        let mut next = 0;
        for round in 0..or_miri(20_000, 300) {
            put_until(&mut engine, next, 1_000 + u64::from(next), 0);
            next += 1;
            let i = next - 1 - rng.below(u64::from(next.min(5 * PER_SEGMENT))) as u32;
            if !has(&engine, i) {
                continue;
            }
            let value = vec![2; 20 + (round % 60) as usize];
            let outcome = write(&mut engine, &key(i), &value, keep, 0);
            assert_eq!(outcome, Ok(SetOutcome::Stored), "round {round}");
            assert_eq!(
                engine.peek_entry(&key(i), 0),
                Some((&value[..], Some(1_000 + u64::from(i))))
            );
        }
        engine.check_invariants();
        assert!(evicted(&engine) > or_miri(1_000, 100).into());
    }
}

#[test]
fn a_deadline_put_on_a_full_engine_does_not_lose_the_key() {
    let mut engine = allkeys(8);
    for next in 0..or_miri(5_000, 250) {
        put(&mut engine, next).unwrap();
        let mut demand = Demand::default();
        // Adding a deadline writes the item anew.
        loop {
            match engine.set_expiry(&key(next), SetExpiry::At(500), 0) {
                Ok(found) => {
                    assert!(found);
                    break;
                }
                Err(_) => assert_ne!(engine.evict_step(&mut demand, 0), Room::Full),
            }
        }
        assert_eq!(engine.peek_expiry(&key(next), 0), KeyExpiry::At(500));
    }
    engine.check_invariants();
}

// ---- Keys that are held ----

#[test]
fn held_keys_stay() {
    const SEGMENTS: usize = segments(32, 8);
    let mut engine = allkeys(SEGMENTS);
    let all = SEGMENTS as u32 * PER_SEGMENT;
    // Far more than a server holds at a time.
    let held = all / 16 * 5;
    for i in 0..held {
        put(&mut engine, i).unwrap();
        engine.hold(&key(i));
    }
    // Twice, once taken back: still held.
    engine.hold(&key(0));
    engine.unhold(&key(0));
    for i in 0..or_miri(50, 3) * all {
        put(&mut engine, 1_000_000 + i).unwrap();
        if i % 16 == 0 {
            engine.clean(4096, 0);
        }
    }
    engine.check_invariants();
    assert_eq!(engine.held_keys(), held as usize);
    assert!((0..held).all(|i| has(&engine, i)));
    for i in 0..held {
        engine.unhold(&key(i));
    }
    assert_eq!(engine.held_keys(), 0);
    replace_what_is_kept(&mut engine, 2_000_000, or_miri(10, 4) * all);
    assert!((0..held).all(|i| !has(&engine, i)));
}

#[test]
fn a_write_is_refused_if_every_key_is_held() {
    for used in [false, true] {
        let mut engine = allkeys(8);
        let mut stored = 0;
        let refused = loop {
            engine.hold(&key(stored));
            match put(&mut engine, stored) {
                Ok(_) => {
                    if used {
                        engine.get(&key(stored), 0);
                    }
                    stored += 1;
                }
                Err(error) => break error,
            }
            assert!(stored < 8 * PER_SEGMENT);
        };
        assert_eq!(refused, StoreError::OutOfMemory);
        engine.check_invariants();
        assert_eq!(evicted(&engine), 0);
        assert!(stored >= 5 * PER_SEGMENT, "refused at {stored}");
        assert!((0..stored).all(|i| has(&engine, i)));
        // Every further one as well, in bounded work.
        for i in 0..or_miri(50, 5) {
            let (outcome, steps) =
                write_with(&mut engine, &key(9_999), &VALUE, PLAIN, 0, &mut |_| {});
            assert_eq!(outcome, Err(StoreError::OutOfMemory), "{i}");
            assert!(steps <= 16, "{steps} steps");
        }
        // The event loop does not go round in circles either.
        let mut steps = 0;
        while engine.clean(4096, 0).pending {
            steps += 1;
            assert!(steps < 1_000, "the cleaner never comes to rest");
        }
        // One key let go is one that can go: with a segment's worth of
        // them there is room again.
        for i in 0..2 * PER_SEGMENT {
            engine.unhold(&key(i));
        }
        put(&mut engine, 9_999).unwrap();
        assert!((2 * PER_SEGMENT..stored).all(|i| has(&engine, i)));
        engine.check_invariants();
    }
}

// ---- Batches ----

/// Begins a batch of the writes `put(i)` for every `i` of `keys`.
fn begin(engine: &mut Engine, keys: std::ops::Range<u32>) -> Result<(), StoreError> {
    let keys: Vec<_> = keys.map(key).collect();
    engine.begin_batch(keys.iter().map(|key| (&key[..], VALUE.len())))
}

#[test]
fn a_batch_does_not_evict_its_own_keys() {
    let mut engine = allkeys(16);
    let batch = 11 * PER_SEGMENT;
    for round in 0..or_miri(20, 3) {
        let keys = round * batch..(round + 1) * batch;
        begin(&mut engine, keys.clone()).unwrap();
        for i in keys.clone() {
            put(&mut engine, i).unwrap();
        }
        assert_eq!(engine.held_keys(), batch as usize);
        assert!(keys.clone().all(|i| has(&engine, i)), "round {round}");
        engine.end_batch();
        assert_eq!(engine.held_keys(), 0);
        engine.check_invariants();
    }
}

#[test]
fn a_batch_larger_than_the_engine_is_refused_before_it_evicts() {
    let mut engine = allkeys(16);
    for i in 0..10 * PER_SEGMENT {
        put(&mut engine, i).unwrap();
    }
    let (keys, gone) = (engine.len(), evicted(&engine));
    let many = or_miri(100, 20) * PER_SEGMENT;
    for size in [14 * PER_SEGMENT, many] {
        assert_eq!(begin(&mut engine, 0..size), Err(StoreError::OutOfMemory));
    }
    assert_eq!(
        engine.begin_batch([(&b"a"[..], usize::MAX), (b"b", 10)].into_iter()),
        Err(StoreError::OutOfMemory)
    );
    assert_eq!((engine.len(), evicted(&engine)), (keys, gone));
    // It has not begun.
    put(&mut engine, 1).unwrap();
    assert_eq!(engine.held_keys(), 0);
    // What the engine is told about is what it answers for: a batch that
    // writes more than it said is refused when nothing else is left.
    engine.begin_batch(std::iter::empty()).unwrap();
    let mut written = 0;
    while put(&mut engine, 500_000 + written).is_ok() {
        written += 1;
        assert!(written < 16 * PER_SEGMENT);
    }
    assert!((0..written).all(|i| has(&engine, 500_000 + i)));
    engine.end_batch();
    engine.check_invariants();
    // Without a policy it does nothing.
    let mut engine = Engine::with_config(config(16));
    assert_eq!(begin(&mut engine, 0..many), Ok(()));
    engine.end_batch();
}

// ---- Large items ----

#[test]
fn large_items_are_evicted_like_others() {
    let mut engine = allkeys(64);
    let value = vec![3; 3 * SEGMENT];
    // One that is used all the time among many that are not.
    write(&mut engine, b"hot", &value, PLAIN, 0).unwrap();
    let writes = or_miri(2_000, 80);
    for i in 0..writes {
        write(&mut engine, &key(i), &value, PLAIN, 0).unwrap();
        assert!(engine.get(b"hot", 0).is_some(), "gone after {i} writes");
        assert!(used(&engine) <= 64 * SEGMENT);
        engine.clean(4096, 0);
    }
    engine.check_invariants();
    assert!(evicted(&engine) + 64 / 3 >= writes.into());
    assert_eq!(engine.eviction_stats().evicted_used_keys, 0);
    // The other way round: small items that are read next to large ones
    // that are not, and small ones written once. Both kinds give way.
    let mut engine = allkeys(64);
    for i in 0..8 * PER_SEGMENT {
        put(&mut engine, i).unwrap();
    }
    let mut lost = 0;
    let rounds = or_miri(3_000, 30);
    for round in 0..rounds {
        write(&mut engine, &key(10_000 + round), &value, PLAIN, 0).unwrap();
        for i in 0..PER_SEGMENT / 2 {
            put(&mut engine, 100_000 + round * PER_SEGMENT + i).unwrap();
            for part in 0..8 {
                let hot = (round * PER_SEGMENT / 2 + i + part * PER_SEGMENT) % (8 * PER_SEGMENT);
                if engine.get(&key(hot), 0).is_none() {
                    lost += 1;
                    put(&mut engine, hot).unwrap();
                }
            }
        }
        engine.clean(4 * 4096, 0);
    }
    engine.check_invariants();
    let reads = rounds * PER_SEGMENT / 2 * 8;
    assert!(lost < reads / 256, "{lost} of {reads} reads missed");
}

#[test]
fn a_large_item_gets_room_from_small_ones() {
    for used in [false, true] {
        let mut engine = allkeys(32);
        for i in 0..40 * PER_SEGMENT {
            put(&mut engine, i).unwrap();
            if used {
                engine.get(&key(i), 0);
            }
        }
        let value = vec![4; 20 * SEGMENT];
        assert_eq!(
            write(&mut engine, b"large", &value, PLAIN, 0),
            Ok(SetOutcome::Stored)
        );
        engine.check_invariants();
        assert_eq!(engine.peek(b"large", 0), Some(&value[..]));
        // It has not swept away what it did not need.
        assert!(engine.len() > 4 * PER_SEGMENT as usize, "{}", engine.len());
    }
}

#[test]
fn an_item_that_cannot_fit_evicts_nothing() {
    let mut engine = allkeys(16);
    for i in 0..30 * PER_SEGMENT {
        put(&mut engine, i).unwrap();
    }
    let (keys, gone) = (engine.len(), evicted(&engine));
    let value = vec![5; 16 * SEGMENT];
    let (outcome, steps) = write_with(&mut engine, b"large", &value, PLAIN, 0, &mut |_| {});
    assert_eq!((outcome, steps), (Err(StoreError::OutOfMemory), 1));
    // The attempt itself may have walked on a little, as every write does.
    assert!(evicted(&engine) - gone <= 2 * u64::from(PER_SEGMENT));
    assert!(engine.len() + 2 * PER_SEGMENT as usize >= keys);
    // The old value counts if the write goes on from it: both have to fit.
    let half = vec![6; 9 * SEGMENT];
    write(&mut engine, b"large", &half, PLAIN, 0).unwrap();
    let longer = vec![7; 9 * SEGMENT + 1];
    let keep = SetOptions {
        expiry: SetExpiry::Keep,
        ..PLAIN
    };
    assert_eq!(
        write(&mut engine, b"large", &longer, keep, 0),
        Err(StoreError::OutOfMemory)
    );
    assert_eq!(engine.peek(b"large", 0), Some(&half[..]));
    engine.check_invariants();
}

#[test]
fn a_value_near_the_whole_limit_is_stored_or_refused_and_never_loops() {
    // Under Miri a few sizes, on an engine that is full and no more.
    let limits: &[usize] = if cfg!(miri) { &[8] } else { &[8, 9, 16] };
    let step = or_miri(1, 5) as usize * SEGMENT / 3;
    for &max in limits {
        for size in (0..=max * SEGMENT).step_by(step) {
            let mut engine = allkeys(max);
            for i in 0..or_miri(2, 1) * max as u32 * PER_SEGMENT {
                put(&mut engine, i).unwrap();
            }
            let value = vec![8; size];
            let outcome = write(&mut engine, b"large", &value, PLAIN, 0);
            engine.check_invariants();
            assert_eq!(engine.peek(b"large", 0).is_some(), outcome.is_ok());
            if size <= (max - 4) * SEGMENT {
                assert!(outcome.is_ok(), "{size} of {max} segments");
            }
            put(&mut engine, 77_777).unwrap();
        }
    }
}

// ---- Only keys with a deadline ----

#[test]
fn volatile_keeps_every_key_without_a_deadline() {
    const SEGMENTS: usize = segments(32, 8);
    let all = SEGMENTS as u32 * PER_SEGMENT;
    let mut engine = volatile(SEGMENTS);
    let mut next = 0;
    // A mix in every segment: one key in three has no deadline, until those
    // keys take up half of the log.
    let lasting = |i: u32| i.is_multiple_of(3) && i < all / 2 * 3;
    for _ in 0..or_miri(60, 5) * all {
        if lasting(next) {
            put(&mut engine, next).unwrap();
        } else {
            put_until(&mut engine, next, 1 << 40, 0);
        }
        next += 1;
        if next % 16 == 0 {
            engine.clean(4096, 0);
        }
        if next % 1_009 == 0 {
            engine.check_invariants();
        }
    }
    engine.check_invariants();
    assert!((0..next).filter(|&i| lasting(i)).all(|i| has(&engine, i)));
    assert!(evicted(&engine) > 0);
    assert_eq!(
        engine.evictable_bytes(),
        (engine.len() - all as usize / 2) * (ITEM + 8)
    );
}

#[test]
fn volatile_refuses_a_write_if_no_key_has_a_deadline() {
    let mut engine = volatile(16);
    let mut stored = 0;
    while put(&mut engine, stored).is_ok() {
        stored += 1;
        assert!(stored < 16 * PER_SEGMENT);
    }
    assert!(stored >= 14 * PER_SEGMENT, "refused at {stored}");
    assert_eq!((evicted(&engine), engine.evictable_bytes()), (0, 0));
    assert!((0..stored).all(|i| has(&engine, i)));
    // A refusal is cheap: there is nothing to look at.
    let (outcome, steps) = write_with(&mut engine, &key(9_999), &VALUE, PLAIN, 0, &mut |_| {});
    assert_eq!((outcome, steps), (Err(StoreError::OutOfMemory), 1));
    let mut steps = 0;
    while engine.clean(4096, 0).pending {
        steps += 1;
        assert!(steps < 1_000, "the cleaner never comes to rest");
    }
    engine.check_invariants();
}

#[test]
fn volatile_finds_the_few_keys_that_may_go() {
    let mut engine = volatile(16);
    // Two in 64 have a deadline: no segment has an eighth to give, some
    // have one item's worth, and a new segment takes several walks.
    let mut stored = 0;
    loop {
        let options = if stored % 6 == 0 {
            SetOptions::new().expire_at(1 << 40)
        } else {
            PLAIN
        };
        if write(&mut engine, &key(stored), &VALUE, options, 0).is_err() {
            break;
        }
        stored += 1;
        assert!(stored < 100 * PER_SEGMENT);
    }
    engine.check_invariants();
    // It gave up with (nearly) nothing left to give.
    assert!(evicted(&engine) > 0);
    assert!(engine.evictable_bytes() < 14 * SEGMENT / 8);
    let lasting = (0..stored).filter(|i| i % 6 != 0);
    assert!(lasting.clone().all(|i| has(&engine, i)));
    assert!(lasting.count() * ITEM > 12 * SEGMENT);
}

#[test]
fn volatile_goes_by_the_deadline_a_key_has_now() {
    let mut engine = volatile(16);
    // The deadline is taken off some, and put on others, in every way there
    // is: in place, anew, by another value.
    for i in 0..4 * PER_SEGMENT {
        put_until(&mut engine, i, 1 << 40, 0);
        match i % 4 {
            0 => assert!(engine.set_expiry(&key(i), SetExpiry::Never, 0).unwrap()),
            1 => assert_eq!(put(&mut engine, i), Ok(SetOutcome::Stored)),
            2 => assert!(
                engine
                    .set_expiry(&key(i), SetExpiry::At(1 << 41), 0)
                    .unwrap()
            ),
            _ => {}
        }
        if i % or_miri(1, 7) == 0 {
            engine.check_invariants();
        }
    }
    for i in 0..or_miri(40, 3) * 16 * PER_SEGMENT {
        put_until(&mut engine, 100_000 + i, 1 << 40, 0);
        engine.get(&key(100_000 + i), 0);
    }
    engine.check_invariants();
    for i in 0..4 * PER_SEGMENT {
        assert_eq!(has(&engine, i), i % 4 < 2, "key {i}");
    }
}

// ---- Expired keys ----

#[test]
fn expired_keys_make_room_and_are_not_counted_as_evicted() {
    let mut engine = allkeys(16);
    let count = 12 * PER_SEGMENT;
    for i in 0..count {
        put_until(&mut engine, i, 10, 0);
    }
    assert_eq!(evicted(&engine), 0);
    let mut expired = 0;
    for i in 0..8 * PER_SEGMENT {
        let options = SetOptions::new();
        write(&mut engine, &key(100_000 + i), &VALUE, options, 11).unwrap();
        expired += engine.clean(4096, 11).expired;
    }
    engine.check_invariants();
    assert!(expired > 0);
    assert_eq!(evicted(&engine), 0);
    assert!((0..8 * PER_SEGMENT).all(|i| has(&engine, 100_000 + i)));
}

/// What is held fills the segments of the keys that were kept, so that it
/// is always their turn; the few keys that may go are in the others.
#[test]
fn writes_go_on_while_nearly_everything_is_held() {
    for free in [2 * PER_SEGMENT, 4 * PER_SEGMENT] {
        let mut engine = allkeys(16);
        let count = or_miri(40, 24) * PER_SEGMENT;
        replace_what_is_kept(&mut engine, 0, count);
        let here: Vec<u32> = (0..count).filter(|&i| has(&engine, i)).collect();
        let held = &here[..here.len() - free as usize];
        for &i in held {
            engine.hold(&key(i));
        }
        for i in 0..or_miri(20, 8) * PER_SEGMENT {
            assert!(put(&mut engine, 100_000 + i).is_ok(), "write {i}");
            if i % 64 == 0 {
                engine.check_invariants();
            }
        }
        assert!(held.iter().all(|&i| has(&engine, i)));
    }
}

// ---- Room that is certain ----

/// [`Engine::evict_until_free`] to its end.
fn free_up(engine: &mut Engine, bytes: usize, now_ms: u64) -> bool {
    let mut demand = Demand::default();
    for _ in 0..MAX_STEPS {
        match engine.evict_until_free(bytes, &mut demand, now_ms) {
            Room::Made => {
                assert!(engine.free_bytes() >= bytes);
                return true;
            }
            Room::Working => {}
            Room::Full => return false,
        }
    }
    panic!("making room does not come to an end");
}

#[test]
fn room_is_freed_for_writes_to_come_and_no_more_than_that() {
    const SEGMENTS: usize = segments(32, 12);
    let most = (SEGMENTS as u32 / 4 + 1) * PER_SEGMENT;
    for policy in [EvictionPolicy::AllKeysClock, EvictionPolicy::VolatileClock] {
        for used_too in [false, true] {
            let mut engine = engine(SEGMENTS, policy);
            for i in 0..SEGMENTS as u32 * 5 / 4 * PER_SEGMENT {
                put_until(&mut engine, i, 1 << 40, 0);
                if used_too {
                    engine.get(&key(i), 0);
                }
            }
            assert_eq!(engine.free_bytes(), 0);
            let mut first = 1_000_000;
            for count in [1, 100 / or_miri(1, 4), PER_SEGMENT, most] {
                let need = count as usize
                    * engine.set_need(key(0).len(), VALUE.len(), crate::SetExpiry::Never);
                let before = engine.eviction_stats().evicted_bytes;
                // What is over the line at which bytes are free at all: each
                // segment is counted as having lost one item of the largest size.
                let over = engine
                    .log_stats()
                    .live_bytes
                    .saturating_sub((SEGMENTS - 3) * (SEGMENT - (SEGMENT / 8 - 1)));
                assert!(free_up(&mut engine, need, 0));
                let gone = engine.eviction_stats().evicted_bytes - before;
                assert!(
                    gone as usize <= over + need + 128,
                    "{gone} bytes evicted for {need}, {over} over"
                );
                // They are there without evicting for them.
                for i in first..first + count {
                    let item = (&key(i), &VALUE);
                    assert!(write(&mut engine, item.0, item.1, PLAIN, 0).is_ok());
                    assert!(used(&engine) <= SEGMENTS * SEGMENT);
                }
                first += count;
                engine.check_invariants();
            }
        }
    }
}

#[test]
fn room_that_cannot_be_freed_is_refused() {
    let mut engine = allkeys(16);
    for i in 0..20 * PER_SEGMENT {
        put(&mut engine, i).unwrap();
    }
    let (keys, gone) = (engine.len(), evicted(&engine));
    // More than an empty engine has: at once.
    let all = 13 * SEGMENT;
    assert!(!free_up(&mut engine, all + 1, 0));
    assert!(!free_up(&mut engine, usize::MAX, 0));
    // So much is held that evicting the rest would not do.
    let here: Vec<u32> = (0..20 * PER_SEGMENT).filter(|&i| has(&engine, i)).collect();
    let (held, rest) = here.split_at(here.len() / 2);
    for &i in held {
        engine.hold(&key(i));
    }
    assert!(!free_up(&mut engine, 9 * SEGMENT, 0));
    assert_eq!((engine.len(), evicted(&engine)), (keys, gone));
    // What is possible next to them is done.
    assert!(free_up(&mut engine, 4 * SEGMENT, 0));
    assert!(held.iter().all(|&i| has(&engine, i)));
    // Everything is held: refused, and it all stays.
    for &i in rest {
        engine.hold(&key(i));
    }
    let keys = engine.len();
    assert!(!free_up(&mut engine, all, 0));
    assert_eq!(engine.len(), keys);
    for &i in &here {
        engine.unhold(&key(i));
    }
    assert!(free_up(&mut engine, all, 0));
    assert_eq!(engine.len(), 0);
    engine.check_invariants();

    // Nothing may be evicted: no key has a deadline, or there is no policy.
    for policy in [EvictionPolicy::VolatileClock, EvictionPolicy::NoEviction] {
        let mut engine = Engine::with_config(config(16));
        engine.set_eviction(policy);
        let mut keys = 0;
        while put(&mut engine, keys).is_ok() {
            keys += 1;
        }
        assert!(!free_up(&mut engine, 1, 0));
        assert_eq!(engine.len(), keys as usize);
    }
}

#[derive(Clone, Debug)]
enum Promise {
    /// Accepts a write of so many values of one length, if there is room,
    /// and holds its keys.
    Accept {
        first: u8,
        count: u8,
        len: usize,
    },
    /// Makes the writes accepted first, and lets go of the keys.
    Run,
    /// Drops the writes accepted last.
    Withdraw,
    /// A write that leaves alone what has been promised.
    Plain {
        id: u16,
        len: usize,
        deadline: bool,
    },
    Read(u16),
    Hold(u16),
    Clean(usize),
}

fn promise() -> impl Strategy<Value = Promise> {
    // In the log, close to the largest item it takes, and outside it.
    let len = prop_oneof![
        8 => 0..100usize,
        4 => SEGMENT / 16..SEGMENT / 8 - 32,
        1 => SEGMENT / 8 - 32..SEGMENT * 5 / 4,
    ];
    prop_oneof![
        3 => (any::<u8>(), 1..12u8, len.clone())
            .prop_map(|(first, count, len)| Promise::Accept { first, count, len }),
        3 => Just(Promise::Run),
        1 => Just(Promise::Withdraw),
        30 => (any::<u16>(), len, any::<bool>())
            .prop_map(|(id, len, deadline)| Promise::Plain { id, len, deadline }),
        4 => any::<u16>().prop_map(Promise::Read),
        2 => any::<u16>().prop_map(Promise::Hold),
        2 => (1..10_000usize).prop_map(Promise::Clean),
    ]
}

/// Writes that were promised room are stored, all of them, whatever else
/// was written, held, read and cleaned in between, and no key that is held
/// goes.
fn keep_promises(policy: EvictionPolicy, max: usize, ops: &[Promise]) -> Result<(), TestCaseError> {
    const KEYS: u16 = 2_000;
    let mut engine = Engine::with_config(config(max));
    engine.set_eviction(policy);
    let mut accepted = VecDeque::new();
    let mut set_aside = 0;
    let mut held = Vec::new();
    let name = |id: u16| key((id % KEYS).into());
    let cost = |engine: &Engine, key: &[u8], len| engine.set_need(key.len(), len, SetExpiry::Keep);
    for op in ops {
        match *op {
            Promise::Accept { first, count, len } => {
                let keys: Vec<_> = (0..count)
                    .map(|i| name(u16::from(first) * 7 + u16::from(i)))
                    .collect();
                let need: usize = keys.iter().map(|key| cost(&engine, key, len)).sum();
                for key in &keys {
                    engine.hold(key);
                }
                let here: Vec<bool> = keys.iter().map(|k| engine.peek(k, 0).is_some()).collect();
                if free_up(&mut engine, set_aside + need, 0) {
                    set_aside += need;
                    accepted.push_back((keys, here, len, need));
                } else {
                    for key in &keys {
                        prop_assert!(here.iter().any(|h| !h) || engine.peek(key, 0).is_some());
                        engine.unhold(key);
                    }
                }
            }
            Promise::Run => {
                let Some((keys, _, len, need)) = accepted.pop_front() else {
                    continue;
                };
                set_aside -= need;
                for key in &keys {
                    let value = vec![key[0]; len];
                    prop_assert_eq!(
                        write(&mut engine, key, &value, PLAIN, 0),
                        Ok(SetOutcome::Stored)
                    );
                }
                for key in &keys {
                    prop_assert_eq!(engine.peek(key, 0).map(<[u8]>::len), Some(len));
                    engine.unhold(key);
                }
            }
            Promise::Withdraw => {
                if let Some((keys, _, _, need)) = accepted.pop_back() {
                    set_aside -= need;
                    for key in &keys {
                        engine.unhold(key);
                    }
                }
            }
            Promise::Plain { id, len, deadline } => {
                let key = name(id);
                let reserved = |keys: &Vec<[u8; 16]>| keys.contains(&key);
                if accepted.iter().any(|(keys, ..)| reserved(keys)) {
                    continue;
                }
                let need = cost(&engine, &key, len);
                if set_aside > 0 && !free_up(&mut engine, set_aside + need, 0) {
                    continue;
                }
                let options = if deadline {
                    PLAIN.expire_at(1 << 40)
                } else {
                    PLAIN
                };
                let stored = write(&mut engine, &key, &vec![1; len], options, 0);
                prop_assert!(set_aside == 0 || stored.is_ok());
            }
            Promise::Read(id) => {
                engine.get(&name(id), 0);
            }
            Promise::Hold(id) => {
                let key = name(id);
                if held.len() < 300 && engine.peek(&key, 0).is_some() {
                    engine.hold(&key);
                    held.push(key);
                }
            }
            Promise::Clean(budget) => {
                engine.clean(budget, 0);
            }
        }
        prop_assert!(used(&engine) <= max * SEGMENT);
        prop_assert!(engine.free_bytes() >= set_aside, "promised room is gone");
        for (keys, here, ..) in &accepted {
            for (key, here) in keys.iter().zip(here) {
                prop_assert!(
                    !here || engine.peek(key, 0).is_some(),
                    "a reserved key is gone"
                );
            }
        }
    }
    prop_assert!(held.iter().all(|key| engine.peek(key, 0).is_some()));
    engine.check_invariants();
    idle::comes_to_rest(&mut engine, 0);
    prop_assert!(held.iter().all(|key| engine.peek(key, 0).is_some()));
    Ok(())
}

// ---- The work ----

/// What the event loop is held up by one write: see
/// [`Engine::evict_step`].
#[test]
fn a_write_walks_two_segments_at_most() {
    // Everything in use, no step of the event loop: the worst case.
    let mut engine = allkeys(segments(64, 16));
    let mut worst = (0, 0);
    let mut on_demand = 0;
    for i in 0..or_miri(300, 24) * PER_SEGMENT {
        let before = engine.cleaner_stats();
        let gone = evicted(&engine);
        let (outcome, steps) = write_with(&mut engine, &key(i), &VALUE, PLAIN, 0, &mut |_| {});
        outcome.unwrap();
        engine.get(&key(i), 0);
        let after = engine.cleaner_stats();
        on_demand += u32::from(steps > 0);
        worst = (
            worst.0.max(after.segments - before.segments),
            worst
                .1
                .max(after.copied_items - before.copied_items + evicted(&engine) - gone),
        );
    }
    engine.check_invariants();
    assert!(on_demand > 0);
    // The walk that every write begins with, of 8 times its size, can come
    // to the end of a segment too.
    assert!(worst.0 <= 3, "{} segments for one write", worst.0);
    let ahead = 16;
    assert!(
        worst.1 <= 2 * u64::from(PER_SEGMENT) + ahead,
        "{} items for one write",
        worst.1
    );
}

/// With steps of the event loop between the writes, no write waits.
#[test]
fn writes_do_not_wait_while_the_walk_keeps_up() {
    const SEGMENTS: usize = segments(64, 16);
    let mut engine = allkeys(SEGMENTS);
    let mut rng = Rng(5);
    for i in 0..or_miri(500, 30) * PER_SEGMENT {
        let gone = engine.eviction_stats();
        let (outcome, steps) = write_with(&mut engine, &key(i), &VALUE, PLAIN, 0, &mut |_| {});
        outcome.unwrap();
        assert_eq!(steps, 0, "write {i}");
        assert_eq!(
            engine.eviction_stats().evicted_used_keys,
            gone.evicted_used_keys
        );
        // Four keys in ten are used while the next quarter is written.
        if rng.one_in(2) {
            let back = rng.below(u64::from(i.min(SEGMENTS as u32 * PER_SEGMENT / 4)) + 1) as u32;
            engine.get(&key(i - back), 0);
        }
        if i % 32 == 0 {
            engine.clean(64 * 1024, 0);
        }
    }
    engine.check_invariants();
}

// ---- With a snapshot in progress ----

#[test]
fn a_snapshot_holds_the_keys_that_were_there_when_it_began() {
    for policy in [EvictionPolicy::AllKeysClock, EvictionPolicy::VolatileClock] {
        let mut rng = Rng(6);
        let mut engine = engine(24, policy);
        let mut model = HashMapStore::new();
        let mut next = 0;
        let mut write_one = |engine: &mut Engine,
                             model: &mut HashMapStore,
                             relieve: &mut dyn FnMut(&mut Engine)| {
            let large = rng.one_in(200);
            let value = vec![next as u8; if large { 3 * SEGMENT } else { 40 }];
            let options = SetOptions::new().expire_at(1 << 40);
            let i = if next > 100 && rng.one_in(4) {
                next - 1 - rng.below(100) as u32
            } else {
                next += 1;
                next - 1
            };
            write_with(engine, &key(i), &value, options, 0, relieve)
                .0
                .unwrap();
            model.set(&key(i), &value, options, 0).unwrap();
            if rng.one_in(2) {
                engine.get(&key(i), 0);
            }
        };
        let reconcile = |engine: &Engine, model: &mut HashMapStore| {
            let gone: Vec<Vec<u8>> = model
                .entries()
                .filter(|(key, _, _)| engine.peek(key, 0).is_none())
                .map(|(key, _, _)| key.to_vec())
                .collect();
            for key in gone {
                model.del(&key, 0);
            }
        };
        for _ in 0..or_miri(40, 28) * PER_SEGMENT {
            write_one(&mut engine, &mut model, &mut |_| {});
        }
        for round in 0..or_miri(12, 1) {
            reconcile(&engine, &mut model);
            let mut taking = Taking::begin(&mut engine, &model, 0);
            let gone = evicted(&engine);
            for n in 0..(round + 1) * or_miri(200, 120) {
                write_one(&mut engine, &mut model, &mut |engine| taking.drain(engine));
                if n % 8 == 0 {
                    engine.clean(4096, 0);
                }
                if n % 5 == 0 && !taking.complete {
                    taking.complete = engine.snapshot_step(8) == crate::SnapshotProgress::Complete;
                }
            }
            assert!(evicted(&engine) > gone);
            taking.finish(&mut engine, config(24), "under eviction");
            engine.check_invariants();
        }
    }
}

// ---- Without eviction ----

/// An engine without a policy, and one whose policy is `noeviction`, do what
/// they did: the same results, and the same bytes at the same places.
#[test]
fn noeviction_refuses_as_before() {
    const SEGMENTS: usize = segments(16, 5);
    let mut plain = Engine::with_config(config(SEGMENTS));
    let mut told = engine(SEGMENTS, EvictionPolicy::NoEviction);
    let mut rng = Rng(7);
    let mut refused = 0;
    for step in 0..or_miri(60_000, 500).into() {
        let i = rng.below(or_miri(1_200, 120).into()) as u32;
        let value = vec![1; rng.below(90) as usize];
        let now = step / 100;
        let options = if rng.one_in(3) {
            SetOptions::new().expire_at(now + rng.below(100))
        } else {
            PLAIN
        };
        let results = [&mut plain, &mut told].map(|engine| match step % 7 {
            0 => format!("{:?}", engine.get(&key(i), now)),
            1 => format!("{:?}", engine.del(&key(i), now)),
            2 => format!("{:?}", engine.clean(500, now)),
            3 => format!("{:?}", engine.set_expiry(&key(i), options.expiry, now)),
            _ => format!("{:?}", engine.set(&key(i), &value, options, now)),
        });
        assert_eq!(results[0], results[1], "step {step}");
        refused += usize::from(results[0].contains("OutOfMemory"));
        assert_eq!(plain.log_stats(), told.log_stats());
        assert_eq!(plain.free_bytes(), told.free_bytes());
        assert_eq!(plain.memory_usage(), told.memory_usage());
    }
    assert!(refused > or_miri(100, 5) as usize, "{refused}");
    assert_eq!(told.eviction_stats(), crate::EvictionStats::default());
    assert_eq!(told.evictable_bytes(), 0);
    assert!(!told.evicts());
    // No call evicts from it.
    told.hold(&key(1));
    assert_eq!(told.held_keys(), 0);
    let keys = told.len();
    assert_eq!(
        told.evict_step(&mut Demand::default(), 0),
        Room::Full,
        "without a policy there is nothing to be had"
    );
    assert_eq!(told.len(), keys);
}

/// Eviction switched off on an engine that is full and was evicting: writes
/// that must happen go beyond the limit, and every key stays.
#[test]
fn eviction_switched_off_keeps_every_key() {
    for policy in EvictionPolicy::ALL {
        let mut engine = engine(16, policy);
        for i in 0..12 * PER_SEGMENT {
            put_until(&mut engine, i, 1 << 40, 0);
        }
        engine.disable_eviction();
        assert!(!engine.evicts());
        assert_eq!(engine.evictable_bytes(), 0);
        engine.check_invariants();
        let before: Vec<u32> = (0..12 * PER_SEGMENT).filter(|&i| has(&engine, i)).collect();
        let gone = evicted(&engine);
        let more = 100_000..100_000 + or_miri(40, 8) * PER_SEGMENT;
        for i in more.clone() {
            engine.apply_set(&key(i), &VALUE, PLAIN, 0, |_| {}).unwrap();
            engine.clean(4096, 0);
            engine.sweep(64, 0);
        }
        assert!(engine.over_limit());
        engine.check_invariants();
        assert!(before.into_iter().chain(more).all(|i| has(&engine, i)));
        assert_eq!(evicted(&engine), gone);
        assert_eq!(
            engine.evict_step(&mut Demand::default(), 0),
            Room::Full,
            "no call evicts"
        );
    }
}

/// `free_bytes` and the needs of writes mean what they meant: what is free
/// without removing a key.
#[test]
fn free_bytes_does_not_count_what_could_be_evicted() {
    let mut plain = Engine::with_config(config(16));
    let mut evicting = allkeys(16);
    for i in 0..10 * PER_SEGMENT {
        put(&mut evicting, i).unwrap();
        plain.set(&key(i), &VALUE, PLAIN, 0).unwrap();
        assert_eq!(evicting.free_bytes(), plain.free_bytes());
    }
    assert_eq!(evicting.evictable_bytes(), 10 * PER_SEGMENT as usize * ITEM);
    assert_eq!(plain.evictable_bytes(), 0);
    assert_eq!(
        evicting.set_need(16, 40, SetExpiry::Never),
        plain.set_need(16, 40, SetExpiry::Never)
    );
}

#[test]
#[should_panic(expected = "on an empty log")]
fn a_policy_is_set_on_an_empty_engine_only() {
    let mut engine = Engine::with_config(config(16));
    engine.set(b"k", b"v", PLAIN, 0).unwrap();
    engine.set_eviction(EvictionPolicy::AllKeysClock);
}

#[test]
fn names_of_the_policies() {
    for policy in EvictionPolicy::ALL {
        assert_eq!(EvictionPolicy::parse(policy.name()), Some(policy));
    }
    assert_eq!(EvictionPolicy::parse("allkeys-lru"), None);
    assert_eq!(EvictionPolicy::parse(""), None);
    assert_eq!(EvictionPolicy::default(), EvictionPolicy::NoEviction);
}

// ---- Random operations against a model ----

#[derive(Clone, Debug)]
enum Op {
    Set(u16, usize, SetCondition, Option<u64>, bool),
    Get(u16),
    Del(u16),
    SetExpiry(u16, Option<u64>),
    Clean(usize),
    Sweep(usize),
    Advance(u64),
    Hold(u16),
    Unhold,
    BeginBatch,
    EndBatch,
    Free(usize),
}

fn op() -> impl Strategy<Value = Op> {
    let key = prop_oneof![1 => 0..24u16, 3 => 0..KEYS];
    let len = prop_oneof![
        12 => 0..96usize,
        2 => SEGMENT / 8 - 72..SEGMENT / 8 + 64,
        1 => SEGMENT / 8 + 64..3 * SEGMENT,
    ];
    let condition = prop_oneof![
        4 => Just(SetCondition::Always),
        1 => Just(SetCondition::IfAbsent),
        1 => Just(SetCondition::IfPresent),
    ];
    let deadline = prop_oneof![2 => Just(None), 3 => (0..400u64).prop_map(Some)];
    prop_oneof![
        24 => (key.clone(), len, condition, deadline.clone(), prop::bool::weighted(0.2))
            .prop_map(|(k, l, c, d, keep)| Op::Set(k, l, c, d, keep)),
        12 => key.clone().prop_map(Op::Get),
        2 => key.clone().prop_map(Op::Del),
        4 => (key.clone(), deadline).prop_map(|(k, d)| Op::SetExpiry(k, d)),
        4 => (1..8_000usize).prop_map(Op::Clean),
        1 => (1..200usize).prop_map(Op::Sweep),
        1 => (0..25u64).prop_map(Op::Advance),
        2 => key.prop_map(Op::Hold),
        2 => Just(Op::Unhold),
        1 => Just(Op::BeginBatch),
        2 => Just(Op::EndBatch),
        1 => (0..3 * SEGMENT).prop_map(Op::Free),
    ]
}

const KEYS: u16 = if cfg!(miri) { 100 } else { 900 };

/// The engine does what the model does, but for the keys it evicts. After
/// every operation the keys the engine has lost are taken out of the model,
/// and they have to be exactly as many as it says it has evicted, none of
/// them held, and with `volatile-clock` none without a deadline.
fn run(policy: EvictionPolicy, max_segments: usize, ops: &[Op]) -> Result<(), TestCaseError> {
    let mut engine = engine(max_segments, policy);
    let mut model = HashMapStore::new();
    let mut now = 1_000;
    let mut held: Vec<u16> = Vec::new();
    let mut batch: Option<Vec<u16>> = None;
    let mut gone = 0;
    for (step, op) in ops.iter().enumerate() {
        let mut written = None;
        // The write replaced its key, which may have been evicted for it.
        let mut replaced = false;
        match *op {
            Op::Set(id, len, condition, deadline, keep) => {
                let key = key(id.into());
                let value = vec![step as u8; len];
                let options = SetOptions {
                    condition,
                    expiry: match deadline {
                        _ if keep => SetExpiry::Keep,
                        None => SetExpiry::Never,
                        Some(ms) => SetExpiry::At(now + ms),
                    },
                };
                match write(&mut engine, &key, &value, options, now) {
                    // What a key held may have gone for a write of a batch.
                    Err(StoreError::OutOfMemory) if batch.is_some() => {}
                    Err(StoreError::OutOfMemory) => written = Some(id),
                    outcome => {
                        written = Some(id);
                        if let Some(batch) = &mut batch {
                            batch.push(id);
                        }
                        replaced = condition == SetCondition::Always
                            && !keep
                            && (batch.is_some() || len > SEGMENT / 16)
                            && model.peek(&key, now).is_some();
                        prop_assert_eq!(outcome, model.set(&key, &value, options, now));
                    }
                }
            }
            Op::Get(id) => {
                let key = key(id.into());
                prop_assert_eq!(engine.get(&key, now), model.get(&key, now), "step {}", step);
            }
            Op::Del(id) => {
                let key = key(id.into());
                prop_assert_eq!(engine.del(&key, now), model.del(&key, now));
            }
            Op::SetExpiry(id, deadline) => {
                let key = key(id.into());
                let expiry = deadline.map_or(SetExpiry::Never, |ms| SetExpiry::At(now + ms));
                let mut demand = Demand::default();
                let outcome = loop {
                    match engine.set_expiry(&key, expiry, now) {
                        Err(StoreError::OutOfMemory) => {}
                        outcome => break Some(outcome),
                    }
                    let room = loop {
                        match engine.evict_step(&mut demand, now) {
                            Room::Working => {}
                            room => break room,
                        }
                    };
                    if room == Room::Full {
                        break None;
                    }
                };
                if let Some(outcome) = outcome {
                    prop_assert_eq!(outcome, model.set_expiry(&key, expiry, now));
                }
                written = Some(id);
            }
            Op::Clean(budget) => {
                engine.clean(budget, now);
            }
            Op::Sweep(budget) => {
                engine.sweep(budget, now);
            }
            Op::Advance(ms) => now += ms,
            Op::Hold(id) => {
                engine.hold(&key(id.into()));
                held.push(id);
            }
            Op::Unhold => {
                if let Some(id) = held.pop() {
                    engine.unhold(&key(id.into()));
                }
            }
            Op::BeginBatch => {
                if batch.is_none() {
                    engine.begin_batch(std::iter::empty()).unwrap();
                    batch = Some(Vec::new());
                }
            }
            Op::EndBatch => {
                engine.end_batch();
                batch = None;
            }
            Op::Free(bytes) => {
                free_up(&mut engine, bytes, now);
            }
        }
        // A key that is gone and was not counted is found a few steps later.
        if evicted(&engine) == gone && step % 16 != 0 {
            continue;
        }
        let mut missing = 0;
        for id in 0..KEYS {
            let key = key(id.into());
            if engine.peek_entry(&key, now).is_some() {
                continue;
            }
            match model.expiry(&key, now) {
                KeyExpiry::Missing => continue,
                KeyExpiry::Never => {
                    prop_assert_eq!(policy, EvictionPolicy::AllKeysClock, "step {}", step);
                }
                KeyExpiry::At(_) => {}
            }
            prop_assert!(!held.contains(&id), "step {}: {} was held", step, id);
            prop_assert!(written != Some(id), "step {}: {} was written", step, id);
            prop_assert!(
                !batch.as_ref().is_some_and(|batch| batch.contains(&id)),
                "step {}: {} belongs to the batch",
                step,
                id
            );
            model.del(&key, now);
            missing += 1;
        }
        let went = evicted(&engine) - gone;
        prop_assert!(
            went == missing || (replaced && went == missing + 1),
            "step {}: {:?}: {} evicted, {} missing",
            step,
            op,
            went,
            missing
        );
        gone = evicted(&engine);
        if step % 32 == 0 {
            engine.check_invariants();
        }
    }
    engine.check_invariants();
    for id in 0..KEYS {
        let key = key(id.into());
        let expiry = model.expiry(&key, now);
        prop_assert_eq!(engine.expiry(&key, now), expiry);
        prop_assert_eq!(engine.get(&key, now), model.get(&key, now));
    }
    // Now, when some have run out, and when all have.
    for later in [0, 200, 1_000] {
        idle::comes_to_rest(&mut engine, now + later);
    }
    engine.check_invariants();
    Ok(())
}

/// 64, or what `PROPTEST_CASES` says, for a longer search.
fn cases() -> u32 {
    if cfg!(miri) {
        return 2;
    }
    std::env::var("PROPTEST_CASES").map_or(64, |cases| cases.parse().expect("a number of cases"))
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: cases(),
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn promised_room_is_there_under_allkeys(
        max in 6..14usize,
        ops in prop::collection::vec(promise(), 1..if cfg!(miri) { 60 } else { 2_000 }),
    ) {
        keep_promises(EvictionPolicy::AllKeysClock, max, &ops)?;
    }

    #[test]
    fn promised_room_is_there_under_volatile(
        max in 6..14usize,
        ops in prop::collection::vec(promise(), 1..if cfg!(miri) { 60 } else { 2_000 }),
    ) {
        keep_promises(EvictionPolicy::VolatileClock, max, &ops)?;
    }

    #[test]
    fn allkeys_matches_model_but_for_what_it_evicts(
        max in 6..20usize,
        ops in prop::collection::vec(op(), 1..if cfg!(miri) { 120 } else { 3_000 }),
    ) {
        run(EvictionPolicy::AllKeysClock, max, &ops)?;
    }

    #[test]
    fn volatile_matches_model_but_for_what_it_evicts(
        max in 6..20usize,
        ops in prop::collection::vec(op(), 1..if cfg!(miri) { 120 } else { 3_000 }),
    ) {
        run(EvictionPolicy::VolatileClock, max, &ops)?;
    }
}
