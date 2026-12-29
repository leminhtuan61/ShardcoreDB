//! Copies of a shard that are given the same writes stay the same.
//!
//! The tests here cover what the engine offers for that (see *Replicated
//! apply* in the crate documentation), one piece at a time and then
//! together:
//!
//! * [`Engine::peek`] and [`Engine::peek_expiry`]: reads that remove
//!   nothing;
//! * [`Engine::apply_set`] and [`Engine::apply_set_expiry`]: writes that
//!   make room or go beyond the memory limit, and the one failure they have
//!   left;
//! * [`Engine::free_bytes`] and the needs of writes: an estimate that never
//!   accepts a write that then goes beyond the limit;
//! * the property itself: several engines with different memory limits are
//!   given one sequence of writes, each with its time, and different
//!   schedules of everything else. After every write they must have
//!   returned the same and hold the same, and both must be what the
//!   [`HashMapStore`] model says. The same harness with reads that remove
//!   expired keys must fail.

use proptest::prelude::*;

use crate::conformance::sweep_all;
use crate::engine::{Config, Engine};
use crate::index::IndexConfig;
use crate::snapshot_tests::{Rng, Taking};
use crate::{
    ApplyError, HashMapStore, KeyExpiry, MAX_KEY_LEN, MAX_VALUE_LEN, SetCondition, SetExpiry,
    SetOptions, SetOutcome, ShardStore, SnapshotProgress, StoreError,
};

/// 4 KiB log segments, so the largest item of the log is 512 bytes.
const SEGMENT: usize = 4096;
const MAX_ITEM: usize = SEGMENT / 8;
/// What a segment holds at least when the cleaner has nothing to take from
/// it: all but one byte less than an item's worth.
const KEPT: usize = SEGMENT - MAX_ITEM + 1;
/// Items of [`put`] are 64 bytes: 64 of them fill a segment to the last
/// byte.
const ITEM: usize = 64;
const PER_SEGMENT: u32 = (SEGMENT / ITEM) as u32;
const VALUE: [u8; 40] = [7; 40];

const STORED: Result<SetOutcome, ApplyError> = Ok(SetOutcome::Stored);

fn config(max_segments: usize) -> Config {
    Config {
        segment_size: SEGMENT,
        max_segments,
        index: IndexConfig {
            min_groups: 1,
            max_groups: 2,
            max_depth: 7,
            max_rel_depth: 2,
        },
    }
}

fn key(i: u32) -> [u8; 16] {
    let mut key = *b"key:000000000000";
    key[4..].copy_from_slice(format!("{i:012}").as_bytes());
    key
}

/// Applies a write of key `i` with a 64-byte item.
fn put(engine: &mut Engine, i: u32) -> Result<SetOutcome, ApplyError> {
    engine.apply_set(&key(i), &VALUE, SetOptions::new(), 0, |_| {})
}

/// The need of the write [`put`] makes.
fn put_need(engine: &Engine) -> usize {
    engine.set_need(16, VALUE.len(), SetExpiry::Never)
}

/// Writes keys `from`, `from + 1`, ... with [`ShardStore::set`] until one
/// is refused, and returns that one.
fn fill(engine: &mut Engine, from: u32) -> u32 {
    let mut next = from;
    while engine.set(&key(next), &VALUE, SetOptions::new(), 0).is_ok() {
        next += 1;
        assert!(next - from < 100_000, "the log never filled up");
    }
    next
}

// ---- Reads that remove nothing ----

#[test]
fn peek_reads_an_expired_key_as_missing_and_leaves_it() {
    for config in [Config::default(), config(usize::MAX)] {
        let mut engine = Engine::with_config(config);
        let mut model = HashMapStore::new();
        // A small item, one at the boundary of the compact header, a large
        // item and one with wide lengths.
        let keys: [&[u8]; 4] = [b"small", &[b'k'; 256], b"large", b"wide"];
        let values = [vec![1; 8], vec![2; 40], vec![3; 5_000], vec![4; 70_000]];
        for (key, value) in keys.iter().zip(&values) {
            let options = SetOptions::new().expire_at(10);
            engine.set(key, value, options, 0).unwrap();
            model.set(key, value, options, 0).unwrap();
        }
        engine.set(b"forever", b"v", SetOptions::new(), 0).unwrap();
        model.set(b"forever", b"v", SetOptions::new(), 0).unwrap();

        engine.snapshot_begin(0);
        let memory = engine.memory_usage();
        let stats = engine.log_stats();
        for now in [0, 10, 11, u64::MAX] {
            for (key, value) in keys.iter().zip(&values) {
                let live = now <= 10;
                assert_eq!(engine.peek(key, now), live.then_some(&value[..]));
                assert_eq!(model.peek(key, now), live.then_some(&value[..]));
                let expiry = if live {
                    KeyExpiry::At(10)
                } else {
                    KeyExpiry::Missing
                };
                assert_eq!(engine.peek_expiry(key, now), expiry);
                assert_eq!(model.peek_expiry(key, now), expiry);
            }
            assert_eq!(engine.peek(b"forever", now), Some(&b"v"[..]));
            assert_eq!(engine.peek_expiry(b"forever", now), KeyExpiry::Never);
            assert_eq!(model.peek_expiry(b"forever", now), KeyExpiry::Never);
            assert_eq!(engine.peek(b"missing", now), None);
            assert_eq!(engine.peek_expiry(b"missing", now), KeyExpiry::Missing);
            assert_eq!(model.peek_expiry(b"missing", now), KeyExpiry::Missing);
        }
        // Nothing has been removed, released or copied for the snapshot,
        // although every key with a deadline was read after it had expired.
        assert_eq!((engine.len(), engine.expiring()), (5, 4));
        assert_eq!((model.len(), model.expiring()), (5, 4));
        assert_eq!(engine.memory_usage(), memory);
        assert_eq!(engine.log_stats(), stats);
        assert_eq!(engine.snapshot_records(), 0);
        engine.snapshot_end();
        engine.check_invariants();

        // The keys are there for an operation with an earlier time...
        assert_eq!(engine.get(b"small", 10), Some(&values[0][..]));
        // ...and for the sweep, which removes them by the time it is given.
        assert_eq!(sweep_all(&mut engine, 64, 10), 0);
        assert_eq!(sweep_all(&mut engine, 64, 11), 4);
        assert_eq!((engine.len(), engine.expiring()), (1, 0));
        engine.check_invariants();
    }
}

// ---- Writes that are not refused ----

#[test]
fn apply_set_goes_beyond_the_limit_where_set_is_refused() {
    const MAX: usize = 6;
    let mut engine = Engine::with_config(config(MAX));
    // Five segments full of live items: all the log may hold next to the
    // segment kept for the cleaner.
    let full = fill(&mut engine, 0);
    assert_eq!(full, 5 * PER_SEGMENT);
    assert_eq!(engine.log_stats().dead_bytes, 0);
    assert!(!engine.over_limit());
    assert_eq!(engine.free_bytes(), 0);

    // Three more segments' worth is applied all the same: the first takes
    // the cleaner's segment, the others are beyond the limit.
    let more = 3 * PER_SEGMENT;
    for i in full..full + more {
        assert_eq!(put(&mut engine, i), STORED);
        assert!(engine.over_limit());
    }
    assert_eq!(engine.exceeding_writes(), 3, "one per segment opened");
    assert_eq!(engine.log_segments(), MAX + 2);
    assert_eq!(engine.len(), (full + more) as usize);
    engine.check_invariants();
    for i in 0..full + more {
        assert_eq!(engine.peek(&key(i), 0), Some(&VALUE[..]));
    }

    // A write that may be refused still is, and changes nothing.
    let refused = Err(StoreError::OutOfMemory);
    assert_eq!(
        engine.set(&key(9_000), &VALUE, SetOptions::new(), 0),
        refused
    );
    assert_eq!(
        engine.set_expiry(&key(0), SetExpiry::At(50), 0),
        refused.map(|_| true)
    );
    assert_eq!(engine.len(), (full + more) as usize);

    // An expiry change that has to write the item anew, an item too large
    // for the log, and one replaced by a larger one, are applied too.
    assert_eq!(
        engine.apply_set_expiry(&key(0), SetExpiry::At(50), 0, |_| {}),
        Ok(true)
    );
    assert_eq!(engine.peek_expiry(&key(0), 0), KeyExpiry::At(50));
    let large = vec![9; 3 * MAX_ITEM];
    assert_eq!(
        engine.apply_set(b"large", &large, SetOptions::new(), 0, |_| {}),
        STORED
    );
    assert_eq!(
        engine.apply_set(&key(1), &large, SetOptions::if_present(), 0, |_| {}),
        STORED
    );
    assert_eq!(engine.peek(b"large", 0), Some(&large[..]));
    assert_eq!(engine.peek(&key(1), 0), Some(&large[..]));
    // A write that stores nothing needs no room and returns what `set`
    // returns.
    assert_eq!(
        engine.apply_set(&key(2), &large, SetOptions::if_absent(), 0, |_| {}),
        Ok(SetOutcome::ConditionNotMet)
    );
    assert_eq!(
        engine.apply_set_expiry(b"missing", SetExpiry::At(50), 0, |_| {}),
        Ok(false)
    );
    engine.check_invariants();
}

#[test]
fn apply_set_makes_room_before_it_goes_beyond_the_limit() {
    const MAX: usize = 6;
    let mut engine = Engine::with_config(config(MAX));
    let full = fill(&mut engine, 0);
    // Half of every segment dies. The log is as full as before.
    for i in (0..full).filter(|i| i % 2 == 0) {
        assert!(engine.del(&key(i), 0));
    }
    assert_eq!(engine.log_segments(), MAX - 1);

    // What died is room for as many items again, and applying them never
    // goes beyond the limit. `relieve` runs before every cleaner step.
    let mut steps = 0;
    for i in full..full + full / 2 {
        let result = engine.apply_set(&key(i), &VALUE, SetOptions::new(), 0, |engine| {
            assert!(engine.room_pending(0));
            steps += 1;
        });
        assert_eq!(result, STORED);
        assert!(engine.log_segments() <= MAX);
    }
    assert!(steps > 0);
    assert_eq!(engine.exceeding_writes(), 0);
    assert!(!engine.over_limit());
    assert!(engine.cleaner_stats().segments >= 2);
    assert_eq!(engine.log_stats().dead_bytes, 0);
    engine.check_invariants();

    // The next one finds nothing to reclaim.
    assert_eq!(put(&mut engine, 9_000), STORED);
    assert_eq!(engine.exceeding_writes(), 1);
}

/// A search for a segment to clean that is spread over several steps can
/// end without one although a segment it had passed has garbage by then.
/// A write that is applied must not go beyond the limit on the word of
/// such a search.
#[test]
fn apply_set_does_not_trust_a_search_that_began_before_it() {
    const MAX: usize = 8;
    let mut engine = Engine::with_config(config(MAX));
    // A key with a deadline, so that the cleaner looks through the segment
    // table for segments of expired items whenever it is called.
    engine
        .set(b"deadline", &VALUE, SetOptions::new().expire_at(1_000), 0)
        .unwrap();
    let full = fill(&mut engine, 0);
    assert_eq!(engine.log_segments(), MAX - 1);
    assert_eq!(engine.log_stats().dead_bytes, 0);
    // The refused write has closed the head. A step with a budget for two
    // entries of the segment table leaves the search in the middle.
    assert!(engine.clean(32, 0).pending);
    // Eight items of the first segment, which the search has passed, die.
    for i in 0..8 {
        assert!(engine.del(&key(i), 0));
    }

    assert_eq!(put(&mut engine, full), STORED);
    assert_eq!(engine.exceeding_writes(), 0);
    assert!(engine.log_segments() <= MAX);
    engine.check_invariants();
}

#[test]
fn the_cleaner_brings_a_shard_back_under_its_limit() {
    const MAX: usize = 6;
    let mut engine = Engine::with_config(config(MAX));
    let full = fill(&mut engine, 0);
    let all = full + 4 * PER_SEGMENT;
    for i in full..all {
        assert_eq!(put(&mut engine, i), STORED);
    }
    assert_eq!(engine.log_segments(), MAX + 3);
    assert!(engine.over_limit());

    // Three items in four die, in every segment. No segment empties, so
    // the memory only comes back if the cleaner can copy what is left,
    // and for that it needs a segment while the log holds more than it
    // may.
    for i in (0..all).filter(|i| i % 4 != 0) {
        assert!(engine.del(&key(i), 0));
    }
    assert_eq!(engine.log_segments(), MAX + 3);
    let cleaned = engine.clean_to_quiescence(4096, 0);
    assert!(cleaned.relocated > 0 && cleaned.segments_freed >= 4);
    assert!(engine.log_segments() < MAX, "{:?}", engine.log_stats());
    assert!(!engine.over_limit());
    engine.check_invariants();
    for i in (0..all).filter(|i| i % 4 == 0) {
        assert_eq!(engine.peek(&key(i), 0), Some(&VALUE[..]));
    }

    // The limit holds again as before: `set` has room, as much as there
    // is under the limit and no more.
    let before = engine.exceeding_writes();
    assert!(engine.free_bytes() > 0);
    let refused = fill(&mut engine, 10_000);
    assert!(refused > 10_000);
    assert_eq!(engine.log_segments(), MAX - 1);
    assert_eq!(engine.exceeding_writes(), before);
    assert!(!engine.over_limit());
    engine.check_invariants();
}

#[test]
fn apply_set_fails_only_when_no_memory_can_be_had() {
    // Eight segments are all an item reference can address, and there is
    // no other limit.
    const ADDRESSABLE: usize = 8;
    let mut engine = Engine::with_config(config(usize::MAX));
    engine.set_addressable_segments(ADDRESSABLE);
    let mut model = HashMapStore::new();
    let mut next = 0;
    let exhausted = loop {
        let result = put(&mut engine, next);
        if result != STORED {
            break result;
        }
        model.set(&key(next), &VALUE, SetOptions::new(), 0).unwrap();
        next += 1;
        assert!(next < 10_000);
    };
    // Every segment that can be addressed is full, the cleaner's too.
    assert_eq!(exhausted, Err(ApplyError::Exhausted));
    assert_eq!(next, ADDRESSABLE as u32 * PER_SEGMENT);
    assert_eq!(engine.log_segments(), ADDRESSABLE);
    assert_eq!(engine.log_stats().dead_bytes, 0);

    // Nothing has changed, however often it is tried, with a new key or
    // with an item that would have to be written anew.
    for _ in 0..3 {
        assert_eq!(put(&mut engine, next), Err(ApplyError::Exhausted));
        assert_eq!(
            engine.apply_set_expiry(&key(0), SetExpiry::At(9), 0, |_| {}),
            Err(ApplyError::Exhausted)
        );
        assert_eq!(
            engine.apply_set(
                &key(1),
                b"longer than it was, by far",
                SetOptions::new(),
                0,
                |_| {}
            ),
            Err(ApplyError::Exhausted)
        );
    }
    assert_eq!(engine.len(), model.len());
    for i in 0..=next {
        assert_eq!(engine.peek(&key(i), 0), model.peek(&key(i), 0));
        assert_eq!(
            engine.peek_expiry(&key(i), 0),
            model.peek_expiry(&key(i), 0)
        );
    }
    engine.check_invariants();
    // What needs no new entry still works...
    assert_eq!(
        engine.apply_set(&key(1), &[1; 40], SetOptions::new(), 0, |_| {}),
        STORED
    );
    // ...an item too large for the log only needs the allocator...
    assert_eq!(
        engine.apply_set(b"large", &[2; 2 * MAX_ITEM], SetOptions::new(), 0, |_| {}),
        STORED
    );
    // ...and so does everything else once a segment has been given back.
    for i in 0..PER_SEGMENT {
        assert!(engine.del(&key(i), 0));
    }
    assert_eq!(put(&mut engine, next), STORED);
    engine.check_invariants();
}

#[test]
fn apply_errors_that_depend_on_the_request_alone() {
    let big = vec![0u8; MAX_KEY_LEN.max(MAX_VALUE_LEN) + 1];
    for max_segments in [usize::MAX, 4] {
        let mut engine = Engine::with_config(config(max_segments));
        if max_segments != usize::MAX {
            // Full: the errors come before anything else is looked at.
            fill(&mut engine, 0);
        }
        let len = engine.len();
        for options in [SetOptions::new(), SetOptions::if_present()] {
            assert_eq!(
                engine.apply_set(&big[..MAX_KEY_LEN + 1], b"v", options, 0, |_| {}),
                Err(ApplyError::KeyTooLong)
            );
            assert_eq!(
                engine.apply_set(b"k", &big[..MAX_VALUE_LEN + 1], options, 0, |_| {}),
                Err(ApplyError::ValueTooLong)
            );
        }
        assert_eq!(engine.len(), len);
        assert_eq!(engine.exceeding_writes(), 0);
    }
}

// ---- The estimate ----

/// Applies [`put`]s of keys from `from` on for as long as the estimate
/// accepts them, and returns the first key it does not accept. None of
/// them may go beyond the limit.
fn put_while_accepted(engine: &mut Engine, from: u32) -> u32 {
    let before = engine.exceeding_writes();
    let mut next = from;
    while put_need(engine) <= engine.free_bytes() {
        let free = engine.free_bytes();
        assert_eq!(put(engine, next), STORED);
        assert_eq!(
            engine.exceeding_writes(),
            before,
            "key {next} was accepted with {free} bytes free and went beyond the limit"
        );
        // A new item takes its need, or less if the write made the cleaner
        // remove expired keys.
        assert!(engine.free_bytes() + put_need(engine) >= free);
        next += 1;
        assert!(next - from < 100_000, "the estimate never ran out");
    }
    next
}

#[test]
fn needs_are_item_sizes_scaled_by_what_a_segment_can_lose() {
    let engine = Engine::with_config(config(16));
    // 8 bytes of header, 16 of key, 40 of value: 64, and 511/3585 more.
    assert_eq!(engine.set_need(16, 40, SetExpiry::Never), 64 + 10);
    // A deadline is 8 bytes, and `Keep` may carry one over.
    assert_eq!(engine.set_need(16, 40, SetExpiry::At(1)), 72 + 11);
    assert_eq!(engine.set_need(16, 40, SetExpiry::Keep), 72 + 11);
    // Large items are scaled as well.
    assert_eq!(engine.set_need(16, 3_561, SetExpiry::Never), 3_585 + 511);
    // An empty engine: the limit less three segments.
    assert_eq!(engine.free_bytes(), 13 * SEGMENT);

    // With default-size segments the scale is 1/256.
    let engine = Engine::with_memory_limit(64 << 20);
    assert_eq!(engine.free_bytes(), 61 << 20);
    assert_eq!(engine.set_need(16, 32, SetExpiry::At(1)), 64 + 1);
    // (A value of that length has a header of 16 bytes.)
    let megabyte = engine.set_need(16, (1 << 20) - 32, SetExpiry::Never);
    assert_eq!(megabyte, (1 << 20) + 4_112);
    // Without a limit there is the address space of the item references.
    assert_eq!(Engine::new().free_bytes(), (512 << 30) - (3 << 20));
}

#[test]
fn the_need_of_an_expiry_change_is_that_of_the_item_it_rewrites() {
    let mut engine = Engine::with_config(config(16));
    engine
        .set(b"plain", &[0; 40], SetOptions::new(), 0)
        .unwrap();
    engine
        .set(b"timed", &[0; 40], SetOptions::new().expire_at(10), 0)
        .unwrap();
    let with_deadline = engine.set_need(5, 40, SetExpiry::At(1));
    let without = engine.set_need(5, 40, SetExpiry::Never);
    assert!(with_deadline > without);

    // Adding or dropping the deadline writes the item anew.
    assert_eq!(
        engine.set_expiry_need(b"plain", SetExpiry::At(5), 0),
        with_deadline
    );
    assert_eq!(
        engine.set_expiry_need(b"timed", SetExpiry::Never, 0),
        without
    );
    // Everything else happens in place, or not at all.
    assert_eq!(engine.set_expiry_need(b"plain", SetExpiry::Never, 0), 0);
    assert_eq!(engine.set_expiry_need(b"plain", SetExpiry::Keep, 0), 0);
    assert_eq!(engine.set_expiry_need(b"timed", SetExpiry::At(5), 0), 0);
    assert_eq!(engine.set_expiry_need(b"timed", SetExpiry::Keep, 0), 0);
    assert_eq!(engine.set_expiry_need(b"missing", SetExpiry::At(5), 0), 0);
    // An expired key is missing, and stays where it is.
    assert_eq!(engine.set_expiry_need(b"timed", SetExpiry::Never, 11), 0);
    assert_eq!(engine.len(), 2);
}

/// Filling an empty shard: the estimate stops accepting within the bound
/// that its documentation gives, and before the engine is full.
#[test]
fn the_estimate_gives_up_two_segments_and_a_share_of_each() {
    const MAX: usize = 16;
    let mut engine = Engine::with_config(config(MAX));
    let stopped = put_while_accepted(&mut engine, 0);
    let live = engine.log_stats().live_bytes;
    assert_eq!(live, stopped as usize * ITEM);
    // Every segment but the cleaner's and the two open ones is counted
    // as filled to all but one item's worth.
    assert!(live + ITEM > (MAX - 3) * KEPT, "{live}");
    assert!(live <= (MAX - 3) * KEPT);
    // The engine itself takes two segments more (the items leave no
    // garbage, so every segment fills to the last byte).
    assert_eq!(engine.free_bytes() / put_need(&engine), 0);
    let refused = fill(&mut engine, stopped);
    assert_eq!(refused as usize * ITEM, (MAX - 1) * SEGMENT);
    assert_eq!(engine.exceeding_writes(), 0);
}

/// The log at its worst for the cleaner: every segment has lost just
/// under one item's worth, which is not worth cleaning.
#[test]
fn the_estimate_holds_when_no_segment_is_worth_cleaning() {
    // Enough segments for what they have lost between them to be more
    // than the two segments the estimate keeps back anyway (fewer under
    // Miri, where filling them takes minutes).
    const MAX: usize = if cfg!(miri) { 12 } else { 48 };
    let mut engine = Engine::with_config(config(MAX));
    let mut next = 0;
    loop {
        // One more segment's worth of items, of which seven die: 448 dead
        // bytes, less than the 512 that would make it worth cleaning.
        let free = engine.free_bytes();
        if free < PER_SEGMENT as usize * put_need(&engine) {
            break;
        }
        for i in next..next + PER_SEGMENT {
            assert_eq!(put(&mut engine, i), STORED);
        }
        for i in next..next + 7 {
            assert!(engine.del(&key(i), 0));
        }
        next += PER_SEGMENT;
    }
    assert_eq!(engine.exceeding_writes(), 0);
    let stats = engine.log_stats();
    assert_eq!(stats.dead_bytes, engine.log_segments() * 7 * ITEM);
    assert!(!engine.clean(4096, 0).pending);

    let stopped = put_while_accepted(&mut engine, next);
    // The estimate was right not to count on the garbage: what the engine
    // takes after it stopped is less than three segments' worth.
    let refused = fill(&mut engine, stopped);
    assert!(((refused - stopped) as usize) < 3 * PER_SEGMENT as usize);
    assert_eq!(engine.exceeding_writes(), 0);
    engine.check_invariants();
}

/// An item too large for the log, written while the two open segments are
/// nearly empty: such a write does not close them, so the room in them is
/// lost to it. The estimate counts both as full.
#[test]
fn the_estimate_holds_for_a_large_item_next_to_empty_open_segments() {
    const MAX: usize = 5;
    let mut engine = Engine::with_config(config(MAX));
    // Three full segments and one item in a fourth, the head: all the log
    // may hold next to the cleaner's segment.
    for i in 0..3 * PER_SEGMENT + 1 {
        assert_eq!(put(&mut engine, i), STORED);
    }
    // All but four items of the first segment die, and the second segment
    // altogether. A write that is refused (it is larger than the limit)
    // makes the cleaner take the first segment, little as that gives: it
    // moves the four items to a survivor segment, which stays open.
    for i in 4..2 * PER_SEGMENT {
        assert!(engine.del(&key(i), 0));
    }
    assert_eq!(
        engine.set(b"huge", &[0; MAX * SEGMENT], SetOptions::new(), 0),
        Err(StoreError::OutOfMemory)
    );
    engine.clean_to_quiescence(4096, 0);
    assert_eq!(engine.cleaner_stats().copied_items, 4);
    // A full segment, and two open ones with five items between them.
    assert_eq!(engine.log_segments(), 3);
    assert_eq!(
        engine.log_live_per_segment().iter().sum::<usize>(),
        69 * ITEM
    );

    // Large items for as long as the estimate accepts them.
    let mut count = 0u32;
    loop {
        let value = vec![count as u8; 700];
        let need = engine.set_need(16, value.len(), SetExpiry::Never);
        if need > engine.free_bytes() {
            break;
        }
        assert_eq!(
            engine.apply_set(&key(7_000 + count), &value, SetOptions::new(), 0, |_| {}),
            STORED
        );
        count += 1;
    }
    assert!(count > 0);
    assert_eq!(engine.exceeding_writes(), 0);
    assert_eq!(
        engine.log_segments(),
        3,
        "the open segments are as they were"
    );
    // The engine has room for at most two segments' worth more of them.
    let mut more = 0;
    while engine
        .set(&key(8_000 + more), &[1; 700], SetOptions::new(), 0)
        .is_ok()
    {
        more += 1;
    }
    assert!((more as usize) * 724 <= 2 * SEGMENT + 724, "{more}");
    engine.check_invariants();
}

// ---- Copies stay the same ----

/// A write of the sequence every copy is given.
#[derive(Clone, Debug)]
enum Write {
    Set {
        key: u8,
        value_len: usize,
        fill: u8,
        condition: SetCondition,
        expiry: Deadline,
    },
    Del(u8),
    SetExpiry(u8, Deadline),
}

/// One entry of the sequence: a write and how much later than the entry
/// before it happens. Times never decrease.
#[derive(Clone, Debug)]
struct Entry {
    advance: u64,
    write: Write,
}

/// Deadlines relative to the time of the entry, so that live and expired
/// keys are both common.
#[derive(Clone, Copy, Debug)]
enum Deadline {
    Never,
    In(u64),
    Ago(u64),
    Keep,
}

impl Deadline {
    fn at(self, now: u64) -> SetExpiry {
        match self {
            Deadline::Never => SetExpiry::Never,
            Deadline::In(ms) => SetExpiry::At(now + ms),
            Deadline::Ago(ms) => SetExpiry::At(now - ms),
            Deadline::Keep => SetExpiry::Keep,
        }
    }
}

/// What a copy does between two entries, on its own. The sweep and the
/// cleaner are given the time of the last entry applied, or an earlier one
/// (`behind`); a snapshot begins at the time of the last entry; reads have
/// that time or a later one (`ahead`).
#[derive(Clone, Debug)]
enum Noise {
    Sweep { budget: usize, behind: u64 },
    SweepAll { behind: u64 },
    Clean { budget: usize, behind: u64 },
    CleanAll,
    SnapshotBegin,
    SnapshotStep(usize),
    SnapshotFinish,
    SnapshotAbandon,
    Read { key: u8, ahead: u64 },
    ReadExpiry { key: u8, ahead: u64 },
}

/// The reads the copies make between entries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reads {
    /// [`Engine::peek`] and [`Engine::peek_expiry`].
    Keeping,
    /// [`ShardStore::get`] and [`ShardStore::expiry`], which remove an
    /// expired key. This must break the property.
    Removing,
}

/// Number of distinct keys: few, so that writes hit keys that exist, have
/// expired or have just been removed all the time.
const KEYS: u8 = 64;

/// Key `id`: short ones, one at each side of the boundary of the compact
/// header, and one that is a large item whatever its value.
fn key_bytes(id: u8) -> Vec<u8> {
    let len = match id {
        1 => 255,
        2 => 256,
        3 => MAX_ITEM + 40,
        _ => 2 + (id as usize % 30),
    };
    let mut key = vec![b'k'; len];
    key[len - 1] = id;
    key
}

/// What each copy may hold, in segments of 4 KiB. The first has no limit;
/// the second is beyond its limit most of the time.
const LIMITS: [usize; 4] = [usize::MAX, 5, 8, 14];
/// How many entries each copy accepts at a time against one reading of
/// [`Engine::free_bytes`], keeping a reservation in between.
const BATCHES: [usize; 4] = [1, 1, 4, 16];

/// What a run of the harness came across.
#[derive(Clone, Copy, Debug, Default)]
struct Coverage {
    /// Writes each copy stored beyond its limit.
    exceeding: [u64; 4],
    /// Writes each copy's estimate accepted.
    accepted: [u64; 4],
    /// Snapshots completed and checked.
    snapshots: u64,
    /// Reads between entries that found a key expired at their time and
    /// live at the time of the last entry.
    reads_of_expired: u64,
    /// Writes that found a key that had expired.
    writes_over_expired: u64,
}

struct Copy {
    engine: Engine,
    taking: Option<Taking>,
    /// The reading of `free_bytes` the current batch is accepted against,
    /// the sum of the needs accepted since, and how many entries the
    /// batch has left. `None` once an entry was not accepted: the entries
    /// after it find a shard that may be beyond its limit.
    free: Option<usize>,
    reserved: usize,
    batch_left: usize,
}

/// Gives every copy the entries, each preceded by the copy's own noise,
/// and compares after every entry. `Err` describes the first difference.
fn run(entries: &[(Entry, [Vec<Noise>; 4])], reads: Reads) -> Result<Coverage, String> {
    let mut copies: Vec<Copy> = LIMITS
        .iter()
        .map(|&max_segments| Copy {
            engine: Engine::with_config(config(max_segments)),
            taking: None,
            free: None,
            reserved: 0,
            batch_left: 0,
        })
        .collect();
    let mut model = HashMapStore::new();
    let mut coverage = Coverage::default();
    // Start well above zero so that `Deadline::Ago` and `behind` cannot
    // underflow.
    let mut now = 1_000u64;

    for (step, (entry, noise)) in entries.iter().enumerate() {
        // Between the entries: each copy on its own, at the time of the
        // last entry.
        for (c, copy) in copies.iter_mut().enumerate() {
            for action in &noise[c] {
                disturb(copy, &model, now, action, reads, &mut coverage)
                    .map_err(|error| format!("step {step}, copy {c}, {action:?}: {error}"))?;
            }
        }

        now += entry.advance;
        let expected = apply_to_model(&mut model, &entry.write, now, &mut coverage);
        for (c, copy) in copies.iter_mut().enumerate() {
            let result = apply(copy, c, &entry.write, now, &mut coverage)
                .map_err(|error| format!("step {step}, copy {c}, {entry:?}: {error}"))?;
            if result != expected {
                return Err(format!(
                    "step {step}, copy {c}, {entry:?} at {now}: returned {result:?}, the model {expected:?}"
                ));
            }
            // What is visible at the time of the entry.
            for id in 0..KEYS {
                let key = key_bytes(id);
                let same_value = copy.engine.peek(&key, now) == model.peek(&key, now);
                let expiry = copy.engine.peek_expiry(&key, now);
                let wanted = model.peek_expiry(&key, now);
                if !same_value || expiry != wanted {
                    return Err(format!(
                        "step {step}, copy {c}, after {entry:?} at {now}: key {id} is not what \
                         the model holds (expiry {expiry:?}, in the model {wanted:?}, value \
                         equal: {same_value})"
                    ));
                }
            }
            if step % 64 == 0 {
                copy.engine.check_invariants();
            }
        }
    }

    // At the end every copy holds exactly the live keys of the model once
    // it has been swept, and is sound.
    model.sweep(usize::MAX, now);
    for (c, copy) in copies.iter_mut().enumerate() {
        if let Some(taking) = copy.taking.take() {
            taking.finish(&mut copy.engine, config(usize::MAX), "at the end");
            coverage.snapshots += 1;
        }
        sweep_all(&mut copy.engine, 64, now);
        if copy.engine.len() != model.len() || copy.engine.expiring() != model.expiring() {
            return Err(format!(
                "copy {c} holds {} keys at the end, the model {}",
                copy.engine.len(),
                model.len()
            ));
        }
        copy.engine.check_invariants();
        coverage.exceeding[c] = copy.engine.exceeding_writes();
    }
    Ok(coverage)
}

/// The result of a write, in a form both stores have.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Applied {
    Set(SetOutcome),
    Del(bool),
    SetExpiry(bool),
}

fn apply_to_model(
    model: &mut HashMapStore,
    write: &Write,
    now: u64,
    coverage: &mut Coverage,
) -> Applied {
    let key = match *write {
        Write::Set { key, .. } | Write::Del(key) | Write::SetExpiry(key, _) => key_bytes(key),
    };
    let expired = model.peek(&key, now).is_none() && model.peek(&key, u64::MIN).is_some();
    coverage.writes_over_expired += u64::from(expired);
    match *write {
        Write::Set {
            value_len,
            fill,
            condition,
            expiry,
            ..
        } => {
            let options = SetOptions {
                condition,
                expiry: expiry.at(now),
            };
            let value = vec![fill; value_len];
            Applied::Set(model.set(&key, &value, options, now).unwrap())
        }
        Write::Del(_) => Applied::Del(model.del(&key, now)),
        Write::SetExpiry(_, expiry) => {
            Applied::SetExpiry(model.set_expiry(&key, expiry.at(now), now).unwrap())
        }
    }
}

/// Applies a write to a copy. Before that, accepts it or not with the
/// estimate; a write that was accepted must not go beyond the limit.
fn apply(
    copy: &mut Copy,
    c: usize,
    write: &Write,
    now: u64,
    coverage: &mut Coverage,
) -> Result<Applied, String> {
    let engine = &mut copy.engine;
    let need = match *write {
        Write::Set {
            key,
            value_len,
            expiry,
            ..
        } => engine.set_need(key_bytes(key).len(), value_len, expiry.at(now)),
        Write::Del(_) => 0,
        Write::SetExpiry(key, expiry) => {
            engine.set_expiry_need(&key_bytes(key), expiry.at(now), now)
        }
    };
    if copy.batch_left == 0 {
        copy.batch_left = BATCHES[c];
        copy.free = Some(engine.free_bytes());
        copy.reserved = 0;
    }
    copy.batch_left -= 1;
    let accepted = match copy.free {
        Some(free) if copy.reserved + need <= free => {
            copy.reserved += need;
            coverage.accepted[c] += 1;
            true
        }
        _ => {
            copy.free = None;
            false
        }
    };

    let before = engine.exceeding_writes();
    // A snapshot in progress has its buffer emptied before every cleaner
    // step, as a caller that bounds the buffer does.
    let taking = &mut copy.taking;
    let mut relieve = |engine: &mut Engine| {
        if let Some(taking) = taking {
            taking.drain(engine);
        }
    };
    let applied = match *write {
        Write::Set {
            key,
            value_len,
            fill,
            condition,
            expiry,
        } => {
            let options = SetOptions {
                condition,
                expiry: expiry.at(now),
            };
            let value = vec![fill; value_len];
            engine
                .apply_set(&key_bytes(key), &value, options, now, &mut relieve)
                .map(Applied::Set)
        }
        Write::Del(key) => Ok(Applied::Del(engine.del(&key_bytes(key), now))),
        Write::SetExpiry(key, expiry) => engine
            .apply_set_expiry(&key_bytes(key), expiry.at(now), now, &mut relieve)
            .map(Applied::SetExpiry),
    };
    let applied = applied.map_err(|error| format!("failed: {error}"))?;
    if accepted && engine.exceeding_writes() != before {
        return Err(format!(
            "accepted with a need of {need} (reserved {} of {:?} free), and went beyond the limit",
            copy.reserved, copy.free
        ));
    }
    Ok(applied)
}

/// One action of a copy between two entries.
fn disturb(
    copy: &mut Copy,
    model: &HashMapStore,
    now: u64,
    action: &Noise,
    reads: Reads,
    coverage: &mut Coverage,
) -> Result<(), String> {
    let engine = &mut copy.engine;
    match *action {
        Noise::Sweep { budget, behind } => {
            engine.sweep(budget, now - behind);
        }
        Noise::SweepAll { behind } => {
            sweep_all(engine, 64, now - behind);
        }
        Noise::Clean { budget, behind } => {
            engine.clean(budget, now - behind);
        }
        Noise::CleanAll => {
            engine.clean_to_quiescence(4096, now);
        }
        Noise::SnapshotBegin => {
            if copy.taking.is_none() {
                copy.taking = Some(Taking::begin(engine, model, now));
            }
        }
        Noise::SnapshotStep(budget) => {
            if let Some(taking) = &mut copy.taking
                && !taking.complete
            {
                taking.complete = engine.snapshot_step(budget) == SnapshotProgress::Complete;
                taking.drain(engine);
            }
        }
        Noise::SnapshotFinish => {
            if let Some(taking) = copy.taking.take() {
                taking.finish(engine, config(usize::MAX), "between entries");
                coverage.snapshots += 1;
            }
        }
        Noise::SnapshotAbandon => {
            if copy.taking.take().is_some() {
                engine.snapshot_end();
            }
        }
        Noise::Read { key, ahead } => {
            let key = key_bytes(key);
            let wanted = model.peek(&key, now + ahead);
            coverage.reads_of_expired +=
                u64::from(wanted.is_none() && model.peek(&key, now).is_some());
            let read = match reads {
                Reads::Keeping => engine.peek(&key, now + ahead),
                Reads::Removing => engine.get(&key, now + ahead),
            };
            if read != wanted {
                return Err(format!(
                    "read {:?}, the model {:?}",
                    read.map(<[u8]>::len),
                    wanted.map(<[u8]>::len)
                ));
            }
        }
        Noise::ReadExpiry { key, ahead } => {
            let key = key_bytes(key);
            let wanted = model.peek_expiry(&key, now + ahead);
            let read = match reads {
                Reads::Keeping => engine.peek_expiry(&key, now + ahead),
                Reads::Removing => engine.expiry(&key, now + ahead),
            };
            if read != wanted {
                return Err(format!("read {read:?}, the model {wanted:?}"));
            }
        }
    }
    Ok(())
}

fn key_id() -> impl Strategy<Value = u8> {
    prop_oneof![
        // A hot set, so that writes and reads meet the same keys...
        3 => 0..8u8,
        // ...and all of them.
        2 => 0..KEYS,
    ]
}

fn deadline() -> impl Strategy<Value = Deadline> {
    prop_oneof![
        3 => Just(Deadline::Never),
        4 => (0..30u64).prop_map(Deadline::In),
        2 => (100..3_000u64).prop_map(Deadline::In),
        1 => (1..5u64).prop_map(Deadline::Ago),
        2 => Just(Deadline::Keep),
    ]
}

fn entry() -> impl Strategy<Value = Entry> {
    let value_len = prop_oneof![
        4 => 0..96usize,
        // Around the largest item the log stores itself, and items with a
        // block of their own.
        5 => 300..MAX_ITEM + 40,
        3 => MAX_ITEM + 40..3 * MAX_ITEM,
    ];
    let condition = prop_oneof![
        3 => Just(SetCondition::Always),
        2 => Just(SetCondition::IfAbsent),
        1 => Just(SetCondition::IfPresent),
    ];
    let write = prop_oneof![
        8 => (key_id(), value_len, any::<u8>(), condition, deadline()).prop_map(
            |(key, value_len, fill, condition, expiry)| Write::Set {
                key,
                value_len,
                fill,
                condition,
                expiry,
            }
        ),
        2 => key_id().prop_map(Write::Del),
        3 => (key_id(), deadline()).prop_map(|(key, expiry)| Write::SetExpiry(key, expiry)),
    ];
    // Many entries share the time of the one before.
    let advance = prop_oneof![3 => Just(0u64), 3 => 1..12u64];
    (advance, write).prop_map(|(advance, write)| Entry { advance, write })
}

fn noise() -> impl Strategy<Value = Noise> {
    let behind = || prop_oneof![3 => Just(0u64), 1 => 0..20u64];
    let ahead = || prop_oneof![1 => Just(0u64), 4 => 0..40u64];
    prop_oneof![
        3 => (prop_oneof![1..40usize, 200..2_000usize], behind())
            .prop_map(|(budget, behind)| Noise::Sweep { budget, behind }),
        1 => behind().prop_map(|behind| Noise::SweepAll { behind }),
        3 => (prop_oneof![1..200usize, 1_000..20_000usize], behind())
            .prop_map(|(budget, behind)| Noise::Clean { budget, behind }),
        1 => Just(Noise::CleanAll),
        2 => Just(Noise::SnapshotBegin),
        3 => (1..300usize).prop_map(Noise::SnapshotStep),
        1 => Just(Noise::SnapshotFinish),
        1 => Just(Noise::SnapshotAbandon),
        6 => (key_id(), ahead()).prop_map(|(key, ahead)| Noise::Read { key, ahead }),
        3 => (key_id(), ahead()).prop_map(|(key, ahead)| Noise::ReadExpiry { key, ahead }),
    ]
}

fn schedule() -> impl Strategy<Value = (Entry, [Vec<Noise>; 4])> {
    let noise = || prop::collection::vec(noise(), 0..4);
    (entry(), [noise(), noise(), noise(), noise()])
}

const MAX_ENTRIES: usize = if cfg!(miri) { 40 } else { 600 };

proptest! {
    #![proptest_config(ProptestConfig {
        cases: if cfg!(miri) { 2 } else { 128 },
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn copies_given_the_same_writes_stay_the_same(
        entries in prop::collection::vec(schedule(), 1..MAX_ENTRIES)
    ) {
        if let Err(difference) = run(&entries, Reads::Keeping) {
            prop_assert!(false, "{}", difference);
        }
    }
}

/// How many seeds the seeded tests run, and how many entries each.
const SEEDED: (u64, usize) = (40, 1_500);

/// A schedule made from a seed with the generators of the property test's
/// shape, without the test framework.
fn seeded(seed: u64, entries: usize) -> Vec<(Entry, [Vec<Noise>; 4])> {
    let mut rng = Rng(seed);
    let key = |rng: &mut Rng| {
        if rng.below(5) < 3 {
            rng.below(8) as u8
        } else {
            rng.below(u64::from(KEYS)) as u8
        }
    };
    let deadline = |rng: &mut Rng| match rng.below(12) {
        0..=2 => Deadline::Never,
        3..=6 => Deadline::In(rng.below(30)),
        7..=8 => Deadline::In(100 + rng.below(2_900)),
        9 => Deadline::Ago(1 + rng.below(4)),
        _ => Deadline::Keep,
    };
    (0..entries)
        .map(|_| {
            let advance = if rng.one_in(2) { 0 } else { 1 + rng.below(11) };
            let write = match rng.below(13) {
                0..=7 => Write::Set {
                    key: key(&mut rng),
                    value_len: match rng.below(12) {
                        0..=3 => rng.below(96) as usize,
                        4..=8 => 300 + rng.below(252) as usize,
                        _ => MAX_ITEM + 40 + rng.below(984) as usize,
                    },
                    fill: rng.next() as u8,
                    condition: match rng.below(6) {
                        0..=2 => SetCondition::Always,
                        3..=4 => SetCondition::IfAbsent,
                        _ => SetCondition::IfPresent,
                    },
                    expiry: deadline(&mut rng),
                },
                8..=9 => Write::Del(key(&mut rng)),
                _ => Write::SetExpiry(key(&mut rng), deadline(&mut rng)),
            };
            let noise = std::array::from_fn(|_| {
                (0..rng.below(4))
                    .map(|_| {
                        let behind = if rng.one_in(4) { rng.below(20) } else { 0 };
                        let ahead = if rng.one_in(5) { 0 } else { rng.below(40) };
                        match rng.below(24) {
                            0..=2 => Noise::Sweep {
                                budget: 1 + rng.below(400) as usize,
                                behind,
                            },
                            3 => Noise::SweepAll { behind },
                            4..=6 => Noise::Clean {
                                budget: 1 + rng.below(8_000) as usize,
                                behind,
                            },
                            7 => Noise::CleanAll,
                            8..=9 => Noise::SnapshotBegin,
                            10..=12 => Noise::SnapshotStep(1 + rng.below(300) as usize),
                            13 => Noise::SnapshotFinish,
                            14 => Noise::SnapshotAbandon,
                            15..=20 => Noise::Read {
                                key: key(&mut rng),
                                ahead,
                            },
                            _ => Noise::ReadExpiry {
                                key: key(&mut rng),
                                ahead,
                            },
                        }
                    })
                    .collect()
            });
            (Entry { advance, write }, noise)
        })
        .collect()
}

/// The harness on fixed seeds, to see that it gets to the situations it is
/// there for: a copy that goes beyond its limit next to copies that do
/// not, estimates that accept writes on shards that are nearly full,
/// snapshots, reads of keys that have expired at the time of the read and
/// not at the time of the last write, and writes that find expired keys.
#[test]
#[cfg_attr(
    miri,
    ignore = "60000 entries, each compared key by key on four engines"
)]
fn the_harness_reaches_what_it_is_for() {
    let (seeds, entries) = SEEDED;
    let mut total = Coverage::default();
    for seed in 0..seeds {
        let coverage = run(&seeded(seed, entries), Reads::Keeping)
            .unwrap_or_else(|difference| panic!("seed {seed}: {difference}"));
        for c in 0..LIMITS.len() {
            total.exceeding[c] += coverage.exceeding[c];
            total.accepted[c] += coverage.accepted[c];
        }
        total.snapshots += coverage.snapshots;
        total.reads_of_expired += coverage.reads_of_expired;
        total.writes_over_expired += coverage.writes_over_expired;
    }
    let writes = seeds * entries as u64;
    // The copy without a limit never goes beyond one; the one with the
    // smallest does so all the time, and the largest only now and then or
    // never.
    assert_eq!(total.exceeding[0], 0, "{total:?}");
    assert_eq!(total.accepted[0], writes, "{total:?}");
    assert!(total.exceeding[1] > writes / 50, "{total:?}");
    assert!(total.exceeding[1] > 4 * total.exceeding[3], "{total:?}");
    // The estimates accept a good part of the writes of every copy, also
    // of the one that is nearly always full.
    assert!(total.accepted[1] > writes / 20, "{total:?}");
    assert!(total.accepted[1] < writes * 9 / 10, "{total:?}");
    assert!(total.accepted[3] > writes / 2, "{total:?}");
    assert!(total.snapshots >= seeds, "{total:?}");
    assert!(total.reads_of_expired > writes / 100, "{total:?}");
    assert!(total.writes_over_expired > writes / 100, "{total:?}");
}

/// The smallest case in which a read that removes expired keys makes a
/// copy differ: the second copy reads a key at a time when it has expired,
/// and the next write, which has the time of the one before, finds the
/// key live on the first copy and gone on the second.
#[test]
fn a_read_that_removes_expired_keys_makes_copies_differ() {
    let set = |condition| Write::Set {
        key: 5,
        value_len: 8,
        fill: 1,
        condition,
        expiry: Deadline::In(5),
    };
    let quiet = || [vec![], vec![], vec![], vec![]];
    let entries = vec![
        (
            Entry {
                advance: 0,
                write: set(SetCondition::Always),
            },
            quiet(),
        ),
        (
            Entry {
                advance: 0,
                write: set(SetCondition::IfAbsent),
            },
            [
                vec![],
                vec![Noise::Read { key: 5, ahead: 10 }],
                vec![],
                vec![],
            ],
        ),
    ];
    assert!(run(&entries, Reads::Keeping).is_ok());
    let difference = run(&entries, Reads::Removing).unwrap_err();
    assert!(
        difference.starts_with("step 1, copy 1,") && difference.contains("returned Set(Stored)"),
        "{difference}"
    );

    // The same with the read that only asks whether the key exists.
    let mut entries = entries;
    entries[1].1[1] = vec![Noise::ReadExpiry { key: 5, ahead: 10 }];
    assert!(run(&entries, Reads::Keeping).is_ok());
    assert!(run(&entries, Reads::Removing).is_err());
}

/// The property test must be able to fail: with reads that remove, the
/// seeds of [`the_harness_reaches_what_it_is_for`] are found out.
#[test]
#[cfg_attr(miri, ignore = "the same seeds again")]
fn the_harness_finds_reads_that_remove() {
    let (seeds, entries) = SEEDED;
    let found = (0..seeds)
        .filter(|&seed| run(&seeded(seed, entries), Reads::Removing).is_err())
        .count() as u64;
    assert_eq!(found, seeds, "of {seeds} seeds");
}

#[test]
fn key_universe_is_distinct() {
    let mut keys: Vec<Vec<u8>> = (0..KEYS).map(key_bytes).collect();
    keys.sort();
    keys.dedup();
    assert_eq!(keys.len(), KEYS as usize);
}
