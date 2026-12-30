//! What a write gets when the log holds as much as it may.
//!
//! A write that the engine refuses is not refused by the server yet: the
//! server runs the cleaner until a segment has been released and tries
//! again, for as long as [`Engine::room_pending`] says there is something
//! to reclaim. [`write`] does the same here. The tests build the states in
//! which the log is full while part of it is not live data, one by one, and
//! show for each whether such a write goes through:
//!
//! * dead entries in the head, in the survivor segment, and in closed
//!   segments with more and with less than one item's worth of them;
//! * items whose deadline has passed and that nothing has removed yet;
//! * an item too large for the log next to open segments that are mostly
//!   dead or unwritten.
//!
//! Where a write is refused, the test pins down how much of the log is not
//! live at that moment. The others end with a snapshot in progress, and
//! with the time such a write is held up.

use crate::engine::{Config, Engine};
use crate::index::IndexConfig;
use crate::snapshot_tests::{Rng, Taking};
use crate::{HashMapStore, SetExpiry, SetOptions, SetOutcome, ShardStore, StoreError};

/// 4 KiB log segments, so the largest item of the log is 512 bytes.
const SEGMENT: usize = 4096;
const MAX_ITEM: usize = SEGMENT / 8;
/// Items of [`put`] are 64 bytes: 64 of them fill a segment to the last
/// byte.
const ITEM: usize = 64;
const PER_SEGMENT: u32 = (SEGMENT / ITEM) as u32;
const VALUE: [u8; 40] = [7; 40];

/// Bytes of the log one cleaner step looks at on behalf of a write: one
/// 64-byte entry, so that making room takes many steps.
const ROOM_STEP: usize = 64;
/// No write needs anywhere near this many cleaner steps to find room.
const MAX_STEPS: usize = 10_000;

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

/// What the server does when a write has been refused: runs the cleaner, a
/// step at a time, until it has released a segment (`true`: try the write
/// again) or has nothing left to reclaim (`false`). `relieve` stands for
/// the server emptying the buffer of a snapshot in progress before a step.
/// Returns the number of steps as well.
fn make_room(
    engine: &mut Engine,
    step: usize,
    now_ms: u64,
    relieve: &mut dyn FnMut(&mut Engine),
) -> (bool, usize) {
    let mut steps = 0;
    loop {
        if !engine.room_pending(now_ms) {
            return (false, steps);
        }
        relieve(engine);
        steps += 1;
        assert!(steps < MAX_STEPS, "making room does not come to an end");
        if engine.clean(step, now_ms).segments_freed > 0 {
            return (true, steps);
        }
    }
}

/// A `SET` as the server executes it. Returns the result and the number of
/// cleaner steps the write ran.
fn write_with(
    engine: &mut Engine,
    key: &[u8],
    value: &[u8],
    options: SetOptions,
    now_ms: u64,
    relieve: &mut dyn FnMut(&mut Engine),
) -> (Result<SetOutcome, StoreError>, usize) {
    let mut steps = 0;
    loop {
        match engine.set(key, value, options, now_ms) {
            Err(StoreError::OutOfMemory) => {
                let (released, taken) = make_room(engine, ROOM_STEP, now_ms, relieve);
                steps += taken;
                if !released {
                    return (Err(StoreError::OutOfMemory), steps);
                }
            }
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

/// Writes key `i` with a 64-byte item, as the server would.
fn put(engine: &mut Engine, i: u32) -> Result<SetOutcome, StoreError> {
    write(engine, &key(i), &VALUE, SetOptions::new(), 0)
}

/// Writes keys `from`, `from + 1`, ... until one is refused, and returns
/// that one.
fn fill(engine: &mut Engine, from: u32) -> u32 {
    let mut next = from;
    while put(engine, next).is_ok() {
        next += 1;
        assert!(next - from < 100_000, "the log never filled up");
    }
    next
}

const REFUSED: Result<SetOutcome, StoreError> = Err(StoreError::OutOfMemory);
const STORED: Result<SetOutcome, StoreError> = Ok(SetOutcome::Stored);

/// Dead entries in the head are no obstacle: the write that finds no
/// segment for a new head closes the full one, and the cleaner takes it.
#[test]
fn dead_entries_in_the_head_are_reclaimed() {
    const MAX: usize = 6;
    let mut engine = Engine::with_config(config(MAX));
    // Four full segments and 40 items in the fifth, which is the last one
    // the head may open.
    let loaded = 4 * PER_SEGMENT + 40;
    for i in 0..loaded {
        assert_eq!(put(&mut engine, i), STORED);
    }
    // 32 items of the head die, and the rest of it fills up.
    for i in 4 * PER_SEGMENT..4 * PER_SEGMENT + 32 {
        assert!(engine.del(&key(i), 0));
    }
    for i in loaded..loaded + 24 {
        assert_eq!(put(&mut engine, i), STORED);
    }
    let stats = engine.log_stats();
    assert_eq!(
        (stats.dead_open_bytes, stats.dead_closed_bytes),
        (32 * ITEM, 0)
    );
    assert_eq!(engine.log_segments(), MAX - 1);
    assert!(!engine.room_pending(0));

    // The engine has no room for another item...
    let new = SetOptions::new();
    assert_eq!(engine.set(&key(1_000), &VALUE, new, 0), REFUSED);
    // ...but the refusal has closed the head, and its dead entries are
    // now the cleaner's.
    let stats = engine.log_stats();
    assert_eq!(
        (stats.dead_open_bytes, stats.dead_closed_bytes),
        (0, 32 * ITEM)
    );
    assert!(engine.room_pending(0));
    // All that died is room again, to the last item.
    assert_eq!(fill(&mut engine, 1_000), 1_032);
    assert_eq!(engine.log_stats().dead_bytes, 0);
    engine.check_invariants();
}

/// Dead entries in the survivor segment: the segment the cleaner fills is
/// open like the head, and a write that finds the log full must get at the
/// garbage in it as well.
#[test]
fn dead_entries_in_the_survivor_segment_are_reclaimed() {
    const MAX: usize = 6;
    let mut engine = Engine::with_config(config(MAX));
    // Five full segments: all the log may hold next to the cleaner's.
    assert_eq!(fill(&mut engine, 0), 5 * PER_SEGMENT);
    // Eight items of the first segment die. The next write makes the
    // cleaner move the other 56 to a survivor segment, and goes there too.
    for i in 0..8 {
        assert!(engine.del(&key(i), 0));
    }
    assert_eq!(put(&mut engine, 1_000), STORED);
    assert_eq!(engine.cleaner_stats().copied_items, 56);
    // Seven more fill the survivor segment. Now every segment is full of
    // live items.
    assert_eq!(fill(&mut engine, 1_001), 1_008);
    assert_eq!(engine.log_stats().dead_bytes, 0);
    assert_eq!(engine.log_stats().live_bytes, (MAX - 1) * SEGMENT);

    // All but one of the items that were moved die: 55 dead entries in the
    // survivor segment, which is open, and nothing dead anywhere else.
    for i in 9..PER_SEGMENT {
        assert!(engine.del(&key(i), 0));
    }
    let stats = engine.log_stats();
    assert_eq!(
        (stats.dead_open_bytes, stats.dead_closed_bytes),
        (55 * ITEM, 0)
    );

    // There is room for 55 items in that garbage, and writes get it.
    assert_eq!(
        put(&mut engine, 2_000),
        STORED,
        "refused with {} dead bytes in the survivor segment, of {} the log may hold",
        stats.dead_open_bytes,
        MAX * SEGMENT
    );
    assert_eq!(fill(&mut engine, 2_001), 2_055);
    assert_eq!(engine.log_stats().dead_bytes, 0);
    assert_eq!(engine.log_stats().live_bytes, (MAX - 1) * SEGMENT);
    engine.check_invariants();
    for i in (8..9).chain(PER_SEGMENT..5 * PER_SEGMENT) {
        assert_eq!(engine.get(&key(i), 0), Some(&VALUE[..]));
    }
}

/// A search for a segment to clean that is spread over several steps has
/// passed a segment by the time entries die in it. The write that then
/// finds the log full gets that room all the same: it does not take the
/// word of a search that began before it.
#[test]
fn garbage_behind_a_search_under_way_is_reclaimed() {
    const MAX: usize = 8;
    // The search is still under way when the write comes, or a later step
    // of the cleaner has brought it to its end, without a segment.
    for search_ended in [false, true] {
        let mut engine = Engine::with_config(config(MAX));
        // A key with a deadline, so that the cleaner looks through the
        // segment table for segments of expired items whenever it is
        // called.
        let expiring = SetOptions::new().expire_at(1_000);
        assert_eq!(engine.set(b"deadline", &VALUE, expiring, 0), STORED);
        let full = fill(&mut engine, 0);
        assert_eq!(engine.log_segments(), MAX - 1);
        assert_eq!(engine.log_stats().dead_bytes, 0);
        assert!(!engine.room_pending(0));
        // A step with a budget for two entries of the segment table leaves
        // the search in the middle.
        assert!(engine.clean(32, 0).pending);
        // One item's worth of the first segment, which the search has
        // passed, dies: just enough for the cleaner to take the segment.
        for i in 0..(MAX_ITEM / ITEM) as u32 {
            assert!(engine.del(&key(i), 0));
        }
        assert_eq!(engine.log_stats().dead_closed_bytes, MAX_ITEM);
        if search_ended {
            let step = engine.clean(SEGMENT, 0);
            assert_eq!((step.segments_freed, step.relocated), (0, 0));
        }

        assert_eq!(put(&mut engine, full), STORED, "{search_ended}");
        // All that died is room again, to the last item.
        assert_eq!(fill(&mut engine, full + 1), full + (MAX_ITEM / ITEM) as u32);
        assert_eq!(engine.log_stats().dead_bytes, 0);
        engine.check_invariants();
    }
}

/// The garbage a write cannot get at: a closed segment is only worth
/// cleaning when it has at least one item's worth (the largest the log
/// stores) of dead bytes, because moving its live entries can lose that
/// much at the end of a survivor segment. So a write is refused while every
/// segment has less than that.
#[test]
fn less_than_one_item_of_garbage_per_segment_stays() {
    const MAX: usize = 6;
    let mut engine = Engine::with_config(config(MAX));
    assert_eq!(fill(&mut engine, 0), 5 * PER_SEGMENT);

    // Seven items of one segment die: 448 bytes, less than the largest
    // item. The cleaner does not even look.
    for i in 0..7 {
        assert!(engine.del(&key(i), 0));
    }
    assert!(!engine.room_pending(0));
    assert_eq!(put(&mut engine, 1_000), REFUSED);

    // Seven items of every segment: 2240 bytes in all, more than four of
    // the largest items, but no segment has one item's worth. The cleaner
    // looks, finds no segment worth cleaning, and the write is refused.
    for segment in 1..5 {
        for i in 0..7 {
            assert!(engine.del(&key(segment * PER_SEGMENT + i), 0));
        }
    }
    assert!(engine.room_pending(0));
    assert_eq!(put(&mut engine, 1_000), REFUSED);
    assert!(!engine.room_pending(0));
    let stats = engine.log_stats();
    assert_eq!(stats.dead_closed_bytes, 5 * 7 * ITEM);
    assert_eq!(stats.dead_bytes, stats.dead_closed_bytes);
    assert_eq!(stats.live_bytes, 5 * (SEGMENT - 7 * ITEM));
    assert_eq!(engine.cleaner_stats().segments, 0);

    // One more dead item in one segment, and that segment is cleaned.
    assert!(engine.del(&key(7), 0));
    assert_eq!(put(&mut engine, 1_000), STORED);
    assert_eq!(engine.cleaner_stats().segments, 1);
    engine.check_invariants();
}

/// The same with segments of the default size, where the largest item of
/// the log is 4096 bytes: a write is refused while every segment holds up
/// to 4095 dead bytes, which is 0.4% of it.
#[test]
#[cfg_attr(miri, ignore = "stores megabytes")]
fn less_than_4096_dead_bytes_per_default_segment_stay() {
    const MIB: usize = 1 << 20;
    // Four segments, of which the log fills three. Items of 1024 bytes.
    let mut engine = Engine::with_memory_limit(4 * MIB);
    let value = [7u8; 1_000];
    let per_segment = (MIB / 1_024) as u32;
    let put = |engine: &mut Engine, i: u32| write(engine, &key(i), &value, SetOptions::new(), 0);
    let mut stored = 0;
    while put(&mut engine, stored).is_ok() {
        stored += 1;
    }
    assert_eq!(stored, 3 * per_segment);

    // Three items of every segment die: 3072 bytes each.
    for segment in 0..3 {
        for i in 0..3 {
            assert!(engine.del(&key(segment * per_segment + i), 0));
        }
    }
    assert_eq!(put(&mut engine, stored), REFUSED);
    let stats = engine.log_stats();
    assert_eq!(stats.dead_bytes, 3 * 3 * 1_024);
    assert_eq!(stats.live_bytes, 3 * (MIB - 3 * 1_024));
    // A fourth one in one segment makes 4096 there.
    assert!(engine.del(&key(3), 0));
    assert_eq!(put(&mut engine, stored), STORED);
    assert_eq!(engine.cleaner_stats().segments, 1);
}

/// Items whose deadline has passed are still in the index until a read,
/// the sweep or the cleaner removes them. A log full of them is not full
/// of live data: a write must find the segments in which everything has
/// expired.
#[test]
fn a_segment_of_expired_items_makes_room() {
    const MAX: usize = 6;
    let mut engine = Engine::with_config(config(MAX));
    // 64-byte items again: the deadline takes 8 bytes of the value's.
    let expiring = SetOptions::new().expire_at(100);
    let mut stored = 0;
    while write(&mut engine, &key(stored), &[7; 32], expiring, 0).is_ok() {
        stored += 1;
    }
    assert_eq!(stored, 5 * PER_SEGMENT);

    // At 101 every item has expired. Nobody has read one, and no sweep
    // and no cleaner step has run.
    assert_eq!(engine.len(), stored as usize);
    assert_eq!(engine.log_stats().dead_bytes, 0);
    assert_eq!(
        write(&mut engine, &key(1_000), &VALUE, SetOptions::new(), 101),
        STORED,
        "refused while every item in the log has expired"
    );
    // One segment was dropped for it, without copying anything.
    let cleaned = engine.cleaner_stats();
    assert_eq!((cleaned.segments, cleaned.copied_items), (1, 0));
    assert_eq!(cleaned.expired_keys, u64::from(PER_SEGMENT));
    // And so on, until what was written at 101 fills the log.
    for i in 1_001..1_000 + 5 * PER_SEGMENT {
        assert_eq!(
            write(&mut engine, &key(i), &VALUE, SetOptions::new(), 101),
            STORED
        );
    }
    assert_eq!(engine.len(), 5 * PER_SEGMENT as usize);
    assert_eq!(engine.cleaner_stats().copied_items, 0);
    engine.check_invariants();
}

/// Expired items that share their segments with live ones are only found
/// by a read or by the sweep: until then they count as live, and a write
/// can be refused although half of the log has expired.
#[test]
fn expired_items_among_live_ones_wait_for_the_sweep() {
    const MAX: usize = 6;
    let mut engine = Engine::with_config(config(MAX));
    // Every other item has a deadline; all are 64 bytes.
    let mut stored = 0;
    loop {
        let result = if stored % 2 == 0 {
            let expiring = SetOptions::new().expire_at(100);
            write(&mut engine, &key(stored), &[7; 32], expiring, 0)
        } else {
            put(&mut engine, stored)
        };
        if result.is_err() {
            break;
        }
        stored += 1;
    }
    assert_eq!(stored, 5 * PER_SEGMENT);

    let new = SetOptions::new();
    assert_eq!(write(&mut engine, &key(1_000), &VALUE, new, 101), REFUSED);
    assert_eq!(engine.log_stats().live_bytes, (MAX - 1) * SEGMENT);

    // A pass of the sweep turns them into dead entries, and those are
    // room.
    while !engine.sweep(64, 101).pass_completed {}
    assert_eq!(engine.len(), stored as usize / 2);
    assert_eq!(write(&mut engine, &key(1_000), &VALUE, new, 101), STORED);
    engine.check_invariants();
}

/// An item too large for the log needs room of its own, next to the
/// segments. What is dead or unwritten in the open segments is no room for
/// it, and the cleaner does not touch an open segment: such a write is
/// refused while small items would still fit.
#[test]
fn a_large_item_cannot_use_the_room_in_the_open_segments() {
    const MAX: usize = 8;
    let mut engine = Engine::with_config(config(MAX));
    // Five full segments and 32 items in the head.
    let loaded = 5 * PER_SEGMENT + 32;
    for i in 0..loaded {
        assert_eq!(put(&mut engine, i), STORED);
    }
    // Large items of 1000 bytes: four fit in the segment's worth of room
    // that is left next to the cleaner's.
    let large = |engine: &mut Engine, i: u32| {
        write(engine, &key(10_000 + i), &[9; 976], SetOptions::new(), 0)
    };
    for i in 0..4 {
        assert_eq!(large(&mut engine, i), STORED);
    }
    assert_eq!(large(&mut engine, 4), REFUSED);

    // All but one of the items in the head die. Now 4032 bytes of the head
    // hold nothing: 1984 of dead entries and 2048 never written.
    for i in 5 * PER_SEGMENT + 1..loaded {
        assert!(engine.del(&key(i), 0));
    }
    let stats = engine.log_stats();
    assert_eq!(
        (stats.dead_open_bytes, stats.dead_closed_bytes),
        (31 * ITEM, 0)
    );
    // The large item is refused all the same...
    assert_eq!(large(&mut engine, 4), REFUSED);
    assert!(!engine.room_pending(0));
    assert_eq!(engine.cleaner_stats().segments, 0);
    // ...while small items go into that room.
    for i in 0..32 {
        assert_eq!(put(&mut engine, 20_000 + i), STORED);
    }
    engine.check_invariants();
}

/// The rule the cases above add up to, held against a random workload: a
/// write of an item that fits in the log is refused only when the log
/// holds all the segments the head may open and every one of them has less
/// than one item's worth (the largest the log stores) of bytes that are
/// not live.
#[test]
fn a_write_is_refused_only_when_every_segment_is_nearly_all_live() {
    const MAX: usize = if cfg!(miri) { 5 } else { 8 };
    let ops = if cfg!(miri) { 1_500 } else { 60_000 };
    let verify_every = if cfg!(miri) { 500 } else { 2_000 };
    // Four times as many keys as fit.
    let universe = (MAX * SEGMENT / 64) as u64;
    let mut engine = Engine::with_config(config(MAX));
    let mut model = HashMapStore::new();
    let mut rng = Rng(0xf011);
    let mut refused = 0;
    let mut least_live = usize::MAX;
    for op in 0..ops {
        let key = key(rng.below(universe) as u32);
        match rng.below(8) {
            0 | 1 => {
                assert_eq!(engine.del(&key, 0), model.del(&key, 0));
            }
            // The event loop's own cleaner step, so that a write can come
            // while a segment is being cleaned.
            2 => {
                engine.clean(128, 0);
            }
            _ => {
                // Items of 24 to 512 bytes.
                let value = vec![op as u8; rng.below(489) as usize];
                let result = write(&mut engine, &key, &value, SetOptions::new(), 0);
                if result.is_ok() {
                    model.set(&key, &value, SetOptions::new(), 0).unwrap();
                } else {
                    assert_eq!(result, REFUSED);
                    refused += 1;
                    let segments = engine.log_live_per_segment();
                    assert_eq!(segments.len(), MAX - 1, "refused before the log was full");
                    for live in segments {
                        assert!(
                            SEGMENT - live < MAX_ITEM,
                            "op {op}: refused with {} bytes of a segment not live: {:?}",
                            SEGMENT - live,
                            engine.log_stats()
                        );
                    }
                    let live = engine.log_stats().live_bytes;
                    least_live = least_live.min(live);
                }
            }
        }
        if op % verify_every == 0 {
            engine.check_invariants();
            for i in 0..universe as u32 {
                let expected = model.peek_entry(&self::key(i), 0).map(|(value, _)| value);
                assert_eq!(engine.get(&self::key(i), 0), expected, "op {op}, key {i}");
            }
        }
    }
    assert!(refused > ops / 100, "only {refused} writes were refused");
    println!(
        "{refused} of {ops} operations refused; least live bytes at a refusal: {least_live} of {}",
        (MAX - 1) * SEGMENT
    );
}

/// Making room comes to an end when there is none to make: a log full of
/// live data refuses a write without a single cleaner step, also while a
/// snapshot is being taken, and the snapshot is not disturbed.
#[test]
fn a_log_full_of_live_data_refuses_at_once_during_a_snapshot() {
    const MAX: usize = 8;
    let config = config(MAX);
    let mut engine = Engine::with_config(config);
    let mut model = HashMapStore::new();
    let stored = fill(&mut engine, 0);
    assert_eq!(stored as usize, (MAX - 1) * PER_SEGMENT as usize);
    for i in 0..stored {
        model.set(&key(i), &VALUE, SetOptions::new(), 0).unwrap();
    }

    let mut snapshot = Taking::begin(&mut engine, &model, 0);
    // The snapshot is under way: some of the index is serialized, most of
    // it is not.
    engine.snapshot_step(1);
    let before = (engine.log_stats(), engine.len(), engine.cleaner_stats());
    let mut relieve = |engine: &mut Engine| snapshot.drain(engine);
    let new = SetOptions::new();
    // A new key, a longer and a shorter value for an old one.
    for (key, len) in [(key(100_000), 40), (key(3), 41), (key(stored - 1), 8)] {
        let (result, steps) = write_with(&mut engine, &key, &[1; 64][..len], new, 0, &mut relieve);
        assert_eq!((result, steps), (REFUSED, 0));
    }
    // A deadline for a key that has none needs room too.
    assert_eq!(
        engine.set_expiry(&key(5), SetExpiry::At(500), 0),
        Err(StoreError::OutOfMemory)
    );
    assert_eq!(
        make_room(&mut engine, ROOM_STEP, 0, &mut relieve),
        (false, 0)
    );
    assert_eq!(
        (engine.log_stats(), engine.len(), engine.cleaner_stats()),
        before
    );
    assert!(engine.snapshot_active());
    snapshot.finish(&mut engine, config, "refused writes during a snapshot");
    engine.check_invariants();
}

/// Making room during a snapshot: every cleaner step serializes at most
/// one index segment and still gets somewhere, so a write that has to
/// clean first finds its room in a bounded number of steps, and a write
/// that finds none is refused. The snapshot shows the keys as they were
/// when it began.
#[test]
fn writes_that_clean_first_get_through_a_snapshot() {
    const MAX: usize = 8;
    let config = config(MAX);
    let mut engine = Engine::with_config(config);
    let mut model = HashMapStore::new();
    let stored = fill(&mut engine, 0);
    // One item in four dies, in every segment.
    let mut deleted = 0;
    for i in 0..stored {
        if i % 4 == 0 {
            assert!(engine.del(&key(i), 0));
            deleted += 1;
        } else {
            model.set(&key(i), &VALUE, SetOptions::new(), 0).unwrap();
        }
    }

    let mut snapshot = Taking::begin(&mut engine, &model, 0);
    engine.snapshot_step(1);
    // New keys until one is refused. The server empties the snapshot
    // buffer before a step when it is over its limit; here, every time.
    let mut most_steps = 0;
    let mut written = 0;
    loop {
        let key = key(100_000 + written);
        let mut relieve = |engine: &mut Engine| snapshot.drain(engine);
        let (result, steps) = write_with(
            &mut engine,
            &key,
            &VALUE,
            SetOptions::new(),
            0,
            &mut relieve,
        );
        most_steps = most_steps.max(steps);
        if result.is_err() {
            assert_eq!(result, REFUSED);
            break;
        }
        model.set(&key, &VALUE, SetOptions::new(), 0).unwrap();
        written += 1;
        assert!(written <= deleted, "more was written than had been freed");
    }
    // What was deleted is room again, but for less than an item's worth
    // per segment.
    assert!(
        written + (MAX as u32 - 1) * (MAX_ITEM / ITEM) as u32 > deleted,
        "{written} keys fit after {deleted} were deleted"
    );
    // A step is one entry here. A write waits for the segment in progress
    // and at most a few more: the entries of a segment, and the searches
    // of the segment table.
    assert!(most_steps > 0, "no write had to clean");
    assert!(
        most_steps <= 4 * (PER_SEGMENT as usize + 2 * MAX),
        "a write took {most_steps} cleaner steps"
    );
    assert!(engine.snapshot_active());
    engine.check_invariants();
    // The image is the one of the moment the snapshot began: without the
    // keys written since.
    snapshot.finish(&mut engine, config, "writes that clean during a snapshot");
    for i in 0..stored {
        let expected = (i % 4 != 0).then_some(&VALUE[..]);
        assert_eq!(engine.get(&key(i), 0), expected);
    }
    assert_eq!(engine.len(), model.entries().count());
}

/// How long a write is held up when it finds the log full and has to run
/// the cleaner first: the time from the first attempt to the one that
/// succeeds, with segments of the default size and the cleaner step the
/// server uses. Nothing is asserted about the times; they are printed.
///
/// The log is kept full the hard way: a set of keys that takes up a given
/// share of the limit is overwritten at random with values of changing
/// size, and the cleaner only ever runs for a write that was refused.
#[test]
#[ignore = "a measurement: run in release mode with --nocapture"]
fn hold_up_of_a_write_that_cleans_first() {
    use std::time::Instant;
    const MIB: usize = 1 << 20;
    const LIMIT: usize = 64 * MIB;
    /// `ROOM_STEP_BYTES` of the server.
    const STEP: usize = 64 * 1024;
    const HELD_UP: usize = 2_000;

    println!(
        "limit {} MiB, values of 100 to 399 bytes, {HELD_UP} held-up writes per row",
        LIMIT / MIB
    );
    println!(
        "live share   writes per held-up   median us   p90 us   p99 us   max us   segments cleaned   KiB copied"
    );
    for (live, of) in [(1, 8), (1, 2), (3, 4), (7, 8), (15, 16)] {
        let mut engine = Engine::with_memory_limit(LIMIT);
        let mut rng = Rng(0x5eed + live as u64);
        let value = [0x5A; 400];
        // An item is its value, a 16-byte key and 8 bytes of header; the
        // values are 250 bytes on average.
        let keys = (LIMIT / of * live / (250 + 24)) as u64;
        let set = |engine: &mut Engine, rng: &mut Rng, i: u64| -> bool {
            let key = key(i as u32);
            let value = &value[..100 + rng.below(300) as usize];
            let mut refused = false;
            loop {
                match engine.set(&key, value, SetOptions::new(), 0) {
                    Ok(_) => return refused,
                    Err(error) => assert_eq!(error, StoreError::OutOfMemory),
                }
                refused = true;
                let (released, _) = make_room(engine, STEP, 0, &mut |_| {});
                assert!(released, "refused with {:?}", engine.log_stats());
            }
        };
        for i in 0..keys {
            set(&mut engine, &mut rng, i);
        }
        // Overwrites until the log has filled up for the first time.
        loop {
            let i = rng.below(keys);
            if set(&mut engine, &mut rng, i) {
                break;
            }
        }

        let mut times = Vec::with_capacity(HELD_UP);
        let before = engine.cleaner_stats();
        let mut writes = 0u64;
        while times.len() < HELD_UP {
            let i = rng.below(keys);
            writes += 1;
            let start = Instant::now();
            if set(&mut engine, &mut rng, i) {
                times.push(start.elapsed());
            }
        }
        let after = engine.cleaner_stats();
        times.sort();
        let us = |index: usize| times[index].as_secs_f64() * 1e6;
        println!(
            "{live:>6}/{of:<4}   {:>18.0}   {:>9.0}   {:>6.0}   {:>6.0}   {:>6.0}   {:>16.2}   {:>10.0}",
            writes as f64 / HELD_UP as f64,
            us(HELD_UP / 2),
            us(HELD_UP * 9 / 10),
            us(HELD_UP * 99 / 100),
            us(HELD_UP - 1),
            (after.segments - before.segments) as f64 / HELD_UP as f64,
            (after.copied_bytes - before.copied_bytes) as f64 / HELD_UP as f64 / 1024.0,
        );
        assert!(engine.log_stats().segments <= LIMIT / MIB);
    }
}
