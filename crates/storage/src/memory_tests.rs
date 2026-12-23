//! Memory cost per key, computed from the engine's own layout.
//!
//! These tests load an [`Engine`] and divide [`Engine::memory_usage`] by the
//! key count. Nothing here measures the process: the figure is what the log
//! segments and the index have reserved, so it is exact and reproducible.
//!
//! The second half is about memory coming back: after a mass expiry, after
//! most keys are deleted, and under workloads that overwrite all the time.

use crate::{Engine, MemoryUsage, SetOptions, SetOutcome, ShardStore};

/// The reference workload: 16-byte key, 32-byte value, every key with a TTL.
const KEY_LEN: usize = 16;
const VALUE_LEN: usize = 32;

/// Upper bound the design must stay under for the reference workload: a
/// 64-byte item, 9 bytes of index slot at a load factor of 0.75 at worst,
/// and the fixed costs (one partly used log segment, the directory), which
/// weigh most at the smallest key count checked.
const BUDGET_BYTES_PER_KEY: f64 = 78.0;

fn key(i: u64) -> [u8; KEY_LEN] {
    let mut key = [0u8; KEY_LEN];
    key[..8].copy_from_slice(&i.to_le_bytes());
    key[8..].copy_from_slice(&i.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes());
    key
}

fn load(engine: &mut Engine, from: u64, to: u64) {
    let value = [0x5A; VALUE_LEN];
    for i in from..to {
        let options = SetOptions::if_absent().expire_at(60_000 + i % 1_000);
        assert_eq!(
            engine.set(&key(i), &value, options, 0),
            Ok(SetOutcome::Stored)
        );
    }
}

fn per_key(bytes: usize, keys: u64) -> f64 {
    bytes as f64 / keys as f64
}

struct Sample {
    keys: u64,
    usage: MemoryUsage,
}

impl Sample {
    fn total(&self) -> f64 {
        per_key(self.usage.total(), self.keys)
    }
}

/// Loads `max_keys` keys and samples the memory usage every `step` keys from
/// `first` on.
fn sweep(first: u64, step: u64, max_keys: u64) -> Vec<Sample> {
    let mut engine = Engine::new();
    let mut samples = Vec::new();
    let mut loaded = 0;
    let mut next = first;
    while next <= max_keys {
        load(&mut engine, loaded, next);
        loaded = next;
        assert_eq!(engine.len() as u64, loaded);
        samples.push(Sample {
            keys: loaded,
            usage: engine.memory_usage(),
        });
        next += step;
    }
    // The data is really there.
    for i in (0..loaded).step_by(9_973) {
        assert_eq!(engine.get(&key(i), 0), Some(&[0x5A; VALUE_LEN][..]));
    }
    samples
}

fn report_and_check(samples: &[Sample], highlight: &[u64]) {
    println!("    keys   total B/key    log B/key   index B/key");
    for sample in samples.iter().filter(|s| highlight.contains(&s.keys)) {
        println!(
            "{:>8}   {:>11.2}   {:>10.2}   {:>11.2}",
            sample.keys,
            sample.total(),
            per_key(sample.usage.log, sample.keys),
            per_key(sample.usage.index, sample.keys),
        );
    }
    let min = samples.iter().map(Sample::total).fold(f64::MAX, f64::min);
    let max = samples.iter().map(Sample::total).fold(f64::MIN, f64::max);
    println!(
        "range over {} key counts from {} to {}: {min:.2} to {max:.2} B/key",
        samples.len(),
        samples[0].keys,
        samples[samples.len() - 1].keys,
    );

    for sample in samples {
        assert_eq!(sample.usage.large, 0);
        assert!(
            sample.total() <= BUDGET_BYTES_PER_KEY,
            "{} keys cost {:.2} B/key, over the budget of {BUDGET_BYTES_PER_KEY}",
            sample.keys,
            sample.total()
        );
        // 64-byte item + 9-byte slot: nothing can be cheaper than this.
        assert!(
            sample.total() >= 73.0,
            "accounting lost memory: {sample:?}",
            sample = sample.total()
        );
    }
}

/// An item takes exactly its own size in the log, whatever that is: there
/// are no size classes to round up to and no padding between entries.
#[test]
fn an_item_takes_exactly_its_size_in_the_log() {
    use crate::item::item_size;
    // The reference item: 8-byte header, 8-byte deadline, key and value.
    assert_eq!(item_size(KEY_LEN, VALUE_LEN, true), 64);
    assert_eq!(item_size(KEY_LEN, VALUE_LEN, false), 56);

    let keys: u64 = if cfg!(miri) { 50 } else { 10_000 };
    for value_len in [0usize, 1, 5, 32, 33, 40, 41, 100, 257, 1_000] {
        for deadline in [None, Some(60_000)] {
            let mut engine = Engine::new();
            let value = vec![0x5A; value_len];
            for i in 0..keys {
                let mut options = SetOptions::new();
                if let Some(deadline) = deadline {
                    options = options.expire_at(deadline);
                }
                engine.set(&key(i), &value, options, 0).unwrap();
            }
            let stats = engine.log_stats();
            let size = item_size(KEY_LEN, value_len, deadline.is_some());
            assert_eq!(stats.live_bytes, keys as usize * size, "{value_len}");
            // The only bytes lost are at the end of closed segments, where
            // the next item did not fit: less than one item per segment.
            assert!(
                stats.dead_bytes < stats.segments * size,
                "{value_len}: {stats:?}"
            );
        }
    }
}

/// Bytes per key at 1M, 4M, 10M and 16M keys, and at every 250K in between.
///
/// The cost of a hash table per key depends on where the key count falls
/// relative to its growth steps, so one key count proves little: this checks
/// 61 of them and reports the range.
///
/// Ignored by default because it loads 16M keys (about 1.3 GB, and close to a
/// minute in a debug build). CI runs it in release mode:
///
/// ```sh
/// cargo test -p shardcoredb-storage --release -- --ignored --nocapture bytes_per_key
/// ```
#[test]
#[ignore = "loads 16M keys; run in release mode"]
fn bytes_per_key_1m_to_16m() {
    let samples = sweep(1_000_000, 250_000, 16_000_000);
    assert_eq!(samples.len(), 61);
    report_and_check(&samples, &[1_000_000, 4_000_000, 10_000_000, 16_000_000]);
}

/// The part of the sweep above that is cheap enough to run on every
/// `cargo test`: 1M to 4M keys, which spans two doublings of the table.
#[test]
#[cfg_attr(miri, ignore = "loads 4M keys")]
fn bytes_per_key_1m_to_4m() {
    let samples = sweep(1_000_000, 250_000, 4_000_000);
    report_and_check(&samples, &[1_000_000, 2_000_000, 4_000_000]);
}

/// The index alone at small key counts, in steps of 1000 keys, where a single
/// segment growing or splitting is a visible fraction of the table.
///
/// The total is not checked here: a small shard always has one partly used
/// 1 MiB log segment, which is a fixed cost and not a per-key one (10 B/key
/// at 100K keys, 1 B/key at 1M).
#[test]
#[cfg_attr(miri, ignore = "loads 400K keys")]
fn index_bytes_per_key_at_small_key_counts() {
    let samples = sweep(20_000, 1_000, 400_000);
    let index = |s: &Sample| per_key(s.usage.index, s.keys);
    let min = samples.iter().map(index).fold(f64::MAX, f64::min);
    let max = samples.iter().map(index).fold(f64::MIN, f64::max);
    println!(
        "index, {} key counts from {} to {}: {min:.2} to {max:.2} B/key",
        samples.len(),
        samples[0].keys,
        samples[samples.len() - 1].keys,
    );
    // 9 bytes per slot at a load factor between 0.75 and 0.875 is 10.3 to 12
    // bytes per key; the rest is the directory and segment headers.
    assert!(min >= 9.0 / 0.875, "{min}");
    assert!(max <= 12.25, "{max}");
}

/// Memory goes down again after a mass expiry that nobody reads: the sweep
/// finds the keys, emptied log segments go back to the allocator and emptied
/// index segments shrink.
#[test]
#[cfg_attr(miri, ignore = "loads 1M keys")]
fn memory_returns_to_baseline_after_mass_expiry() {
    const KEYS: u64 = 1_000_000;
    const SURVIVORS: u64 = 1_000;
    let mut engine = Engine::new();
    let baseline = engine.memory_usage().total();

    // A few keys without a deadline, then a million keys that expire at
    // 60 s.
    let value = [0x5A; VALUE_LEN];
    for i in 0..SURVIVORS {
        engine
            .set(&key(u64::MAX - i), &value, SetOptions::new(), 0)
            .unwrap();
    }
    let small = engine.memory_usage().total();
    load(&mut engine, 0, KEYS);
    let loaded = engine.memory_usage();
    assert!(loaded.total() > 70 * KEYS as usize);
    assert_eq!(engine.expiring() as u64, KEYS);

    // Before the deadlines pass, sweeping frees nothing.
    let mut steps = 0;
    while !engine.sweep(1024, 59_000).pass_completed {
        steps += 1;
    }
    assert!(
        steps > 100,
        "one pass took {steps} steps: the budget is not honoured"
    );
    assert_eq!(engine.len() as u64, KEYS + SURVIVORS);
    assert_eq!(engine.memory_usage(), loaded);

    // After them, nothing but the sweep touches the keys.
    for _ in 0..2 {
        while !engine.sweep(1024, 61_001).pass_completed {}
    }
    assert_eq!(engine.len() as u64, SURVIVORS);
    assert_eq!(engine.expiring(), 0);
    let after = engine.memory_usage();
    println!(
        "empty {baseline} B, {SURVIVORS} keys {small} B, {KEYS} more keys {} B, after expiry {} B \
         (log {} B, index {} B)",
        loaded.total(),
        after.total(),
        after.log,
        after.index
    );
    // What is left: the survivors, in the log segment they were written
    // to; one spare 1 MiB segment; the tables of log and index segments
    // that are now vacant; and the index segments at their minimum size.
    // Together under 2% of the loaded size.
    assert!(
        after.total() <= small + (1 << 20) + loaded.total() / 100,
        "{after:?} after a mass expiry, {loaded:?} before"
    );
    assert!(after.log <= 3 << 20, "{after:?}");
    // The survivors are intact, and the freed memory is used again.
    for i in (0..SURVIVORS).step_by(7) {
        assert_eq!(engine.get(&key(u64::MAX - i), 61_001), Some(&value[..]));
    }
    load(&mut engine, 0, KEYS);
    assert!(engine.memory_usage().total() <= loaded.total() + loaded.total() / 50);
}

/// SplitMix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

const MIB: usize = 1 << 20;

/// What one event-loop tick gives the cleaner in the server.
const CLEAN_STEP: usize = 64 * 1024;

/// After a random 90% of the keys are gone, half of them deleted and half
/// expired, the cleaner brings the memory the log holds down to what the
/// remaining keys need plus a stated slack.
///
/// The keys that go are spread evenly over the log, so hardly any segment
/// becomes empty by itself: a design that never moves an item keeps nearly
/// all of the memory here.
#[test]
#[cfg_attr(miri, ignore = "loads 1M keys")]
fn memory_follows_the_live_data_after_a_random_nine_tenths_are_gone() {
    const KEYS: u64 = 1_000_000;
    let mut rng = Rng(7);
    let value = [0x5A; VALUE_LEN];
    // What becomes of each key: 0 stays, 1 is deleted, 2 expires.
    let fate: Vec<u8> = (0..KEYS)
        .map(|_| match rng.below(20) {
            0..2 => 0,
            2..11 => 1,
            _ => 2,
        })
        .collect();

    let mut engine = Engine::new();
    for i in 0..KEYS {
        let deadline = if fate[i as usize] == 2 {
            60_000
        } else {
            600_000
        };
        let options = SetOptions::new().expire_at(deadline);
        engine.set(&key(i), &value, options, 0).unwrap();
    }
    let loaded = engine.memory_usage();
    let item = crate::item::item_size(KEY_LEN, VALUE_LEN, true);
    assert_eq!(engine.log_stats().live_bytes, KEYS as usize * item);

    // The deletes, and a sweep after the deadline of the keys that expire.
    for i in (0..KEYS).filter(|&i| fate[i as usize] == 1) {
        assert!(engine.del(&key(i), 0));
    }
    for _ in 0..2 {
        while !engine.sweep(1024, 60_001).pass_completed {}
    }
    let survivors = fate.iter().filter(|&&f| f == 0).count();
    assert_eq!(engine.len(), survivors);
    let live = survivors * item;
    let gone = engine.memory_usage();
    let stats = engine.log_stats();
    assert_eq!(stats.live_bytes, live);
    // Nine tenths of the items are dead, and the log is as large as it was.
    assert!(live * 9 < KEYS as usize * item, "{survivors} keys are left");
    assert!(
        gone.log >= loaded.log - loaded.log / 50,
        "{gone:?} after {loaded:?}: segments emptied by themselves"
    );
    assert!(stats.dead_bytes >= (KEYS as usize - survivors) * item);
    assert!(engine.clean_pending());

    // The cleaner, in steps of the size the server uses.
    let mut steps = 0u64;
    let mut moved = 0;
    loop {
        let step = engine.clean(CLEAN_STEP, 60_001);
        moved += step.relocated;
        steps += 1;
        if !step.pending {
            break;
        }
    }
    let cleaned = engine.memory_usage();
    let stats = engine.log_stats();
    println!(
        "{KEYS} keys: log {} B; {survivors} left ({live} B live): log {} B; after {steps} cleaner \
         steps that moved {moved} items: log {} B in {} segments, {} B dead",
        loaded.log, gone.log, cleaned.log, stats.segments, stats.dead_bytes
    );
    assert_eq!(stats.live_bytes, live);
    // The slack: the cleaner stops when the dead bytes are down to a fifth
    // of what the log holds (so the log is at most 1.25 times the live
    // data), and then there are the two open segments, the spare one, and
    // the one segment's worth of garbage below which it does not start.
    assert!(
        cleaned.log <= live + live / 4 + 4 * MIB,
        "{cleaned:?} for {live} live bytes"
    );
    assert!(cleaned.log * 5 < loaded.log, "{cleaned:?} after {loaded:?}");
    assert!(stats.dead_bytes <= stats.segments * MIB / 5 + 2 * MIB);
    // No more was copied than was live when the cleaner started.
    assert!(moved <= survivors);
    // The index shrank with the keys, as before.
    assert!(cleaned.index * 4 < loaded.index, "{cleaned:?}");
    engine.check_invariants();
    for i in 0..KEYS {
        let expected = (fate[i as usize] == 0).then_some(&value[..]);
        assert_eq!(engine.get(&key(i), 60_001), expected);
    }
}

/// Counters that are incremented all the time are updated in place: the
/// log does not grow, however many increments there are. Only an increment
/// that adds a digit leaves the old entry behind.
#[test]
#[cfg_attr(miri, ignore = "two million increments")]
fn hot_counters_do_not_grow_the_log() {
    const COUNTERS: u64 = 64;
    const INCREMENTS: u64 = 2_000_000;
    let keep = SetOptions {
        expiry: crate::SetExpiry::Keep,
        ..SetOptions::new()
    };
    let mut engine = Engine::new();
    // Other keys around the counters, so that there is a log to speak of.
    load(&mut engine, 1_000, 51_000);
    for i in 0..COUNTERS {
        // Half of the counters have a deadline, which an increment keeps.
        let options = if i % 2 == 0 {
            SetOptions::new()
        } else {
            SetOptions::new().expire_at(600_000)
        };
        engine.set(&key(i), b"0", options, 0).unwrap();
    }
    let before = (engine.memory_usage(), engine.log_stats());

    let mut rng = Rng(11);
    let mut in_place = 0u64;
    for _ in 0..INCREMENTS {
        let k = key(rng.below(COUNTERS));
        // What `INCR` does: read, add one, write back with `KEEPTTL`.
        let current = engine.get(&k, 0).unwrap();
        let digits = current.len();
        let count: u64 = std::str::from_utf8(current).unwrap().parse().unwrap();
        let next = (count + 1).to_string();
        let stats = engine.log_stats();
        engine.set(&k, next.as_bytes(), keep, 0).unwrap();
        if next.len() == digits {
            assert_eq!(
                engine.log_stats(),
                stats,
                "{count} + 1 was not written in place"
            );
            in_place += 1;
        }
        assert!(!engine.clean_pending());
    }
    let after = (engine.memory_usage(), engine.log_stats());
    println!(
        "{INCREMENTS} increments of {COUNTERS} counters, {in_place} in place: {} B dead before, \
         {} B after",
        before.1.dead_bytes, after.1.dead_bytes
    );
    // Each counter went from one digit to five: four entries left behind.
    assert_eq!(INCREMENTS - in_place, COUNTERS * 4);
    assert_eq!(after.0, before.0, "the engine's memory changed");
    assert_eq!(after.1.segments, before.1.segments);
    let left_behind = 4 * crate::item::item_size(KEY_LEN, 4, true);
    assert!(after.1.dead_bytes <= before.1.dead_bytes + COUNTERS as usize * left_behind);
    let sum: u64 = (0..COUNTERS)
        .map(|i| {
            let value = engine.get(&key(i), 0).unwrap();
            std::str::from_utf8(value).unwrap().parse::<u64>().unwrap()
        })
        .sum();
    assert_eq!(sum, INCREMENTS);
    engine.check_invariants();
}

/// Overwriting keys with values of other sizes all the time, with one
/// cleaner step for every few writes: the log reaches a steady state in
/// which the dead bytes stay around the cleaner's threshold instead of
/// growing with the number of writes.
#[test]
#[cfg_attr(miri, ignore = "three million writes")]
fn overwrites_with_changing_sizes_reach_a_steady_state() {
    const KEYS: u64 = 200_000;
    const WRITES: u64 = 3_000_000;
    /// One cleaner step for this many writes, as if every round of the
    /// event loop served this many.
    const WRITES_PER_STEP: u64 = 32;
    const SAMPLE_EVERY: u64 = 100_000;
    let mut rng = Rng(23);
    let buffer = [0xC3u8; 200];
    let mut engine = Engine::new();
    let mut live = 0usize;
    let mut lengths = vec![0u8; KEYS as usize];
    for i in 0..KEYS {
        let len = 8 + rng.below(193) as usize;
        engine
            .set(&key(i), &buffer[..len], SetOptions::new(), 0)
            .unwrap();
        lengths[i as usize] = len as u8;
        live += crate::item::item_size(KEY_LEN, len, false);
    }

    let mut moved = 0usize;
    let mut samples = Vec::new();
    for write in 1..=WRITES {
        let i = rng.below(KEYS);
        let len = 8 + rng.below(193) as usize;
        engine
            .set(&key(i), &buffer[..len], SetOptions::new(), 0)
            .unwrap();
        live -= crate::item::item_size(KEY_LEN, lengths[i as usize] as usize, false);
        live += crate::item::item_size(KEY_LEN, len, false);
        lengths[i as usize] = len as u8;
        if write % WRITES_PER_STEP == 0 {
            moved += engine.clean(CLEAN_STEP, 0).relocated;
        }
        if write % SAMPLE_EVERY == 0 {
            let stats = engine.log_stats();
            assert_eq!(stats.live_bytes, live);
            samples.push((engine.memory_usage().log, stats.dead_bytes));
        }
    }
    let peak = |samples: &[(usize, usize)]| {
        (
            samples.iter().map(|s| s.0).max().unwrap(),
            samples.iter().map(|s| s.1).max().unwrap(),
        )
    };
    let (early, late) = samples.split_at(samples.len() / 2);
    let (early_log, early_dead) = peak(&early[early.len() / 2..]);
    let (late_log, late_dead) = peak(late);
    println!(
        "{KEYS} keys, {live} B live, {WRITES} overwrites, {moved} items moved by the cleaner: the \
         log peaked at {early_log} B ({early_dead} B dead) in the second quarter and at \
         {late_log} B ({late_dead} B dead) in the second half"
    );
    // Live data stays where it is, give or take the random sizes.
    assert!(live > 20 * MIB && live < 30 * MIB);
    // The cleaner keeps up: at every sample of the second half the dead
    // bytes are within a fifth of what the log holds plus a few segments,
    // and so the log is within 1.25 times the live data plus a few segments.
    for &(log, dead) in late {
        assert!(
            dead <= log / 5 + 3 * MIB,
            "{dead} B dead in a log of {log} B"
        );
        assert!(log <= 30 * MIB * 5 / 4 + 4 * MIB, "a log of {log} B");
    }
    // And nothing creeps: the second half peaks where the second quarter
    // did, although it saw twice as many writes.
    assert!(
        late_log <= early_log + 2 * MIB,
        "{late_log} after {early_log}"
    );
    assert!(
        late_dead <= early_dead + 2 * MIB,
        "{late_dead} after {early_dead}"
    );
    engine.check_invariants();
    for i in (0..KEYS).step_by(97) {
        let len = lengths[i as usize] as usize;
        assert_eq!(engine.get(&key(i), 0), Some(&buffer[..len]));
    }
}

/// Items of other sizes than the reference one: the log holds each in
/// exactly its size, where an allocator with size classes rounds up.
#[test]
#[cfg_attr(miri, ignore = "loads 2M keys")]
fn bytes_per_key_for_other_item_sizes() {
    use crate::item::item_size;
    const KEYS: u64 = 500_000;
    println!("value B   deadline   item B   total B/key   log B/key   index B/key");
    for (value_len, deadline) in [(40usize, true), (100, true), (100, false), (180, true)] {
        let value = vec![0x5A; value_len];
        let mut engine = Engine::new();
        for i in 0..KEYS {
            let mut options = SetOptions::new();
            if deadline {
                options = options.expire_at(60_000);
            }
            engine.set(&key(i), &value, options, 0).unwrap();
        }
        let usage = engine.memory_usage();
        let item = item_size(KEY_LEN, value_len, deadline);
        println!(
            "{value_len:>7}   {deadline:>8}   {item:>6}   {:>11.2}   {:>9.2}   {:>11.2}",
            per_key(usage.total(), KEYS),
            per_key(usage.log, KEYS),
            per_key(usage.index, KEYS)
        );
        // The item itself, plus the partly used head segment (at most
        // 1 MiB, 2.1 B/key at this key count) and the segment table.
        let log = per_key(usage.log, KEYS);
        assert!(log >= item as f64 && log <= item as f64 + 2.5, "{log}");
        assert!(per_key(usage.total(), KEYS) <= item as f64 + 2.5 + 12.25);
    }
}
