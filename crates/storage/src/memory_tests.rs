//! Memory cost per key, computed from the engine's own layout.
//!
//! These tests load an [`Engine`] and divide [`Engine::memory_usage`] by the
//! key count. Nothing here measures the process: the figure is what the slab
//! pages and the index have reserved, so it is exact and reproducible.

use crate::{Engine, MemoryUsage, SetOptions, SetOutcome, ShardStore};

/// The reference workload: 16-byte key, 32-byte value, every key with a TTL.
const KEY_LEN: usize = 16;
const VALUE_LEN: usize = 32;

/// Upper bound the design must stay under for the reference workload.
const BUDGET_BYTES_PER_KEY: f64 = 80.0;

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
    println!("    keys   total B/key   slab B/key   index B/key");
    for sample in samples.iter().filter(|s| highlight.contains(&s.keys)) {
        println!(
            "{:>8}   {:>11.2}   {:>10.2}   {:>11.2}",
            sample.keys,
            sample.total(),
            per_key(sample.usage.slab, sample.keys),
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
        // 64-byte chunk + 9-byte slot: nothing can be cheaper than this.
        assert!(
            sample.total() >= 73.0,
            "accounting lost memory: {sample:?}",
            sample = sample.total()
        );
    }
}

/// 16-byte key + 32-byte value + deadline is a 64-byte item: no slab waste.
#[test]
fn reference_item_fills_a_64_byte_chunk() {
    use crate::item::item_size;
    use crate::slab::{class_of, class_size};
    let size = item_size(KEY_LEN, VALUE_LEN, true);
    assert_eq!(size, 64);
    assert_eq!(class_size(class_of(size)), 64);
    // Without a deadline the item is 8 bytes smaller and so is its chunk.
    assert_eq!(
        class_size(class_of(item_size(KEY_LEN, VALUE_LEN, false))),
        56
    );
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
/// cargo test -p overkilldb-storage --release -- --ignored --nocapture bytes_per_key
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
/// 1 MiB slab page per size class, which is a fixed cost and not a per-key
/// one (10 B/key at 100K keys, 1 B/key at 1M).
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
/// finds the keys, emptied slab pages go back to the allocator and emptied
/// index segments shrink.
#[test]
#[cfg_attr(miri, ignore = "loads 1M keys")]
fn memory_returns_to_baseline_after_mass_expiry() {
    const KEYS: u64 = 1_000_000;
    const SURVIVORS: u64 = 1_000;
    let mut engine = Engine::new();
    let baseline = engine.memory_usage().total();

    // A few keys without a deadline, written first so that they share slab
    // pages with nothing else, then a million keys that expire at 60 s.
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
         (slab {} B, index {} B)",
        loaded.total(),
        after.total(),
        after.slab,
        after.index
    );
    // What is left: the survivors, one spare 1 MiB slab page, the tables of
    // pages and segments that are now vacant, and the segments at their
    // minimum size. Together under 2% of the loaded size.
    assert!(
        after.total() <= small + (1 << 20) + loaded.total() / 100,
        "{after:?} after a mass expiry, {loaded:?} before"
    );
    assert!(after.slab <= 3 << 20, "{after:?}");
    // The survivors are intact, and the freed memory is used again.
    for i in (0..SURVIVORS).step_by(7) {
        assert_eq!(engine.get(&key(u64::MAX - i), 61_001), Some(&value[..]));
    }
    load(&mut engine, 0, KEYS);
    assert!(engine.memory_usage().total() <= loaded.total() + loaded.total() / 50);
}
