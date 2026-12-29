//! Property tests: random operation sequences on [`Engine`] must behave
//! exactly like the same sequence on the [`HashMapStore`] model.

use proptest::prelude::*;

use crate::conformance::sweep_all;
use crate::engine::{Config, Engine};
use crate::index::IndexConfig;
use crate::log::MAX_ITEM;
use crate::{HashMapStore, SetCondition, SetExpiry, SetOptions, ShardStore};

#[derive(Clone, Debug)]
enum Op {
    Set {
        key: u16,
        value_len: usize,
        fill: u8,
        condition: SetCondition,
        expiry: Deadline,
    },
    Get(u16),
    Del(u16),
    Expiry(u16),
    /// `EXPIRE` and friends, and `PERSIST` (`Deadline::Never`).
    SetExpiry(u16, Deadline),
    /// One sweep step with this budget.
    Sweep(usize),
    /// Sweep steps until every key has been looked at.
    SweepAll(usize),
    /// One step of the log cleaner with this budget.
    Clean(usize),
    /// Cleaner steps until it has nothing left to do.
    CleanAll(usize),
    Advance(u64),
    /// Both prefetch hints for a key; they must change nothing.
    Prefetch(u16),
}

/// Deadlines are generated relative to the current time so that both live and
/// expired keys are common whatever the clock has advanced to.
#[derive(Clone, Copy, Debug)]
enum Deadline {
    Never,
    In(u64),
    Ago(u64),
    /// Whatever the key has now (`KEEPTTL`).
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

/// Number of distinct keys. Small enough that operations collide on the same
/// keys all the time, large enough to split segments many times with the tiny
/// configuration.
const KEYS: u16 = 400;

/// Key `id` as bytes. Lengths cover empty, short, the 255/256 boundary of the
/// compact header, and keys that are large items on their own.
fn key_bytes(id: u16) -> Vec<u8> {
    let len = match id % 20 {
        0 if id == 0 => 0,
        1 => 255,
        2 => 256,
        3 => 300,
        4 => MAX_ITEM + 50,
        _ => 2 + (id as usize % 40),
    };
    let mut key = vec![b'k'; len];
    // Distinct ids must give distinct keys: stamp the id into the tail.
    if len >= 2 {
        key[len - 2..].copy_from_slice(&id.to_le_bytes());
    }
    key
}

fn op() -> impl Strategy<Value = Op> {
    let key = prop_oneof![
        // A hot set, so overwrites, deletes and expiries hit existing keys...
        4 => 0..24u16,
        // ...and the whole universe, so the table grows and shrinks.
        3 => 0..KEYS,
    ];
    let value_len = prop_oneof![
        12 => 0..96usize,
        // Around the largest item the log stores itself, with tiny segments
        // and with the default ones, and the large-item path.
        2 => 448..576usize,
        2 => MAX_ITEM - 64..MAX_ITEM + 64,
        // Past the 16-bit length of the compact header.
        1 => 65_500..65_600usize,
    ];
    let condition = prop_oneof![
        3 => Just(SetCondition::Always),
        2 => Just(SetCondition::IfAbsent),
        1 => Just(SetCondition::IfPresent),
    ];
    let expiry = prop_oneof![
        2 => Just(Deadline::Never),
        5 => (0..60u64).prop_map(Deadline::In),
        1 => (1..5u64).prop_map(Deadline::Ago),
        2 => Just(Deadline::Keep),
    ];
    prop_oneof![
        8 => (key.clone(), value_len, any::<u8>(), condition, expiry.clone()).prop_map(
            |(key, value_len, fill, condition, expiry)| Op::Set {
                key,
                value_len,
                fill,
                condition,
                expiry,
            }
        ),
        4 => key.clone().prop_map(Op::Get),
        3 => key.clone().prop_map(Op::Del),
        2 => key.clone().prop_map(Op::Expiry),
        4 => (key.clone(), expiry).prop_map(|(key, expiry)| Op::SetExpiry(key, expiry)),
        3 => prop_oneof![1..40usize, 200..2_000usize].prop_map(Op::Sweep),
        1 => (1..300usize).prop_map(Op::SweepAll),
        3 => prop_oneof![1..200usize, 1_000..100_000usize].prop_map(Op::Clean),
        1 => (64..10_000usize).prop_map(Op::CleanAll),
        2 => (0..25u64).prop_map(Op::Advance),
        2 => key.prop_map(Op::Prefetch),
    ]
}

/// Applies `ops` to an engine and to the model, comparing every result.
///
/// The two stores remove expired keys at different moments once sweeps are
/// involved (the engine sweeps in steps, the model all at once), so what is
/// compared is what a client can see, plus two things about the sweep: it
/// never removes a live key, and after a complete walk no expired key is
/// left. The cleaner moves items and removes expired ones as it goes; it
/// must be invisible but for that.
fn run(config: Config, ops: &[Op]) -> Result<(), TestCaseError> {
    let mut engine = Engine::with_config(config);
    let mut model = HashMapStore::new();
    // Start well above zero so `Deadline::Ago` cannot underflow.
    let mut now = 1_000u64;
    let mut peak_log = 0;

    for (step, op) in ops.iter().enumerate() {
        match *op {
            Op::Set {
                key,
                value_len,
                fill,
                condition,
                expiry,
            } => {
                let key = key_bytes(key);
                let value = vec![fill; value_len];
                let options = SetOptions {
                    condition,
                    expiry: expiry.at(now),
                };
                prop_assert_eq!(
                    engine.set(&key, &value, options, now),
                    model.set(&key, &value, options, now),
                    "step {}: {:?}",
                    step,
                    op
                );
            }
            Op::Get(key) => {
                let key = key_bytes(key);
                prop_assert_eq!(engine.get(&key, now), model.get(&key, now), "step {}", step);
            }
            Op::Del(key) => {
                let key = key_bytes(key);
                prop_assert_eq!(engine.del(&key, now), model.del(&key, now), "step {}", step);
            }
            Op::Expiry(key) => {
                let key = key_bytes(key);
                prop_assert_eq!(
                    engine.expiry(&key, now),
                    model.expiry(&key, now),
                    "step {}",
                    step
                );
            }
            Op::SetExpiry(key, expiry) => {
                let key = key_bytes(key);
                prop_assert_eq!(
                    engine.set_expiry(&key, expiry.at(now), now),
                    model.set_expiry(&key, expiry.at(now), now),
                    "step {}: {:?}",
                    step,
                    op
                );
            }
            Op::Sweep(budget) => {
                let before = engine.len();
                let swept = engine.sweep(budget, now);
                // A step removes no more than it may look at (in whole
                // groups of 8 slots)...
                prop_assert!(swept.removed <= budget.div_ceil(8) * 8, "step {}", step);
                prop_assert_eq!(engine.len(), before - swept.removed, "step {}", step);
                // ...and only expired keys: the model drops all of them, and
                // the engine must still hold everything the model holds.
                model.sweep(usize::MAX, now);
                prop_assert!(engine.len() >= model.len(), "step {}", step);
            }
            Op::SweepAll(budget) => {
                sweep_all(&mut engine, budget, now);
                model.sweep(usize::MAX, now);
                // Nothing expired is left, and nothing live was removed.
                prop_assert_eq!(engine.len(), model.len(), "step {}", step);
            }
            Op::Clean(budget) => {
                let before = engine.len();
                let cleaned = engine.clean(budget, now);
                // It removes nothing but the expired keys it reports.
                prop_assert_eq!(engine.len(), before - cleaned.expired, "step {}", step);
                model.sweep(usize::MAX, now);
                prop_assert!(engine.len() >= model.len(), "step {}", step);
            }
            Op::CleanAll(budget) => {
                engine.clean_to_quiescence(budget, now);
                prop_assert!(!engine.clean_pending(), "step {}", step);
                model.sweep(usize::MAX, now);
            }
            Op::Advance(ms) => now += ms,
            Op::Prefetch(key) => {
                let key = key_bytes(key);
                let (len, expiring) = (engine.len(), engine.expiring());
                engine.prefetch_index(&key);
                engine.prefetch_item(&key);
                prop_assert_eq!(
                    (engine.len(), engine.expiring()),
                    (len, expiring),
                    "step {}",
                    step
                );
            }
        }
        // Expired keys the engine has not come across yet are still counted.
        prop_assert!(engine.len() >= model.len(), "step {}: {:?}", step, op);
        prop_assert!(
            engine.expiring() >= model.expiring(),
            "step {}: {:?}",
            step,
            op
        );
        peak_log = peak_log.max(engine.memory_usage().log);
        if step % 64 == 0 {
            engine.check_invariants();
        }
    }

    engine.check_invariants();
    // Final sweep over the whole key universe.
    for id in 0..KEYS {
        let key = key_bytes(id);
        prop_assert_eq!(engine.expiry(&key, now), model.expiry(&key, now));
        prop_assert_eq!(engine.get(&key, now), model.get(&key, now));
    }
    // Every key was just looked up, which removed the expired ones.
    prop_assert_eq!(engine.len(), model.len());
    prop_assert_eq!(engine.expiring(), model.expiring());
    engine.check_invariants();

    // Mass expiry: give every key that is left a deadline that has passed
    // and let the sweep find them. Every log segment is given back but the
    // spare one (the cleaner gets a last turn, to let go of a segment it
    // may be in the middle of); what else remains is the segment table, a
    // small fraction of the segments it once described.
    for id in 0..KEYS {
        engine
            .set_expiry(&key_bytes(id), SetExpiry::At(now), now)
            .unwrap();
    }
    sweep_all(&mut engine, 64, now + 1);
    prop_assert_eq!(engine.len(), 0);
    prop_assert_eq!(engine.expiring(), 0);
    engine.check_invariants();
    engine.clean_to_quiescence(4096, now + 1);
    let log = engine.memory_usage().log;
    prop_assert!(
        log <= config.segment_size + peak_log / 16 + 512,
        "the log holds {} bytes after everything expired (peak {})",
        log,
        peak_log
    );
    let stats = engine.log_stats();
    prop_assert_eq!((stats.live_bytes, stats.dead_bytes), (0, 0));
    Ok(())
}

fn proptest_config() -> ProptestConfig {
    ProptestConfig {
        // Miri is roughly a thousand times slower; a few short cases still
        // walk every code path of the tiny configuration.
        cases: if cfg!(miri) { 2 } else { 256 },
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

const MAX_OPS: usize = if cfg!(miri) { 120 } else { 3_000 };

/// Tiny index and log segments: a few hundred keys go through growth,
/// splits, rebases, the depth limit, tombstone purges, shrinking, log
/// segment turnover and cleaning.
const TINY: Config = Config {
    segment_size: 4096,
    max_segments: usize::MAX,
    index: IndexConfig {
        min_groups: 1,
        max_groups: 2,
        max_depth: 5,
        max_rel_depth: 2,
    },
};

proptest! {
    #![proptest_config(proptest_config())]

    #[test]
    fn engine_matches_model_tiny_config(ops in prop::collection::vec(op(), 1..MAX_OPS)) {
        run(TINY, &ops)?;
    }

    #[test]
    fn engine_matches_model_default_config(ops in prop::collection::vec(op(), 1..MAX_OPS)) {
        run(Config::default(), &ops)?;
    }
}

#[test]
fn key_universe_is_distinct() {
    let mut keys: Vec<Vec<u8>> = (0..KEYS).map(key_bytes).collect();
    keys.sort();
    keys.dedup();
    assert_eq!(keys.len(), KEYS as usize);
}

/// The tiny configuration really reaches the interesting index states.
#[test]
fn tiny_config_splits() {
    let mut engine = Engine::with_config(TINY);
    for id in 0..KEYS {
        engine
            .set(&key_bytes(id), b"v", SetOptions::new(), 0)
            .unwrap();
    }
    assert_eq!(engine.segment_count(), 1 << TINY.index.max_depth);
    engine.check_invariants();
}
