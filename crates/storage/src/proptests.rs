//! Property tests: random operation sequences on [`Engine`] must behave
//! exactly like the same sequence on the [`HashMapStore`] model.

use proptest::prelude::*;

use crate::engine::{Config, Engine};
use crate::index::IndexConfig;
use crate::slab::MAX_CHUNK;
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
    Advance(u64),
}

/// Deadlines are generated relative to the current time so that both live and
/// expired keys are common whatever the clock has advanced to.
#[derive(Clone, Copy, Debug)]
enum Deadline {
    Never,
    In(u64),
    Ago(u64),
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
        4 => MAX_CHUNK + 50,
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
        // Around the slab's largest chunk and the large-item path.
        2 => MAX_CHUNK - 64..MAX_CHUNK + 64,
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
    ];
    prop_oneof![
        8 => (key.clone(), value_len, any::<u8>(), condition, expiry).prop_map(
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
        2 => key.prop_map(Op::Expiry),
        2 => (0..25u64).prop_map(Op::Advance),
    ]
}

/// Applies `ops` to an engine and to the model, comparing every result.
fn run(config: Config, ops: &[Op]) -> Result<(), TestCaseError> {
    let mut engine = Engine::with_config(config);
    let mut model = HashMapStore::new();
    // Start well above zero so `Deadline::Ago` cannot underflow.
    let mut now = 1_000u64;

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
                    expiry: match expiry {
                        Deadline::Never => SetExpiry::Never,
                        Deadline::In(ms) => SetExpiry::At(now + ms),
                        Deadline::Ago(ms) => SetExpiry::At(now - ms),
                    },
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
            Op::Advance(ms) => now += ms,
        }
        // Both stores expire lazily and on the same operations, so even the
        // count of not-yet-collected keys must agree.
        prop_assert_eq!(engine.len(), model.len(), "step {}: {:?}", step, op);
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
    prop_assert_eq!(engine.len(), model.len());
    engine.check_invariants();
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

/// Tiny segments and pages: a few hundred keys go through growth, splits,
/// rebases, the depth limit, tombstone purges, shrinking and page turnover.
const TINY: Config = Config {
    page_size: MAX_CHUNK,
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
