//! What hashes cost: memory per field, and the time and the garbage of a
//! change, for several sizes of a chunk. These are measurements, not tests,
//! and only run when asked for:
//!
//! ```sh
//! cargo test --release -p shardcoredb-storage --lib -- \
//!     --ignored --nocapture --test-threads 1 collection::measure
//! ```
//!
//! Fields are 8 bytes and values 16, both no integers, unless a line says
//! otherwise; keys are 16 bytes.

use std::hint::black_box;
use std::ops::ControlFlow;
use std::time::Instant;

use super::{CollectionStore, Element, ElementBuffer};
use crate::engine::Engine;
use crate::snapshot_tests::Rng;
use crate::{SetOptions, ShardStore};

/// Commands between two calls of the cleaner, and the budget of a call: a
/// pipeline of a server's client, and the server's budget.
const PIPELINE: usize = 16;
const CLEAN_BYTES: usize = 64 * 1024;

fn key(at: usize) -> [u8; 16] {
    numbered(*b"hash:00000000000", at)
}

fn field(at: usize) -> [u8; 8] {
    numbered(*b"f0000000", at)
}

/// `name` with `number` in place of the zeros at its end.
fn numbered<const N: usize>(mut name: [u8; N], mut number: usize) -> [u8; N] {
    for digit in name.iter_mut().rev() {
        if number == 0 {
            break;
        }
        *digit = b'0' + (number % 10) as u8;
        number /= 10;
    }
    name
}

/// Letters that follow from `rng`.
fn letters(rng: &mut Rng, out: &mut [u8]) {
    for chunk in out.chunks_mut(8) {
        let word = rng.next().to_le_bytes();
        for (out, byte) in chunk.iter_mut().zip(word) {
            *out = b'a' + byte % 26;
        }
    }
}

/// `hashes` hashes of `fields` fields, added a field at a time to every
/// hash in turn.
fn fill(engine: &mut Engine, hashes: usize, fields: usize, numbers: bool, rng: &mut Rng) {
    for f in 0..fields {
        for h in 0..hashes {
            let mut value = [0; 16];
            letters(rng, &mut value);
            let number = rng.below(1_000_000).to_string();
            let value = if numbers { number.as_bytes() } else { &value };
            engine
                .hash_set(&key(h), &[(&field(f), value)], false, 0)
                .unwrap();
            if h % PIPELINE == 0 {
                engine.clean(CLEAN_BYTES, 0);
            }
        }
    }
    while engine.clean(CLEAN_BYTES, 0).pending {}
}

#[test]
#[ignore = "a measurement"]
fn bytes_per_field() {
    println!("fields | hashes | bytes per hash | per field | log live | index | outside the log");
    for (fields, hashes) in [(5, 200_000), (100, 20_000), (1_000, 2_000), (100_000, 20)] {
        for chunk_bytes in [512, 1024] {
            let mut engine = Engine::new();
            engine.collections.limits.chunk_bytes = chunk_bytes;
            fill(&mut engine, hashes, fields, false, &mut Rng(1));
            let (usage, log) = (engine.memory_usage(), engine.log_stats());
            // The items, the index, and what is outside the log: not the
            // garbage, which depends on how the hashes were filled.
            let bytes = log.live_bytes + usage.large + usage.index + usage.collections;
            let per_hash = bytes as f64 / hashes as f64;
            println!(
                "{fields:>7} | {hashes:>7} | {per_hash:>12.1} | {:>6.2} | {:>12} | {:>9} | {:>8} \
                 (chunks of {chunk_bytes})",
                per_hash / fields as f64,
                log.live_bytes,
                usage.index,
                usage.collections,
            );
        }
    }
}

/// What `ops` operations have cost.
struct Cost {
    nanos: f64,
    /// Bytes of the log that the operations made dead, per operation.
    garbage: f64,
    /// Bytes the cleaner has copied, per operation.
    copied: f64,
}

fn cost(engine: &mut Engine, ops: usize, mut run: impl FnMut(&mut Engine)) -> Cost {
    let dead = |engine: &Engine| {
        let (log, cleaner) = (engine.log_stats(), engine.cleaner_stats());
        let released = cleaner.segments as usize * log.segment_size;
        (
            (log.dead_bytes + released) as f64 - cleaner.copied_bytes as f64,
            cleaner.copied_bytes as f64,
        )
    };
    let before = dead(engine);
    let started = Instant::now();
    for op in 0..ops {
        run(engine);
        if op % PIPELINE == 0 {
            engine.clean(CLEAN_BYTES, 0);
        }
    }
    let nanos = started.elapsed().as_nanos() as f64;
    let after = dead(engine);
    Cost {
        nanos: nanos / ops as f64,
        garbage: (after.0 - before.0) / ops as f64,
        copied: (after.1 - before.1) / ops as f64,
    }
}

/// The median by time of five measurements.
fn median(mut measure: impl FnMut() -> Cost) -> Cost {
    let mut costs: Vec<Cost> = (0..5).map(|_| measure()).collect();
    costs.sort_by(|a, b| a.nanos.total_cmp(&b.nanos));
    costs.swap_remove(2)
}

fn report(what: &str, cost: &Cost) {
    println!(
        "{what:<44} | {:>7.0} ns | {:>7.0} B garbage | {:>7.0} B copied by the cleaner",
        cost.nanos, cost.garbage, cost.copied
    );
}

/// The changes of one field of a large hash, by the size of a chunk. The
/// data set is the same each time: 2 million fields.
#[test]
#[ignore = "a measurement"]
fn changes_by_chunk_size() {
    const OPS: usize = 1_000_000;
    for fields in [1_000, 100_000] {
        let hashes = 2_000_000 / fields;
        for chunk_bytes in [512, 1024, 2048] {
            let mut rng = Rng(7);
            let head = format!("{fields} fields, chunks of {chunk_bytes}: ");
            let mut engine = Engine::new();
            engine.collections.limits.chunk_bytes = chunk_bytes;
            fill(&mut engine, hashes, fields, false, &mut rng);
            let mut random = move || {
                let hash = rng.below(hashes as u64) as usize;
                let field_at = rng.below(fields as u64) as usize;
                let mut value = [0; 24];
                letters(&mut rng, &mut value);
                (key(hash), field(field_at), value, rng.next())
            };
            let same = median(|| {
                cost(&mut engine, OPS, |engine| {
                    let (key, field, value, _) = random();
                    let pair = (&field[..], &value[..16]);
                    black_box(engine.hash_set(&key, &[pair], false, 0)).unwrap();
                })
            });
            report(&format!("{head}HSET, same length"), &same);
            let other = median(|| {
                cost(&mut engine, OPS, |engine| {
                    let (key, field, value, n) = random();
                    let pair = (&field[..], &value[..8 + n as usize % 17]);
                    black_box(engine.hash_set(&key, &[pair], false, 0)).unwrap();
                })
            });
            report(&format!("{head}HSET, 8 to 24 bytes"), &other);
            println!(
                "{head}{:.2} bytes in the log per field after that",
                engine.log_stats().live_bytes as f64 / 2e6
            );
            let read = median(|| {
                cost(&mut engine, OPS, |engine| {
                    let (key, field, _, _) = random();
                    engine
                        .hash_get(&key, &[&field], 0, &mut |value| {
                            black_box(value);
                            ControlFlow::Continue(())
                        })
                        .unwrap();
                })
            });
            report(&format!("{head}HGET"), &read);
            // One field comes and another goes, so the hashes stay as large
            // as they are.
            let mut added = 0;
            let come_and_go = median(|| {
                cost(&mut engine, OPS, |engine| {
                    let (_, _, value, _) = random();
                    let key = key(added % hashes);
                    let at = fields + added / hashes;
                    added += 1;
                    let pair = (&field(at)[..], &value[..16]);
                    black_box(engine.hash_set(&key, &[pair], false, 0)).unwrap();
                    let old = field(at - fields);
                    black_box(engine.hash_del(&key, &[&old], 0)).unwrap();
                })
            });
            report(&format!("{head}HSET of a new field and HDEL"), &come_and_go);
            drop(engine);

            let mut engine = Engine::new();
            engine.collections.limits.chunk_bytes = chunk_bytes;
            fill(&mut engine, hashes, fields, true, &mut Rng(8));
            for (what, range) in [("by 1", 1), ("by up to 10^6", 1_000_000)] {
                let count = median(|| {
                    cost(&mut engine, OPS, |engine| {
                        let (key, field, _, n) = random();
                        increment(engine, &key, &field, 1 + (n % range) as i64);
                    })
                });
                report(&format!("{head}HINCRBY {what}"), &count);
            }
        }
    }

    // For comparison: strings of the size of a field and of a chunk, as
    // many bytes in all.
    for (strings, len) in [(2_000_000, 16), (64_000, 700), (48_000, 1_000)] {
        let mut engine = Engine::new();
        let mut rng = Rng(9);
        let mut value = vec![0; len + 16];
        for at in 0..strings {
            letters(&mut rng, &mut value);
            set(&mut engine, &key(at), &value[..len]);
        }
        let cost = median(|| {
            cost(&mut engine, OPS, |engine| {
                let at = rng.below(strings as u64) as usize;
                let len = len + rng.below(16) as usize;
                set(engine, &key(at), &value[..len]);
            })
        });
        report(
            &format!("SET of a string of {len} to {} bytes", len + 15),
            &cost,
        );
    }
}

fn set(engine: &mut Engine, key: &[u8], value: &[u8]) {
    black_box(engine.set(key, value, SetOptions::new(), 0)).unwrap();
}

/// `HINCRBY` as the server does it: a read and a write.
fn increment(engine: &mut Engine, key: &[u8], field: &[u8], delta: i64) {
    let mut current = 0;
    engine
        .hash_get(key, &[field], 0, &mut |value| {
            current = value.and_then(|value| value.as_int()).unwrap_or(0);
            ControlFlow::Continue(())
        })
        .unwrap();
    let sum = Element::Int(current + delta);
    let mut buffer = ElementBuffer::default();
    let pair = (field, sum.bytes(&mut buffer));
    black_box(engine.hash_set(key, &[pair], false, 0)).unwrap();
}
