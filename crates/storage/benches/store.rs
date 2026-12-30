//! Cost of one shard's store at 10 million keys: lookup, insert and
//! overwrite, and the memory per key.
//!
//! ```sh
//! cargo bench -p shardcoredb-storage --features bench
//! SCDB_BENCH_KEYS=1000000 cargo bench -p shardcoredb-storage --features bench -- get_hit
//! ```
//!
//! The keys and values are those of the benchmark harness in `bench/`:
//! `key:` and 12 digits (16 bytes), a 32-byte value, and a deadline on every
//! key. The store is loaded once; every benchmark then works on the same
//! store, which holds `SCDB_BENCH_KEYS` keys (default 10,000,000) whenever a
//! measurement starts:
//!
//! | Benchmark | One iteration |
//! |---|---|
//! | `get_hit` | `get` of a loaded key, drawn at random |
//! | `get_hit_batch16` | `get` of a loaded key, drawn at random, as one of a batch of 16 handled as a server handles 16 pipelined requests: [`ShardStore::prefetch_index`] for all 16 keys, then [`ShardStore::prefetch_item`] for all 16, then the 16 `get`s; the time of a batch divided by 16 |
//! | `get_miss` | `get` of a key that is not there, drawn at random |
//! | `set_same_size` | `set` of a loaded key, drawn at random, with another value of the same size (written in place) |
//! | `insert` | `set` of a key that is not there; the keys inserted are deleted again after each batch, outside the timed part |
//! | `del_mass` | `del` of a key that is there, in a second store that holds 500,000 keys that stay and 1,200,000 that are deleted one by one, in an order unrelated to the order of the load; when they are gone they are loaded again, outside the timed part. The index segments shrink as the keys go |
//! | `del_shrink` | the one `del` that makes an index segment rebuild itself smaller, in a store of 3,300 keys (one index segment); the store is loaded and the keys before that one are deleted outside the timed part |
//!
//! The random keys are drawn before the measurement into a pool of 2^20
//! keys (16 MiB) that is walked in order, so the time of an iteration does
//! not include making a key, but it does include the cache misses of a
//! store far larger than the caches.
//!
//! Before the benchmarks run, the program prints the memory per key after
//! the load in two ways: from the engine's own accounting
//! ([`Engine::memory_usage`]) and from the resident memory of the process
//! before and after the load.

use std::hint::black_box;
use std::time::{Duration, Instant};

use criterion::{BenchmarkId, Criterion};
use shardcoredb_storage::{Engine, SetOptions, ShardStore};

/// The clock of the store: a fixed time, so that nothing expires.
const NOW: u64 = 1_700_000_000_000;
/// Deadline of every key, one hour after `NOW`, as `SET ... EX 3600`.
const DEADLINE: u64 = NOW + 3_600_000;
/// First key number. Every number from here on has 12 digits.
const KEY_MIN: u64 = 100_000_000_000;
const VALUE_BYTES: usize = 32;
/// Keys drawn in advance for the lookups and writes (a power of two).
const POOL: usize = 1 << 20;
/// Keys per batch in `get_hit_batch16`: a pipeline of 16 requests, as in
/// the harness's pipelined tests. Divides `POOL`.
const BATCH: usize = 16;

/// The second store of `del_mass`: keys that stay, and keys that are
/// deleted and loaded again.
const DEL_STAY: u64 = 500_000;
const DEL_GO: u64 = 1_200_000;
/// Coprime to `DEL_GO`: the keys are deleted in the order `n * DEL_STRIDE`
/// modulo `DEL_GO`.
const DEL_STRIDE: u64 = 700_001;
/// Keys of the store of `del_shrink`: one index segment, nearly full.
const SHRINK_KEYS: u64 = 3_300;

/// `key:` and the 12 digits of `KEY_MIN + n`.
fn key(n: u64) -> [u8; 16] {
    let mut out = *b"key:000000000000";
    let mut v = KEY_MIN + n;
    for byte in out[4..].iter_mut().rev() {
        *byte = b'0' + (v % 10) as u8;
        v /= 10;
    }
    out
}

/// splitmix64: a fixed sequence, so every run draws the same keys.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Resident memory of this process in bytes, or `None` where it cannot be
/// read.
fn rss_bytes() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        let line = status.lines().find(|l| l.starts_with("VmRSS:"))?;
        let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
        Some(kib * 1024)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let out = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &std::process::id().to_string()])
            .output()
            .ok()?;
        let kib: u64 = String::from_utf8(out.stdout).ok()?.trim().parse().ok()?;
        Some(kib * 1024)
    }
}

fn main() {
    let keys: u64 = std::env::var("SCDB_BENCH_KEYS")
        .ok()
        .map(|v| v.parse().expect("SCDB_BENCH_KEYS must be a number"))
        .unwrap_or(10_000_000);
    let value = [b'v'; VALUE_BYTES];
    let other = [b'w'; VALUE_BYTES];
    let opts = SetOptions::new().expire_at(DEADLINE);

    let rss_before = rss_bytes();
    let mut engine = Engine::new();
    let start = Instant::now();
    for n in 0..keys {
        engine.set(&key(n), &value, opts, NOW).expect("load");
    }
    let load = start.elapsed();
    let rss_after = rss_bytes();
    assert_eq!(engine.len() as u64, keys);

    let usage = engine.memory_usage();
    let per_key = |bytes: usize| bytes as f64 / keys as f64;
    println!("store: {keys} keys of 16 bytes, values of {VALUE_BYTES} bytes, each with a deadline");
    println!(
        "load: {:.2} s, {:.1} ns per key on average (from an empty store)",
        load.as_secs_f64(),
        load.as_nanos() as f64 / keys as f64
    );
    println!(
        "bytes per key, engine accounting: {:.2} (log {:.2}, index {:.2}, large items {:.2})",
        per_key(usage.total()),
        per_key(usage.log),
        per_key(usage.index),
        per_key(usage.large)
    );
    match (rss_before, rss_after) {
        (Some(before), Some(after)) => println!(
            "bytes per key, process RSS after the load minus before: {:.2} ({} -> {} bytes)",
            (after.saturating_sub(before)) as f64 / keys as f64,
            before,
            after
        ),
        _ => println!("bytes per key, process RSS: not available on this system"),
    }

    let mut rng = Rng(0x5eed);
    let hits: Vec<[u8; 16]> = (0..POOL).map(|_| key(rng.below(keys))).collect();
    let misses: Vec<[u8; 16]> = (0..POOL).map(|_| key(keys + rng.below(keys))).collect();
    // Keys for `insert`, never loaded: above the loaded range and the misses.
    let fresh: Vec<[u8; 16]> = (0..POOL as u64).map(|n| key(2 * keys + n)).collect();

    let mut c = Criterion::default()
        .warm_up_time(Duration::from_secs(3))
        .measurement_time(Duration::from_secs(10))
        .configure_from_args();
    let mut group = c.benchmark_group("store");

    let mut i = 0usize;
    group.bench_function(BenchmarkId::new("get_hit", keys), |b| {
        b.iter(|| {
            let k = &hits[i & (POOL - 1)];
            i = i.wrapping_add(1);
            black_box(engine.get(black_box(k), NOW).is_some())
        })
    });

    let mut i = 0usize;
    group.bench_function(BenchmarkId::new("get_hit_batch16", keys), |b| {
        // One iteration is one key; the keys are handled 16 at a time.
        b.iter_custom(|iters| {
            let batches = iters.div_ceil(BATCH as u64);
            let start = Instant::now();
            for _ in 0..batches {
                let batch = &hits[i & (POOL - 1)..][..BATCH];
                i = i.wrapping_add(BATCH);
                for k in batch {
                    engine.prefetch_index(black_box(k));
                }
                for k in batch {
                    engine.prefetch_item(black_box(k));
                }
                for k in batch {
                    black_box(engine.get(black_box(k), NOW).is_some());
                }
            }
            // Rounded up to whole batches: at most 15 keys too many, out of
            // the millions of a sample.
            start
                .elapsed()
                .mul_f64(iters as f64 / (batches * BATCH as u64) as f64)
        })
    });

    let mut i = 0usize;
    group.bench_function(BenchmarkId::new("get_miss", keys), |b| {
        b.iter(|| {
            let k = &misses[i & (POOL - 1)];
            i = i.wrapping_add(1);
            black_box(engine.get(black_box(k), NOW).is_some())
        })
    });

    let mut i = 0usize;
    group.bench_function(BenchmarkId::new("set_same_size", keys), |b| {
        b.iter(|| {
            let k = &hits[i & (POOL - 1)];
            // Alternate between two values, so that every write changes the
            // stored bytes.
            let v = if i & POOL == 0 { &other } else { &value };
            i = i.wrapping_add(1);
            black_box(engine.set(black_box(k), v, opts, NOW).is_ok())
        })
    });

    group.bench_function(BenchmarkId::new("insert", keys), |b| {
        b.iter_custom(|iters| {
            let mut timed = Duration::ZERO;
            let mut done = 0u64;
            while done < iters {
                let batch = &fresh[..(iters - done).min(POOL as u64) as usize];
                let start = Instant::now();
                for k in batch {
                    black_box(engine.set(black_box(k), &value, opts, NOW).is_ok());
                }
                timed += start.elapsed();
                // Back to `keys` keys before the next batch.
                for k in batch {
                    engine.del(k, NOW);
                }
                done += batch.len() as u64;
            }
            timed
        })
    });

    {
        let mut store = Engine::new();
        for n in 0..DEL_STAY + DEL_GO {
            store.set(&key(n), &value, opts, NOW).expect("load");
        }
        // Keys `DEL_STAY + (n * DEL_STRIDE) % DEL_GO` for `n` below `gone`
        // are deleted.
        let mut gone = 0u64;
        group.bench_function(BenchmarkId::new("del_mass", DEL_STAY + DEL_GO), |b| {
            b.iter_custom(|iters| {
                let mut timed = Duration::ZERO;
                let mut done = 0u64;
                while done < iters {
                    if gone == DEL_GO {
                        for n in DEL_STAY..DEL_STAY + DEL_GO {
                            store.set(&key(n), &value, opts, NOW).expect("load");
                        }
                        gone = 0;
                    }
                    let batch = (iters - done).min(DEL_GO - gone);
                    let start = Instant::now();
                    for n in gone..gone + batch {
                        let k = key(DEL_STAY + n * DEL_STRIDE % DEL_GO);
                        black_box(store.del(black_box(&k), NOW));
                    }
                    timed += start.elapsed();
                    gone += batch;
                    done += batch;
                }
                timed
            })
        });
        // The rest of the keys that go, so that what is printed is the
        // index of the keys that stay.
        for n in gone..DEL_GO {
            store.del(&key(DEL_STAY + n * DEL_STRIDE % DEL_GO), NOW);
        }
        assert_eq!(store.len() as u64, DEL_STAY);
        println!(
            "del_mass: {DEL_STAY} keys are left, with {:.2} index bytes per key",
            store.memory_usage().index as f64 / DEL_STAY as f64
        );
    }

    let mut left_at_shrink = 0;
    group.bench_function(BenchmarkId::new("del_shrink", SHRINK_KEYS), |b| {
        b.iter_custom(|iters| {
            let mut timed = Duration::ZERO;
            for _ in 0..iters {
                let mut store = Engine::new();
                for n in 0..SHRINK_KEYS {
                    store.set(&key(n), &value, opts, NOW).expect("load");
                }
                let mut index = store.memory_usage().index;
                for n in 0..SHRINK_KEYS {
                    let k = key(n);
                    let start = Instant::now();
                    black_box(store.del(black_box(&k), NOW));
                    let elapsed = start.elapsed();
                    let now = store.memory_usage().index;
                    if now < index {
                        timed += elapsed;
                        left_at_shrink = store.len();
                        break;
                    }
                    index = now;
                }
            }
            timed
        })
    });
    if left_at_shrink > 0 {
        println!("del_shrink: the segment is rebuilt with {left_at_shrink} entries");
    }

    group.finish();
    assert_eq!(engine.len() as u64, keys);
    c.final_summary();
}
