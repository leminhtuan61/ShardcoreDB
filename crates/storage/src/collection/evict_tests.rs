//! Collections in an engine that evicts: they stay, whole, whatever goes around
//! them, and the engine finds the room there is next to them.

use super::CollectionStore;
use super::table::Limits;
use super::tests::{
    Contents, Held, SMALL, TINY, all, elements, engine as engine_with, members, more_runs, pop,
    sorted,
};
use crate::engine::{Config, Engine};
use crate::evict_tests::idle::comes_to_rest;
use crate::snapshot;
use crate::snapshot_tests::Rng;
use crate::{
    CollectionError, Demand, End, EvictionPolicy, HashMapStore, ListStore, Room, SetExpiry,
    SetOptions, SetOutcome, SetStore, ShardStore, SnapshotProgress, SortedAddRule, SortedSetStore,
    StoreError,
};

const POLICIES: [EvictionPolicy; 2] = [EvictionPolicy::AllKeysClock, EvictionPolicy::VolatileClock];

fn engine(max_segments: usize, limits: Limits, policy: EvictionPolicy) -> Engine {
    let config = Config {
        max_segments,
        ..TINY
    };
    let mut engine = engine_with(config, limits);
    engine.set_eviction(policy);
    engine
}

/// A write as the server executes it, and the steps towards room it took.
fn write<T>(
    engine: &mut Engine,
    now: u64,
    mut write: impl FnMut(&mut Engine) -> Result<T, CollectionError>,
) -> (Result<T, CollectionError>, usize) {
    let mut demand = Demand::default();
    let mut steps = 0;
    loop {
        match write(engine) {
            Err(CollectionError::Store(StoreError::OutOfMemory)) => loop {
                steps += 1;
                assert!(steps < 10_000, "making room does not come to an end");
                match engine.evict_step(&mut demand, now) {
                    Room::Made => break,
                    Room::Working => {}
                    Room::Full => return (Err(StoreError::OutOfMemory.into()), steps),
                }
            },
            result => return (result, steps),
        }
    }
}

fn set(
    engine: &mut Engine,
    key: &[u8],
    value: &[u8],
    options: SetOptions,
    now: u64,
) -> Result<SetOutcome, CollectionError> {
    write(engine, now, |engine| {
        Ok(engine.set(key, value, options, now)?)
    })
    .0
}

/// Takes the strings that were evicted out of `model` and checks that
/// nothing else is gone. `evicted` is how many there were the last time.
fn follow(
    engine: &mut Engine,
    model: &mut HashMapStore,
    now: u64,
    evicted: &mut u64,
    context: &str,
) {
    let before = std::mem::replace(evicted, engine.eviction_stats().evicted_keys);
    if cfg!(miri) && *evicted == before {
        // To look for every key after every operation takes too long there.
        return;
    }
    for (key, (value, deadline)) in model.contents(now) {
        if engine.key_type(&key, now).is_some() {
            continue;
        }
        assert!(
            matches!(value, Held::String(_)),
            "{context}: a collection was evicted"
        );
        assert!(
            deadline.is_some() || engine.eviction_policy() == EvictionPolicy::AllKeysClock,
            "{context}: a key without a deadline was evicted"
        );
        assert!(model.del(&key, now));
    }
}

/// Every hash is as the model says, and every string that is still there.
fn assert_holds(engine: &mut Engine, expected: &Contents, now: u64, context: &str) {
    for (key, (value, _)) in expected {
        match value {
            Held::String(value) => {
                assert_eq!(engine.peek(key, now), Some(&value[..]), "{context}");
            }
            Held::Hash(fields) => {
                assert_eq!(all(engine, key, now).as_ref(), Ok(fields), "{context}");
            }
            Held::Set(expected) => {
                assert_eq!(
                    members(engine, key, now).as_ref(),
                    Ok(expected),
                    "{context}"
                );
            }
            Held::SortedSet(expected) => assert_eq!(
                sorted(engine, key, (0, usize::MAX), false, now).as_ref(),
                Ok(expected),
                "{context}"
            ),
            Held::List(expected) => {
                assert_eq!(
                    elements(engine, key, now).as_ref(),
                    Ok(expected),
                    "{context}"
                );
            }
        }
    }
    assert_eq!(engine.len(), expected.len(), "{context}");
}

#[derive(Debug, Default)]
struct Seen {
    evicted: u64,
    refused: usize,
    split: usize,
    split_sets: usize,
    split_lists: usize,
    split_sorted_sets: usize,
    large: usize,
    snapshots: usize,
}

/// Strings and hashes, written, removed, read and expiring in an engine
/// that is full most of the time, with cleaner steps and snapshots in
/// between.
fn run(seed: u64, policy: EvictionPolicy, seen: &mut Seen) {
    let mut rng = Rng(seed);
    // The few operations under Miri have to fill a small one.
    let segments = if cfg!(miri) {
        5
    } else {
        10 + (seed % 3) as usize * 6
    };
    let mut engine = engine(segments, SMALL, policy);
    let mut model = HashMapStore::new();
    let mut now = 1_000;
    let mut taking: Option<(Contents, u64, Vec<u8>)> = None;
    let mut evicted = 0;
    for op in 0..if cfg!(miri) { 200 } else { 4_000 } {
        let context = format!("{policy:?}, seed {seed}, op {op}");
        let hash = format!("hash:{}", rng.below(8)).into_bytes();
        let string = format!("string:{}", rng.below(400)).into_bytes();
        match rng.below(20) {
            0..9 => {
                let len = match rng.below(50) {
                    0 => 3_000,
                    _ => rng.below(200) as usize,
                };
                let value = vec![b'a' + rng.below(26) as u8; len];
                // Now and then over a hash.
                let key = if rng.one_in(200) { &hash } else { &string };
                let options = if rng.one_in(2) {
                    SetOptions::new().expire_at(now + 1 + rng.below(5_000))
                } else {
                    SetOptions::new()
                };
                let answer = set(&mut engine, key, &value, options, now);
                follow(&mut engine, &mut model, now, &mut evicted, &context);
                if answer.is_ok() {
                    model.set(key, &value, options, now).unwrap();
                } else {
                    seen.refused += 1;
                }
            }
            9..14 => {
                let count = [1, 1, 2, 5, 30][rng.below(5) as usize];
                let pairs: Vec<(Vec<u8>, Vec<u8>)> = (0..count)
                    .map(|_| {
                        let len = match rng.below(60) {
                            0 => 2_000,
                            _ => rng.below(40) as usize,
                        };
                        seen.large += usize::from(len == 2_000);
                        let field = format!("f{}", rng.below(60)).into_bytes();
                        (field, vec![b'a' + rng.below(26) as u8; len])
                    })
                    .collect();
                let pairs: Vec<(&[u8], &[u8])> =
                    pairs.iter().map(|(f, v)| (&f[..], &v[..])).collect();
                let (answer, _) = write(&mut engine, now, |engine| {
                    engine.hash_set(&hash, &pairs, false, now)
                });
                follow(&mut engine, &mut model, now, &mut evicted, &context);
                if answer == Err(StoreError::OutOfMemory.into()) {
                    seen.refused += 1;
                } else {
                    assert_eq!(
                        answer,
                        model.hash_set(&hash, &pairs, false, now),
                        "{context}"
                    );
                }
                seen.split += usize::from(engine.split_hash_id(&hash, now).is_some());
            }
            14 if rng.one_in(3) => {
                let list = format!("list:{}", rng.below(3)).into_bytes();
                let end = [End::Front, End::Back][rng.below(2) as usize];
                let count = 1 + rng.below(40) as usize;
                if rng.one_in(3) {
                    let expected = pop(&mut model, &list, end, count, now);
                    let popped = pop(&mut engine, &list, end, count, now);
                    assert_eq!(popped, expected, "{context}");
                } else {
                    let value = vec![b'a' + rng.below(26) as u8; rng.below(60) as usize];
                    let values = vec![&value[..]; count];
                    let (answer, _) = write(&mut engine, now, |engine| {
                        engine.list_push(&list, end, &values, now)
                    });
                    follow(&mut engine, &mut model, now, &mut evicted, &context);
                    if answer == Err(StoreError::OutOfMemory.into()) {
                        seen.refused += 1;
                    } else {
                        let expected = model.list_push(&list, end, &values, now);
                        assert_eq!(answer, expected, "{context}");
                    }
                    seen.split_lists += usize::from(engine.split_hash_id(&list, now).is_some());
                }
            }
            14 if rng.one_in(3) => {
                let set = format!("sorted:{}", rng.below(3)).into_bytes();
                let names: Vec<Vec<u8>> = (0..1 + rng.below(30))
                    .map(|_| format!("m{}", rng.below(400)).into_bytes())
                    .collect();
                let names: Vec<&[u8]> = names.iter().map(|name| &name[..]).collect();
                if rng.one_in(3) {
                    let expected = model.sorted_remove(&set, &names, now);
                    assert_eq!(engine.sorted_remove(&set, &names, now), expected);
                } else {
                    let pairs: Vec<(&[u8], f64)> = (names.iter())
                        .map(|name| (*name, rng.below(300) as f64 / 8.0))
                        .collect();
                    let rule = SortedAddRule::default();
                    let (answer, _) = write(&mut engine, now, |engine| {
                        engine.sorted_add(&set, &pairs, rule, now)
                    });
                    follow(&mut engine, &mut model, now, &mut evicted, &context);
                    if answer == Err(StoreError::OutOfMemory.into()) {
                        seen.refused += 1;
                    } else {
                        let expected = model.sorted_add(&set, &pairs, rule, now);
                        assert_eq!(answer, expected, "{context}");
                    }
                    seen.split_sorted_sets +=
                        usize::from(engine.split_hash_id(&set, now).is_some());
                }
            }
            14 if rng.one_in(2) => {
                let set = format!("set:{}", rng.below(4)).into_bytes();
                let names: Vec<Vec<u8>> = (0..1 + rng.below(30))
                    .map(|_| format!("member:{}", rng.below(90)).into_bytes())
                    .collect();
                let names: Vec<&[u8]> = names.iter().map(|name| &name[..]).collect();
                if rng.one_in(3) {
                    let expected = model.set_remove(&set, &names, now);
                    assert_eq!(engine.set_remove(&set, &names, now), expected, "{context}");
                } else {
                    let (answer, _) =
                        write(&mut engine, now, |engine| engine.set_add(&set, &names, now));
                    follow(&mut engine, &mut model, now, &mut evicted, &context);
                    if answer == Err(StoreError::OutOfMemory.into()) {
                        seen.refused += 1;
                    } else {
                        assert_eq!(answer, model.set_add(&set, &names, now), "{context}");
                    }
                    seen.split_sets += usize::from(engine.split_hash_id(&set, now).is_some());
                }
            }
            14 => {
                let fields: Vec<Vec<u8>> = (0..1 + rng.below(20))
                    .map(|_| format!("f{}", rng.below(60)).into_bytes())
                    .collect();
                let fields: Vec<&[u8]> = fields.iter().map(|field| &field[..]).collect();
                let expected = model.hash_del(&hash, &fields, now);
                assert_eq!(engine.hash_del(&hash, &fields, now), expected, "{context}");
            }
            15 => {
                let key = if rng.one_in(3) { &hash } else { &string };
                assert_eq!(engine.del(key, now), model.del(key, now), "{context}");
            }
            16 => {
                let key = if rng.one_in(4) { &hash } else { &string };
                let expiry = match rng.below(3) {
                    0 => SetExpiry::Never,
                    _ => SetExpiry::At(now + 1 + rng.below(5_000)),
                };
                let (answer, _) = write(&mut engine, now, |engine| {
                    Ok(engine.set_expiry(key, expiry, now)?)
                });
                follow(&mut engine, &mut model, now, &mut evicted, &context);
                match answer {
                    Ok(found) => assert_eq!(Ok(found), model.set_expiry(key, expiry, now)),
                    Err(_) => seen.refused += 1,
                }
            }
            17 => {
                engine.get(&string, now);
                now += rng.below(40);
            }
            _ => {
                engine.clean(1 + rng.below(6_000) as usize, now);
                follow(&mut engine, &mut model, now, &mut evicted, &context);
            }
        }
        // A snapshot holds what there was, evicted since or not.
        if let Some((_, _, stream)) = &mut taking {
            let done = engine.snapshot_step(64) == SnapshotProgress::Complete;
            let mut buffer = Vec::new();
            engine.snapshot_swap_buffer(&mut buffer);
            stream.extend_from_slice(&buffer);
            if done {
                engine.snapshot_end();
                let (expected, began, stream) = taking.take().unwrap();
                let mut loaded = Engine::with_config(TINY);
                for entry in snapshot::entries(&stream) {
                    loaded.load(entry.unwrap(), began).unwrap();
                }
                loaded.load_end().unwrap();
                assert_holds(&mut loaded, &expected, began, &context);
                seen.snapshots += 1;
            }
        } else if rng.one_in(200) || (cfg!(miri) && op == 50) {
            engine.snapshot_begin(now);
            taking = Some((model.contents(now), now, Vec::new()));
        }
        if op % 16 == 0 {
            engine.check_invariants();
        }
        if op % 128 == 0 {
            // (Lazily expired keys may still be in either.)
            let expected = model.contents(now);
            for key in expected.keys() {
                assert!(engine.key_type(key, now).is_some(), "{context}");
            }
            for (key, (value, _)) in &expected {
                if let Held::Hash(fields) = value {
                    assert_eq!(all(&mut engine, key, now).as_ref(), Ok(fields), "{context}");
                }
            }
        }
    }
    seen.evicted += engine.eviction_stats().evicted_keys;
    for later in [0, 1_000, 1 << 40] {
        comes_to_rest(&mut engine, now + later);
    }
    engine.check_invariants();
}

#[test]
fn collections_stay_whole_while_strings_are_evicted() {
    for policy in POLICIES {
        let mut seen = Seen::default();
        for seed in if cfg!(miri) {
            1..2
        } else {
            0..16 * more_runs()
        } {
            run(seed, policy, &mut seen);
        }
        println!("{policy:?}: {seen:?}");
        if !cfg!(miri) {
            assert!(seen.evicted > 1_000, "{seen:?}");
            assert!(
                seen.refused > 10 && seen.split > 500 && seen.split_sets > 200,
                "{seen:?}"
            );
            assert!(seen.large > 100 && seen.snapshots > 20, "{seen:?}");
        } else {
            assert!(seen.evicted > 0 && seen.split > 0, "{seen:?}");
            assert!(seen.snapshots > 0, "{seen:?}");
        }
    }
}

/// A shard that holds nothing but hashes, packed, split and with chunks in
/// blocks of their own, refuses a write at once: it does not go round
/// looking, and copies nothing.
#[test]
#[cfg_attr(miri, ignore = "many operations")]
fn an_engine_full_of_hashes_refuses_without_looking_around() {
    for policy in POLICIES {
        let mut engine = engine(64, SMALL, policy);
        let mut written = Vec::new();
        let mut refused = 0;
        for i in 0.. {
            let key = format!("h{}", i % 50);
            let field = format!("field:{i}");
            let value = vec![b'v'; if i % 40 == 0 { 1_500 } else { 30 }];
            let (answer, _) = write(&mut engine, 0, |engine| {
                engine.hash_set(key.as_bytes(), &[(field.as_bytes(), &value)], false, 0)
            });
            match answer {
                Ok(added) => {
                    assert_eq!(added, 1);
                    written.push((key, field, value));
                }
                Err(_) => refused += 1,
            }
            if refused == 50 {
                break;
            }
        }
        engine.check_invariants();
        assert_eq!(engine.eviction_stats().evicted_keys, 0);
        assert!(engine.evictable_bytes() == 0 && written.len() > 2_000);
        // The garbage that is worth it has been cleaned by now.
        let copied = engine.cleaner_stats().copied_bytes;
        for i in 0..100 {
            let key = format!("s{i}");
            let (answer, steps) = write(&mut engine, 0, |engine| {
                Ok(engine.set(key.as_bytes(), &[1; 400], SetOptions::new(), 0)?)
            });
            assert!(answer.is_ok() || steps <= 20, "{steps} steps");
        }
        let copied = engine.cleaner_stats().copied_bytes - copied;
        assert!(copied < 64 * 4096, "{copied} bytes copied in vain");
        for (key, field, value) in &written {
            let found = super::tests::get(&mut engine, key.as_bytes(), &[field.as_bytes()], 0);
            assert_eq!(found, Ok(vec![Some(value.clone())]));
        }
        engine.check_invariants();
    }
}

/// Strings make room for a hash, and a removed hash makes room before any
/// string has to go.
#[test]
#[cfg_attr(miri, ignore = "many operations")]
fn a_removed_hash_makes_room_before_strings_go() {
    let mut engine = engine(64, SMALL, EvictionPolicy::AllKeysClock);
    let names: Vec<String> = (0..2_000).map(|i| format!("field:{i}")).collect();
    let pairs: Vec<(&[u8], &[u8])> = names
        .iter()
        .map(|name| (name.as_bytes(), &[b'v'; 50][..]))
        .collect();
    for (key, pairs) in [(&b"a"[..], &pairs[..1_000]), (b"b", &pairs[1_000..])] {
        let (answer, _) = write(&mut engine, 0, |engine| {
            engine.hash_set(key, pairs, false, 0)
        });
        assert_eq!(answer, Ok(1_000));
    }
    let mut next = 0;
    while engine.eviction_stats().evicted_keys == 0 {
        let key = format!("s{next}");
        set(&mut engine, key.as_bytes(), &[1; 50], SetOptions::new(), 0).unwrap();
        next += 1;
    }
    let evicted = engine.eviction_stats().evicted_keys;
    assert!(engine.del(b"a", 0));
    // About 60 KiB came free: this much, 25 KiB, goes there. Only the
    // segment that was being walked is walked to its end.
    for i in 0..400 {
        let key = format!("t{i}");
        set(&mut engine, key.as_bytes(), &[1; 50], SetOptions::new(), 0).unwrap();
    }
    let more = engine.eviction_stats().evicted_keys - evicted;
    assert!(more <= 4096 / 50, "{more} strings evicted");
    let evicted = evicted + more;
    // A large hash takes the place of strings.
    let (answer, _) = write(&mut engine, 0, |engine| {
        engine.hash_set(b"c", &pairs, false, 0)
    });
    assert_eq!(answer, Ok(2_000));
    assert!(engine.eviction_stats().evicted_keys > evicted);
    assert_eq!(all(&mut engine, b"b", 0).unwrap().len(), 1_000);
    assert_eq!(all(&mut engine, b"c", 0).unwrap().len(), 2_000);
    engine.check_invariants();
}

/// A few strings in every segment, between hashes that stay: they are found,
/// although no segment gives much.
#[test]
#[cfg_attr(miri, ignore = "many operations")]
fn strings_scattered_among_hashes_are_evicted() {
    let mut engine = engine(64, SMALL, EvictionPolicy::AllKeysClock);
    let value = [b'v'; 60];
    let mut strings = 0;
    for i in 0.. {
        // About one byte in ten is of a string.
        let (key, field) = (format!("h{}", i % 40), format!("field:{i}"));
        let pair = (field.as_bytes(), &value[..]);
        let (answer, _) = write(&mut engine, 0, |engine| {
            engine.hash_set(key.as_bytes(), &[pair], false, 0)
        });
        answer.unwrap();
        if i % 8 == 0 {
            let key = format!("s{i}");
            set(&mut engine, key.as_bytes(), &value, SetOptions::new(), 0).unwrap();
            strings += 1;
        }
        if engine.log_taken() > 58 * 4096 {
            break;
        }
    }
    // With nothing but hashes written from here on, the strings go.
    let mut added = 0;
    for i in 0..4_000 {
        let (key, field) = (format!("h{}", i % 40), format!("more:{i}"));
        let pair = (field.as_bytes(), &value[..]);
        let (answer, _) = write(&mut engine, 0, |engine| {
            engine.hash_set(key.as_bytes(), &[pair], false, 0)
        });
        if answer.is_err() {
            break;
        }
        added += 1;
    }
    let evicted = engine.eviction_stats().evicted_keys;
    assert!(
        added < 4_000 && engine.evictable_bytes() < 3 * 4096,
        "{added} fields added, {evicted} of {strings} strings evicted, {} bytes left",
        engine.evictable_bytes()
    );
    assert!(evicted > strings / 4, "{evicted} of {strings}");
    engine.check_invariants();
}

/// [`Engine::evict_until_free`] knows that hashes stay, and that what a
/// removed one takes up comes back.
#[test]
#[cfg_attr(miri, ignore = "many operations")]
fn free_bytes_are_found_next_to_hashes_and_after_them() {
    for policy in POLICIES {
        let mut engine = engine(64, SMALL, policy);
        let names: Vec<String> = (0..1_500).map(|i| format!("field:{i}")).collect();
        let pairs: Vec<(&[u8], &[u8])> = names
            .iter()
            .map(|name| (name.as_bytes(), &[b'v'; 50][..]))
            .collect();
        let (answer, _) = write(&mut engine, 0, |engine| {
            engine.hash_set(b"h", &pairs, false, 0)
        });
        assert_eq!(answer, Ok(1_500));
        for i in 0..4_000 {
            let options = SetOptions::new().expire_at(1_000);
            let key = format!("s{i}");
            set(&mut engine, key.as_bytes(), &[1; 50], options, 0).unwrap();
        }
        let free_up = |engine: &mut Engine, bytes| {
            let mut demand = Demand::default();
            (0..10_000)
                .map(|_| engine.evict_until_free(bytes, &mut demand, 0))
                .find(|&room| room != Room::Working)
        };
        let most = engine.log_free_bytes_at_most();
        assert!(most > 0 && most < 61 * 4096 - 1_500 * 60);
        // More than there can be: nothing goes for it.
        let evicted = engine.eviction_stats().evicted_keys;
        assert_eq!(free_up(&mut engine, most + 1), Some(Room::Full));
        assert_eq!(engine.eviction_stats().evicted_keys, evicted);
        assert_eq!(free_up(&mut engine, most / 2), Some(Room::Made));
        assert!(engine.free_bytes() >= most / 2);
        // As much again without the hash, and no string goes for it.
        let (free, evicted) = (engine.free_bytes(), engine.eviction_stats().evicted_keys);
        assert!(engine.del(b"h", 0));
        let more = free + 1_000 * 60;
        assert_eq!(free_up(&mut engine, more), Some(Room::Made));
        assert_eq!(engine.eviction_stats().evicted_keys, evicted);
        assert_eq!(free_up(&mut engine, more + 1_500 * 60), Some(Room::Made));
        engine.check_invariants();
    }
}

/// Writes to hashes one after the other take a segment at a time: no more
/// strings go for them than for as many strings.
#[test]
#[cfg_attr(miri, ignore = "many operations")]
fn a_hash_write_evicts_no_more_than_it_takes() {
    let evicted = |hashes: bool| {
        let mut engine = engine(64, SMALL, EvictionPolicy::AllKeysClock);
        let mut next = 0;
        while engine.eviction_stats().evicted_keys == 0 {
            let key = format!("s{next}");
            set(&mut engine, key.as_bytes(), &[1; 50], SetOptions::new(), 0).unwrap();
            next += 1;
        }
        let evicted = engine.eviction_stats().evicted_keys;
        for i in 0..400 {
            let key = format!("t{i}");
            if hashes {
                // (No item is larger than the one of the string.)
                let (answer, _) = write(&mut engine, 0, |engine| {
                    engine.hash_set(key.as_bytes(), &[(b"f", &[1; 46])], false, 0)
                });
                assert_eq!(answer, Ok(1));
            } else {
                set(&mut engine, key.as_bytes(), &[1; 50], SetOptions::new(), 0).unwrap();
            }
        }
        engine.check_invariants();
        engine.eviction_stats().evicted_keys - evicted
    };
    let (strings, hashes) = (evicted(false), evicted(true));
    assert!(
        hashes <= strings + 2 * 4096 / 70,
        "{hashes} strings went for hashes, {strings} for strings"
    );
}

/// A snapshot that does not fit is loaded as far as it does: the hashes
/// whole, and the strings there is room for.
#[test]
#[cfg_attr(miri, ignore = "many operations")]
fn a_snapshot_that_does_not_fit_keeps_its_hashes() {
    let mut source = Engine::with_config(TINY);
    source.collections.limits = SMALL;
    for i in 0..3_000 {
        let (key, field) = (format!("s{i}"), format!("field:{i}"));
        source
            .set(key.as_bytes(), &[1; 50], SetOptions::new(), 0)
            .unwrap();
        let hash = format!("h{}", i % 3);
        let pair = (field.as_bytes(), &[2; 20][..]);
        source.hash_set(hash.as_bytes(), &[pair], false, 0).unwrap();
    }
    source.snapshot_begin(0);
    while source.snapshot_step(usize::MAX) != SnapshotProgress::Complete {}
    let mut stream = Vec::new();
    source.snapshot_swap_buffer(&mut stream);
    source.snapshot_end();

    let mut loaded = engine(50, SMALL, EvictionPolicy::AllKeysClock);
    for entry in snapshot::entries(&stream) {
        loaded.load(entry.unwrap(), 0).unwrap();
    }
    loaded.load_end().unwrap();
    loaded.check_invariants();
    let evicted = loaded.eviction_stats().evicted_keys;
    assert!(evicted > 0 && evicted < 3_000, "{evicted}");
    assert_eq!(loaded.len() as u64, 3_003 - evicted);
    for hash in [b"h0", b"h1", b"h2"] {
        assert_eq!(all(&mut loaded, hash, 0), all(&mut source, hash, 0));
    }
    // The hashes alone do not fit: that is an error, not a part of them.
    let mut small = engine(20, SMALL, EvictionPolicy::AllKeysClock);
    let result = snapshot::entries(&stream)
        .try_for_each(|entry| small.load(entry.unwrap(), 0))
        .and_then(|()| small.load_end());
    assert_eq!(result, Err(StoreError::OutOfMemory.into()));
}
