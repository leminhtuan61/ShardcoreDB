use super::*;

const TTL: SetOptions = SetOptions::new().expire_at(1 << 40);

/// Fills `engine` with items of 64 bytes until one has been evicted or
/// refused, every `every`th of them with a deadline (0: none).
fn fill(engine: &mut Engine, every: u32) {
    for i in 0.. {
        let options = if every > 0 && i % every == 0 {
            TTL
        } else {
            PLAIN
        };
        if engine.set(&key(i), &VALUE, options, 0).is_err() || evicted(engine) > 0 {
            break;
        }
    }
}

/// What a policy has to work with in these tests.
#[derive(Debug, Clone, Copy)]
enum Staying {
    Nothing,
    /// The key that is written holds a small value.
    Old,
    /// The same, and the write goes on from it.
    OldNeeded,
    /// Another small key is held.
    Held,
    /// A large one and a third of the small ones are held.
    Much,
}

/// A large value is stored, or refused and nothing has gone for it; and
/// what is refused is what there is no room for.
#[test]
fn a_write_that_is_refused_has_evicted_nothing() {
    const SEGMENTS: usize = segments(16, 8);
    use Staying::*;
    let policies = [
        (EvictionPolicy::AllKeysClock, 0),
        (EvictionPolicy::VolatileClock, 2),
        (EvictionPolicy::VolatileClock, 5),
    ];
    let all = [Nothing, Old, OldNeeded, Held, Much];
    // Under Miri half of the limit, which is stored next to what is held or
    // is not, and all of it, which is refused.
    let (policies, all, first, step) = if cfg!(miri) {
        (&policies[..2], &all[2..], 4 * SEGMENTS - 1, 4 * SEGMENTS)
    } else {
        (&policies[..], &all[..], 2, 1)
    };
    for &(policy, every) in policies {
        for &staying in all {
            let case = format!("{policy:?}, every {every}, {staying:?}");
            let mut refused = None;
            for eighth in (first..8 * SEGMENTS + 3).step_by(step) {
                let mut engine = engine(SEGMENTS, policy);
                if matches!(staying, Much) {
                    write(&mut engine, b"held", &[1; 2 * SEGMENT], TTL, 0).unwrap();
                    engine.hold(b"held");
                }
                fill(&mut engine, every);
                match staying {
                    Nothing => {}
                    Old | OldNeeded => {
                        write(&mut engine, b"big", b"small", TTL, 0).unwrap();
                    }
                    Held => {
                        write(&mut engine, b"held", b"small", TTL, 0).unwrap();
                        engine.hold(b"held");
                    }
                    Much => {
                        (0..2 * SEGMENTS as u32 * PER_SEGMENT)
                            .step_by(3)
                            .for_each(|i| engine.hold(&key(i)));
                    }
                }
                let (keys, gone) = (engine.len(), evicted(&engine));
                let most = engine.log_free_bytes_at_most();
                let options = match staying {
                    OldNeeded => SetOptions {
                        expiry: SetExpiry::Keep,
                        ..PLAIN
                    },
                    _ => PLAIN,
                };
                let value = vec![2; eighth * SEGMENT / 8];
                let result = write(&mut engine, b"big", &value, options, 0);
                engine.check_invariants();
                if result.is_ok() {
                    // With much that stays, what segments may lose at their
                    // ends is counted in full, and the write may be lucky.
                    assert!(
                        refused.is_none() || matches!(staying, Much),
                        "{case}: {eighth}/8 stored, {refused:?}/8 refused"
                    );
                    assert_eq!(engine.peek(b"big", 0), Some(&value[..]));
                    continue;
                }
                // The write itself may walk a little ahead: a few items.
                let ahead = evicted(&engine) - gone;
                assert!(ahead <= 2 * PER_SEGMENT as u64, "{case}: {ahead} evicted");
                assert_eq!(engine.len() as u64 + ahead, keys as u64);
                if refused.is_none() {
                    refused = Some(eighth);
                    // Less than a segment of what could have been free.
                    if !matches!(staying, Much) {
                        assert!(value.len() + SEGMENT / 4 > most, "{case}: {eighth}/8");
                    }
                }
            }
            assert!(refused.is_some(), "{case}");
        }
    }
}

/// A value that is stored is there after the next writes, and after the
/// event loop has done what it does on its own.
#[test]
fn a_large_value_is_not_evicted_for_the_next_small_ones() {
    let limits: &[usize] = if cfg!(miri) { &[8] } else { &[8, 16, 64] };
    for &segments in limits {
        let mut stored = 0;
        for eighth in (8 * (segments - 6)..8 * segments).step_by(or_miri(1, 8) as usize) {
            let mut engine = allkeys(segments);
            write(&mut engine, b"x", b"y", PLAIN, 0).unwrap();
            let value = vec![2; eighth * SEGMENT / 8];
            if write(&mut engine, b"big", &value, PLAIN, 0).is_err() {
                // No more room is asked for than that of the open segments
                // and the cleaner.
                assert!(value.len() + 100 > (segments - 3) * SEGMENT);
                continue;
            }
            stored += 1;
            for i in 0..PER_SEGMENT / 2 {
                put(&mut engine, i).unwrap();
                while engine.clean(4096, 0).pending {}
            }
            assert!(engine.peek(b"big", 0).is_some(), "{segments}: {eighth}/8");
            engine.check_invariants();
        }
        assert!(stored > or_miri(16, 2), "{stored} stored");
    }
}

/// Keys that are written over with values of the same size, or one that is
/// shorter, take no more than they did: with a policy a batch of them is
/// stored whenever it is without one.
#[test]
fn a_batch_over_its_own_keys_is_stored() {
    const SEGMENTS: usize = segments(16, 8);
    let all = SEGMENTS as u32 * PER_SEGMENT;
    for (policy, options) in [
        (EvictionPolicy::NoEviction, PLAIN),
        (EvictionPolicy::AllKeysClock, PLAIN),
        (EvictionPolicy::VolatileClock, PLAIN),
        (EvictionPolicy::VolatileClock, TTL),
    ] {
        for count in (all / 2..all - PER_SEGMENT).step_by(or_miri(16, 32) as usize) {
            let shorter: &[usize] = if cfg!(miri) { &[8] } else { &[0, 8] };
            for &shorter in shorter {
                let mut engine = engine(SEGMENTS, policy);
                if (0..count).any(|i| engine.set(&key(i), &VALUE, options, 0).is_err()) {
                    continue;
                }
                if engine.len() < count as usize {
                    continue;
                }
                let case = format!("{policy:?}, {count} keys, {shorter} shorter");
                let value = &VALUE[shorter..];
                let keys: Vec<_> = (0..count).map(key).collect();
                let items = keys.iter().map(|key| (&key[..], value.len()));
                assert_eq!(engine.begin_batch(items), Ok(()), "{case}");
                for key in &keys {
                    let result = write(&mut engine, key, value, PLAIN, 0);
                    // At the very edge there may be no segment to write
                    // the first ones to, whatever the policy.
                    if count < all - 2 * PER_SEGMENT - 64 {
                        assert!(result.is_ok(), "{case}");
                    }
                }
                engine.end_batch();
                engine.check_invariants();
            }
        }
    }
}

/// Keys without a deadline stay, so a batch has less room next to them. It
/// is refused before anything has gone for it, or stored whole.
#[test]
fn a_batch_next_to_keys_that_stay_is_stored_whole_or_refused() {
    const SEGMENTS: usize = 16;
    let all = SEGMENTS as u32 * PER_SEGMENT;
    for every in [2, 4] {
        let (mut stored, mut refused) = (0, 0);
        for count in (16..all - 2 * PER_SEGMENT).step_by(or_miri(16, 96) as usize) {
            let mut engine = engine(SEGMENTS, EvictionPolicy::VolatileClock);
            fill(&mut engine, every);
            let (keys, gone) = (engine.len(), evicted(&engine));
            let batch = 1_000_000..1_000_000 + count;
            if begin(&mut engine, batch.clone()).is_err() {
                assert_eq!((engine.len(), evicted(&engine)), (keys, gone));
                refused += 1;
                continue;
            }
            assert_eq!(refused, 0, "{count} keys fit, and fewer did not");
            for i in batch.clone() {
                assert!(put(&mut engine, i).is_ok(), "every {every}: {count} keys");
            }
            assert!(batch.into_iter().all(|i| has(&engine, i)));
            engine.end_batch();
            engine.check_invariants();
            stored += 1;
        }
        // Half of the keys may go, or a quarter.
        let most = all / 16 / every;
        assert!(
            stored >= or_miri(most.saturating_sub(12), 1),
            "every {every}: {stored} stored"
        );
        assert!(refused > or_miri(10, 0), "{refused} refused");
    }
}

/// The old value of a key may go for the new one, unless the write goes on
/// from it.
#[test]
fn a_value_of_more_than_half_the_engine_can_be_replaced() {
    for keep in [false, true] {
        let mut engine = allkeys(16);
        let value = vec![1; 8 * SEGMENT];
        write(&mut engine, b"big", &value, PLAIN, 0).unwrap();
        let options = SetOptions {
            expiry: if keep {
                SetExpiry::Keep
            } else {
                SetExpiry::Never
            },
            ..PLAIN
        };
        let value = vec![2; 9 * SEGMENT];
        let result = write(&mut engine, b"big", &value, options, 0);
        assert_eq!(result.is_ok(), !keep);
        let (first, len) = if keep { (1, 8) } else { (2, 9) };
        let there = engine.peek(b"big", 0).unwrap();
        assert_eq!((there[0], there.len()), (first, len * SEGMENT));
    }
}

/// Keys with a deadline that are spread so thinly that no segment has an
/// item's worth of them are found all the same.
#[test]
fn thinly_spread_keys_with_a_deadline_are_evicted() {
    const SEGMENTS: usize = segments(256, 48);
    let mut engine = volatile(SEGMENTS);
    // Three of every 64: 216 of 4,096 bytes. Under Miri less than one of the
    // 16 in a segment, and too few in all to say how many are left.
    fill(&mut engine, 21);
    let evictable = engine.evictable_bytes();
    assert!(evictable > SEGMENTS * SEGMENT / 25, "{evictable} bytes");
    // All but the last two segments of them go for as many new keys.
    let mut written = 0;
    while put(&mut engine, 1_000_000 + written).is_ok() {
        written += 1;
    }
    let left = engine.evictable_bytes();
    assert!(left < 4 * SEGMENT, "{left} of {evictable} bytes are left");
    assert!(written > 0);
    assert!(written as usize * ITEM + 5 * SEGMENT > evictable);
    engine.check_invariants();
}

/// No write pays for many others: with few keys that may go, each walks its
/// share, and none the whole engine.
#[test]
fn no_write_walks_the_whole_engine() {
    // Under Miri fewer and larger ones, but none too large for the log.
    let (limit, len) = if cfg!(miri) { (6, 4_000) } else { (64, 200) };
    let mut engine = Engine::with_memory_limit(limit << 20);
    engine.set_eviction(EvictionPolicy::VolatileClock);
    let value = vec![1; len];
    let mut next = 0u32;
    while evicted(&engine) == 0 {
        let options = if next.is_multiple_of(20) { TTL } else { PLAIN };
        engine
            .set(&next.to_le_bytes(), &value, options, 0)
            .expect("room, or a key to evict");
        next += 1;
    }
    let (mut most, mut all) = (0, 0);
    // Half of what may go is replaced.
    let count = next / 40;
    for i in next..next + count {
        let before = engine.cleaner_stats().copied_bytes;
        engine
            .set_evicting(&i.to_le_bytes(), &value, PLAIN, 0)
            .unwrap();
        let copied = engine.cleaner_stats().copied_bytes - before;
        most = most.max(copied);
        all += copied;
    }
    assert!(all > (limit as u64) << 20 >> 2, "{all} bytes copied");
    assert!(most <= 1 << 20, "{most} bytes copied for one write");
}

/// What goes into the buffer of a snapshot in one step is bounded: a step's
/// worth of the log and one large item.
#[test]
fn a_step_copies_no_more_than_one_large_item_for_a_snapshot() {
    const VALUE: usize = if cfg!(miri) { 2_500 } else { 10_000 };
    for count in [40, 70] {
        let mut engine = allkeys(256);
        for i in 0..count {
            write(&mut engine, &key(i), &[1; VALUE], PLAIN, 0).unwrap();
        }
        engine.snapshot_begin(0);
        let mut most = 0;
        let mut buffer = Vec::new();
        let value = vec![2; 250 * SEGMENT];
        let (result, steps) = write_with(&mut engine, b"new", &value, PLAIN, 0, &mut |engine| {
            most = most.max(engine.snapshot_buffered());
            buffer.clear();
            engine.snapshot_swap_buffer(&mut buffer);
        });
        most = most.max(engine.snapshot_buffered());
        assert_eq!(result, Ok(SetOutcome::Stored));
        assert!(most > 0, "nothing was copied");
        assert!(most <= 64 * 1024 + 2 * VALUE, "{most} bytes in one step");
        assert!(steps > or_miri(3, 1) as usize, "{steps} steps");
        engine.snapshot_end();
    }
}

/// A command on very many keys does not leave its table of them behind.
#[test]
#[cfg_attr(miri, ignore = "nothing is given back below 4096 keys")]
fn what_a_batch_has_held_is_given_back() {
    const KEYS: u32 = 100_000;
    let mut engine = allkeys(2_000);
    begin(&mut engine, 0..KEYS).unwrap();
    for i in 0..KEYS {
        put(&mut engine, i).unwrap();
    }
    let during = engine.held_bytes();
    assert!(during > KEYS as usize * 16, "{during} bytes");
    engine.end_batch();
    assert_eq!(engine.held_keys(), 0);
    let after = engine.held_bytes();
    assert!(after < 200_000, "{after} of {during} bytes are left");
}

/// A value that fits is stored although keys in use are in its way: the walks
/// that spare them are not the last ones.
#[test]
fn used_keys_go_for_a_value_that_fits() {
    for uses in 0..3 {
        let mut engine = allkeys(16);
        put(&mut engine, 0).unwrap();
        for i in 1..or_miri(40, 18) * PER_SEGMENT {
            if uses > 0 {
                engine.get(&key(0), 0);
            }
            put(&mut engine, i).unwrap();
        }
        if uses > 1 {
            engine.get(&key(0), 0);
        }
        let all = vec![b'a'; 13 * SEGMENT - 100];
        let result = write(&mut engine, b"all", &all, PLAIN, 0);
        assert_eq!(result, Ok(SetOutcome::Stored), "{uses} uses");
        engine.check_invariants();
    }
}
