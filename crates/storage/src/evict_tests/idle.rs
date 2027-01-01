use super::*;

/// The event loop does not wait for clients while [`Engine::clean`] says
/// that there is more to do. Without any other call that has to end, with
/// every budget: a small one interrupts the search for a segment.
pub(crate) fn comes_to_rest(engine: &mut Engine, now_ms: u64) {
    for budget in [100, 4096] {
        // Everything can be moved a few times, a part of an item per step.
        let most = 1_000 + 20 * engine.log_segments() * SEGMENT / budget;
        let mut steps = 0;
        while engine.clean(budget, now_ms).pending {
            steps += 1;
            assert!(
                steps < most,
                "no end after {steps} steps of {budget} bytes: {:?}, {} keys with a deadline",
                engine.log_stats(),
                engine.expiring(),
            );
        }
    }
}

/// The search of the segment table finds a segment in which everything has
/// expired and stops there. No key with a deadline is left then, and nothing
/// else to search for.
#[test]
fn the_last_expired_segment_ends_the_search() {
    for policy in [EvictionPolicy::AllKeysClock, EvictionPolicy::VolatileClock] {
        let mut engine = engine(64, policy);
        for i in 0..20 * PER_SEGMENT {
            if i / PER_SEGMENT == 3 {
                put_until(&mut engine, i, 10, 0);
            } else {
                put(&mut engine, i).unwrap();
            }
        }
        // One key with a deadline, in a segment of its own.
        for i in 3 * PER_SEGMENT + 1..4 * PER_SEGMENT {
            engine.del(&key(i), 0);
        }
        comes_to_rest(&mut engine, 11);
        assert_eq!(engine.expiring(), 0, "{policy:?}");
        assert!(!has(&engine, 3 * PER_SEGMENT));
        engine.check_invariants();
    }
}

/// The search is for garbage, a step ends in the middle of it, and then the
/// garbage is gone by other means.
#[test]
fn a_search_ends_when_there_is_nothing_left_to_search_for() {
    let mut engine = allkeys(64);
    for i in 0..30 * PER_SEGMENT {
        put(&mut engine, i).unwrap();
    }
    // All but one key of every second segment.
    let first = |i: &u32| i.is_multiple_of(PER_SEGMENT);
    let odd = |i: &u32| (i / PER_SEGMENT) % 2 == 1;
    for i in (0..30 * PER_SEGMENT).filter(odd).filter(|i| !first(i)) {
        engine.del(&key(i), 0);
    }
    assert!(engine.clean(100, 0).pending);
    for i in (0..30 * PER_SEGMENT).filter(odd).filter(first) {
        engine.del(&key(i), 0);
    }
    assert_eq!(engine.log_stats().dead_closed_bytes, 0);
    comes_to_rest(&mut engine, 0);
}

/// Runs of keys of one kind, so that whole segments expire, die or stay, with
/// steps of every size in between: whatever state that leaves the cleaner in,
/// it comes to rest, at once and after the keys have run out.
#[test]
fn every_engine_comes_to_rest() {
    for seed in 0..u64::from(or_miri(600, 2)) {
        let mut rng = Rng(seed);
        let policy = EvictionPolicy::ALL[1 + seed as usize % 2];
        let segments = 5 + rng.below(30) as usize;
        let mut engine = engine(segments, policy);
        let mut next = 0;
        let mut held = Vec::new();
        for _ in 0..rng.below(or_miri(60, 15).into()) {
            let count = rng.below(u64::from(3 * PER_SEGMENT)) as u32;
            // Some of a run are removed again, or nearly all.
            let gone = [0, 2, 20, 1_000][rng.below(4) as usize];
            let options = match rng.below(3) {
                0 => PLAIN,
                deadline => PLAIN.expire_at(10 * deadline),
            };
            let len = if rng.one_in(8) { SEGMENT / 2 } else { 40 };
            for i in next..next + count {
                // (Refused where nothing may be evicted.)
                let _ = write(&mut engine, &key(i), &vec![1; len], options, 0);
                if rng.one_in(3) {
                    engine.get(&key(i), 0);
                }
                if rng.one_in(200) && has(&engine, i) {
                    engine.hold(&key(i));
                    held.push(i);
                }
            }
            for i in next..next + count {
                if gone > 0 && !rng.one_in(gone) {
                    engine.del(&key(i), 0);
                }
            }
            next += count;
            if rng.one_in(2) {
                engine.clean(1 + rng.below(3_000) as usize, rng.below(25));
            }
        }
        for now in [0, 11, 21] {
            comes_to_rest(&mut engine, now);
        }
        for i in held {
            engine.unhold(&key(i));
        }
        comes_to_rest(&mut engine, 21);
        // (Expired keys between live ones may be left: the sweep removes them.)
        engine.check_invariants();
    }
}
