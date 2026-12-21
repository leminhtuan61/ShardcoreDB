//! Behavioural tests every [`ShardStore`] implementation must pass.
//!
//! Each check is a generic function; [`conformance_tests!`] turns them into
//! `#[test]`s for one implementation.

use crate::{
    KeyExpiry, MAX_KEY_LEN, MAX_VALUE_LEN, SetExpiry, SetOptions, SetOutcome, ShardStore,
    StoreError,
};

use SetOutcome::{ConditionNotMet, Stored};

/// Generates one `#[test]` per conformance check for the store built by `$new`.
macro_rules! conformance_tests {
    ($new:expr) => {
        crate::conformance::conformance_tests!(@each $new;
            get_set_del
            empty_key_and_value
            binary_keys_are_distinct
            overwrite_replaces_value_and_expiry
            if_absent
            if_present
            expiry_boundary
            expired_key_behaves_as_missing
            past_deadline_is_accepted
            set_nx_px_as_a_lock
            keep_carries_the_deadline_over
            set_expiry_changes_only_the_deadline
            set_expiry_on_missing_and_expired_keys
            sweep_removes_exactly_the_expired_keys
            expiring_counts_keys_with_a_deadline
            del_is_per_key
            len_counts_keys
            length_limits
        );
    };
    (@each $new:expr; $($name:ident)*) => {
        $(
            #[test]
            fn $name() {
                crate::conformance::$name(&mut $new);
            }
        )*
    };
}
pub(crate) use conformance_tests;

fn set(s: &mut impl ShardStore, key: &[u8], value: &[u8], now: u64) {
    assert_eq!(s.set(key, value, SetOptions::new(), now), Ok(Stored));
}

pub(crate) fn get_set_del(s: &mut impl ShardStore) {
    assert_eq!(s.get(b"k", 0), None);
    assert_eq!(s.expiry(b"k", 0), KeyExpiry::Missing);
    assert!(!s.del(b"k", 0));

    set(s, b"k", b"v", 0);
    assert_eq!(s.get(b"k", 0), Some(&b"v"[..]));
    assert_eq!(s.expiry(b"k", 0), KeyExpiry::Never);
    // Without a deadline the key outlives any clock value.
    assert_eq!(s.get(b"k", u64::MAX), Some(&b"v"[..]));

    assert!(s.del(b"k", 0));
    assert!(!s.del(b"k", 0));
    assert_eq!(s.get(b"k", 0), None);
}

pub(crate) fn empty_key_and_value(s: &mut impl ShardStore) {
    set(s, b"", b"", 0);
    assert_eq!(s.get(b"", 0), Some(&b""[..]));
    set(s, b"", b"x", 0);
    assert_eq!(s.get(b"", 0), Some(&b"x"[..]));
    assert!(s.del(b"", 0));
    assert_eq!(s.get(b"", 0), None);
}

pub(crate) fn binary_keys_are_distinct(s: &mut impl ShardStore) {
    let keys: [&[u8]; 6] = [b"a", b"a\0", b"\0a", b"A", b"aa", &[0xff, 0x00, 0xff]];
    for (i, key) in keys.iter().enumerate() {
        set(s, key, &[i as u8], 0);
    }
    for (i, key) in keys.iter().enumerate() {
        assert_eq!(s.get(key, 0), Some(&[i as u8][..]));
    }
    assert_eq!(s.len(), keys.len());
}

pub(crate) fn overwrite_replaces_value_and_expiry(s: &mut impl ShardStore) {
    let with_ttl = SetOptions::new().expire_at(100);
    assert_eq!(s.set(b"k", b"short", with_ttl, 0), Ok(Stored));
    assert_eq!(s.expiry(b"k", 0), KeyExpiry::At(100));

    // A plain SET drops the deadline, whatever the size of the new value.
    let long = [7u8; 300];
    set(s, b"k", &long, 0);
    assert_eq!(s.get(b"k", 0), Some(&long[..]));
    assert_eq!(s.expiry(b"k", 0), KeyExpiry::Never);
    assert_eq!(s.get(b"k", 1_000), Some(&long[..]));

    // And a SET with a deadline replaces it.
    assert_eq!(
        s.set(b"k", b"v", SetOptions::new().expire_at(50), 0),
        Ok(Stored)
    );
    assert_eq!(
        s.set(b"k", b"w", SetOptions::new().expire_at(70), 0),
        Ok(Stored)
    );
    assert_eq!(s.expiry(b"k", 0), KeyExpiry::At(70));
    assert_eq!(s.get(b"k", 60), Some(&b"w"[..]));
    assert_eq!(s.len(), 1);
}

pub(crate) fn if_absent(s: &mut impl ShardStore) {
    let nx = SetOptions::if_absent();
    assert_eq!(s.set(b"k", b"1", nx, 0), Ok(Stored));
    assert_eq!(s.set(b"k", b"2", nx, 0), Ok(ConditionNotMet));
    assert_eq!(s.get(b"k", 0), Some(&b"1"[..]));

    // A failed NX leaves the existing expiry alone.
    assert_eq!(s.set(b"k", b"3", nx.expire_at(10), 0), Ok(ConditionNotMet));
    assert_eq!(s.expiry(b"k", 0), KeyExpiry::Never);

    assert!(s.del(b"k", 0));
    assert_eq!(s.set(b"k", b"4", nx, 0), Ok(Stored));
    assert_eq!(s.get(b"k", 0), Some(&b"4"[..]));
}

pub(crate) fn if_present(s: &mut impl ShardStore) {
    let xx = SetOptions::if_present();
    assert_eq!(s.set(b"k", b"1", xx, 0), Ok(ConditionNotMet));
    assert_eq!(s.get(b"k", 0), None);
    assert_eq!(s.len(), 0);

    set(s, b"k", b"1", 0);
    assert_eq!(s.set(b"k", b"2", xx.expire_at(10), 0), Ok(Stored));
    assert_eq!(s.get(b"k", 0), Some(&b"2"[..]));
    assert_eq!(s.expiry(b"k", 0), KeyExpiry::At(10));
}

pub(crate) fn expiry_boundary(s: &mut impl ShardStore) {
    assert_eq!(
        s.set(b"k", b"v", SetOptions::new().expire_at(100), 40),
        Ok(Stored)
    );
    // Live up to and including the deadline...
    assert_eq!(s.get(b"k", 99), Some(&b"v"[..]));
    assert_eq!(s.get(b"k", 100), Some(&b"v"[..]));
    assert_eq!(s.expiry(b"k", 100), KeyExpiry::At(100));
    // ...and expired one millisecond later.
    assert_eq!(s.get(b"k", 101), None);
    assert_eq!(s.expiry(b"k", 101), KeyExpiry::Missing);

    // The far end of the timeline works too.
    assert_eq!(
        s.set(b"far", b"v", SetOptions::new().expire_at(u64::MAX), 0),
        Ok(Stored)
    );
    assert_eq!(s.expiry(b"far", u64::MAX), KeyExpiry::At(u64::MAX));
    assert_eq!(s.get(b"far", u64::MAX), Some(&b"v"[..]));
}

pub(crate) fn expired_key_behaves_as_missing(s: &mut impl ShardStore) {
    let ttl = SetOptions::new().expire_at(10);

    assert_eq!(s.set(b"a", b"v", ttl, 0), Ok(Stored));
    assert!(!s.del(b"a", 11), "del of an expired key deletes nothing");
    assert_eq!(s.get(b"a", 0), None, "an expired key stays gone");

    assert_eq!(s.set(b"b", b"v", ttl, 0), Ok(Stored));
    assert_eq!(
        s.set(b"b", b"w", SetOptions::if_present(), 11),
        Ok(ConditionNotMet)
    );
    assert_eq!(s.get(b"b", 11), None);

    assert_eq!(s.set(b"c", b"v", ttl, 0), Ok(Stored));
    assert_eq!(s.set(b"c", b"w", SetOptions::if_absent(), 11), Ok(Stored));
    assert_eq!(s.get(b"c", 11), Some(&b"w"[..]));
    assert_eq!(
        s.expiry(b"c", 11),
        KeyExpiry::Never,
        "the old deadline is gone"
    );

    assert_eq!(s.set(b"d", b"v", ttl, 0), Ok(Stored));
    assert_eq!(s.expiry(b"d", 11), KeyExpiry::Missing);
}

pub(crate) fn past_deadline_is_accepted(s: &mut impl ShardStore) {
    assert_eq!(
        s.set(b"k", b"v", SetOptions::new().expire_at(5), 10),
        Ok(Stored)
    );
    assert_eq!(s.get(b"k", 10), None);
    // It also replaces a live value, which then reads as deleted.
    set(s, b"k", b"live", 10);
    assert_eq!(
        s.set(b"k", b"v", SetOptions::new().expire_at(5), 10),
        Ok(Stored)
    );
    assert_eq!(s.get(b"k", 10), None);
    assert_eq!(s.expiry(b"k", 10), KeyExpiry::Missing);
}

/// The workload the store is designed around: `SET key token NX PX ttl`.
pub(crate) fn set_nx_px_as_a_lock(s: &mut impl ShardStore) {
    let mut now = 1_700_000_000_000u64; // a Unix timestamp in milliseconds
    let lock = |ttl_ms: u64, now: u64| SetOptions::if_absent().expire_at(now + ttl_ms);

    assert_eq!(s.set(b"idem:1", b"req-a", lock(30, now), now), Ok(Stored));
    for _ in 0..30 {
        now += 1;
        assert_eq!(
            s.set(b"idem:1", b"req-b", lock(30, now), now),
            Ok(ConditionNotMet)
        );
        assert_eq!(s.get(b"idem:1", now), Some(&b"req-a"[..]));
    }
    now += 1;
    assert_eq!(s.set(b"idem:1", b"req-b", lock(30, now), now), Ok(Stored));
    assert_eq!(s.get(b"idem:1", now), Some(&b"req-b"[..]));
    assert_eq!(s.expiry(b"idem:1", now), KeyExpiry::At(now + 30));
}

const KEEP: SetOptions = SetOptions {
    condition: crate::SetCondition::Always,
    expiry: SetExpiry::Keep,
};

pub(crate) fn keep_carries_the_deadline_over(s: &mut impl ShardStore) {
    // A new key gets no deadline from KEEPTTL.
    assert_eq!(s.set(b"k", b"1", KEEP, 0), Ok(Stored));
    assert_eq!(s.expiry(b"k", 0), KeyExpiry::Never);

    assert_eq!(
        s.set(b"k", b"2", SetOptions::new().expire_at(100), 0),
        Ok(Stored)
    );
    // Whatever the size of the new value.
    let long = [9u8; 500];
    for value in [&b"3"[..], &long, b""] {
        assert_eq!(s.set(b"k", value, KEEP, 50), Ok(Stored));
        assert_eq!(s.get(b"k", 50), Some(value));
        assert_eq!(s.expiry(b"k", 50), KeyExpiry::At(100));
    }
    assert_eq!(s.get(b"k", 101), None);

    // The deadline of an expired key is not carried over: the key is new.
    assert_eq!(
        s.set(b"e", b"1", SetOptions::new().expire_at(10), 0),
        Ok(Stored)
    );
    assert_eq!(s.set(b"e", b"2", KEEP, 11), Ok(Stored));
    assert_eq!(s.expiry(b"e", 11), KeyExpiry::Never);
    assert_eq!(s.get(b"e", u64::MAX), Some(&b"2"[..]));

    // KEEPTTL combines with the conditions.
    let keep_if_present = SetOptions {
        expiry: SetExpiry::Keep,
        ..SetOptions::if_present()
    };
    assert_eq!(
        s.set(b"none", b"v", keep_if_present, 0),
        Ok(ConditionNotMet)
    );
    assert_eq!(
        s.set(b"p", b"1", SetOptions::new().expire_at(30), 0),
        Ok(Stored)
    );
    assert_eq!(s.set(b"p", b"2", keep_if_present, 0), Ok(Stored));
    assert_eq!(s.expiry(b"p", 0), KeyExpiry::At(30));
}

pub(crate) fn set_expiry_changes_only_the_deadline(s: &mut impl ShardStore) {
    let long = [3u8; 300];
    for value in [&b""[..], b"v", &long] {
        set(s, b"k", value, 0);
        assert_eq!(s.set_expiry(b"k", SetExpiry::At(100), 0), Ok(true));
        assert_eq!(s.expiry(b"k", 0), KeyExpiry::At(100));
        assert_eq!(s.get(b"k", 100), Some(value));

        assert_eq!(s.set_expiry(b"k", SetExpiry::At(40), 0), Ok(true));
        assert_eq!(s.expiry(b"k", 0), KeyExpiry::At(40));
        assert_eq!(s.set_expiry(b"k", SetExpiry::Keep, 0), Ok(true));
        assert_eq!(s.expiry(b"k", 0), KeyExpiry::At(40));

        assert_eq!(s.set_expiry(b"k", SetExpiry::Never, 0), Ok(true));
        assert_eq!(s.expiry(b"k", 0), KeyExpiry::Never);
        assert_eq!(s.set_expiry(b"k", SetExpiry::Never, 0), Ok(true));
        assert_eq!(s.get(b"k", u64::MAX), Some(value));
        assert_eq!(s.len(), 1);
    }

    // A deadline in the past: the key is gone from the next operation on.
    assert_eq!(s.set_expiry(b"k", SetExpiry::At(5), 10), Ok(true));
    assert_eq!(s.get(b"k", 10), None);
    assert_eq!(s.len(), 0);
}

pub(crate) fn set_expiry_on_missing_and_expired_keys(s: &mut impl ShardStore) {
    for expiry in [SetExpiry::At(100), SetExpiry::Never, SetExpiry::Keep] {
        assert_eq!(s.set_expiry(b"missing", expiry, 0), Ok(false));
    }
    assert_eq!(s.len(), 0, "set_expiry creates nothing");

    assert_eq!(
        s.set(b"k", b"v", SetOptions::new().expire_at(10), 0),
        Ok(Stored)
    );
    // An expired key cannot be brought back.
    assert_eq!(s.set_expiry(b"k", SetExpiry::Never, 11), Ok(false));
    assert_eq!(s.set_expiry(b"k", SetExpiry::At(1_000), 11), Ok(false));
    assert_eq!(s.get(b"k", 0), None);
    assert_eq!(s.len(), 0);
}

/// Sweeps until two passes are complete, so that every key has been looked
/// at wherever the sweep stood before. Returns the number of keys removed.
pub(crate) fn sweep_all(s: &mut impl ShardStore, budget: usize, now: u64) -> usize {
    let mut removed = 0;
    let mut passes = 0;
    while passes < 2 {
        let step = s.sweep(budget, now);
        removed += step.removed;
        passes += usize::from(step.pass_completed);
    }
    removed
}

pub(crate) fn sweep_removes_exactly_the_expired_keys(s: &mut impl ShardStore) {
    assert_eq!(sweep_all(s, 16, 1_000), 0, "an empty store");
    for i in 0..200u8 {
        let options = match i % 4 {
            0 => SetOptions::new(),
            1 => SetOptions::new().expire_at(10),
            2 => SetOptions::new().expire_at(20),
            _ => SetOptions::new().expire_at(u64::MAX),
        };
        assert_eq!(s.set(&[b'k', i], &[i], options, 0), Ok(Stored));
    }
    // Live up to and including the deadline.
    assert_eq!(sweep_all(s, 16, 10), 0);
    assert_eq!(s.len(), 200);

    assert_eq!(sweep_all(s, 16, 11), 50);
    assert_eq!(s.len(), 150);
    assert_eq!(sweep_all(s, 1, 11), 0);

    // A key that was given more time is not removed; one whose time was cut
    // short is.
    assert_eq!(s.set_expiry(&[b'k', 2], SetExpiry::At(500), 11), Ok(true));
    assert_eq!(s.set_expiry(&[b'k', 6], SetExpiry::Never, 11), Ok(true));
    assert_eq!(s.set_expiry(&[b'k', 0], SetExpiry::At(15), 11), Ok(true));
    assert_eq!(sweep_all(s, 7, 21), 49);
    assert_eq!(s.len(), 101);

    assert_eq!(sweep_all(s, 1_000_000, 21), 0);
    for i in 0..200u8 {
        let live = match i {
            0 => false,
            2 | 6 => true,
            _ => i % 4 == 0 || i % 4 == 3,
        };
        let expected = live.then_some([i]);
        assert_eq!(
            s.get(&[b'k', i], 21),
            expected.as_ref().map(|v| &v[..]),
            "key {i}"
        );
    }
    assert_eq!(s.len(), 101);
}

pub(crate) fn expiring_counts_keys_with_a_deadline(s: &mut impl ShardStore) {
    assert_eq!(s.expiring(), 0);
    set(s, b"a", b"1", 0);
    assert_eq!(s.expiring(), 0);
    assert_eq!(
        s.set(b"b", b"1", SetOptions::new().expire_at(10), 0),
        Ok(Stored)
    );
    assert_eq!(s.set_expiry(b"a", SetExpiry::At(20), 0), Ok(true));
    assert_eq!(s.expiring(), 2);
    // Overwriting keeps or drops the deadline as asked.
    assert_eq!(s.set(b"a", b"2", KEEP, 0), Ok(Stored));
    assert_eq!(s.expiring(), 2);
    set(s, b"a", b"3", 0);
    assert_eq!(s.expiring(), 1);
    // An expired key counts until it is removed.
    assert_eq!(s.expiring(), 1);
    assert_eq!(s.get(b"b", 11), None);
    assert_eq!(s.expiring(), 0);

    assert_eq!(
        s.set(b"c", b"1", SetOptions::new().expire_at(10), 0),
        Ok(Stored)
    );
    assert!(s.del(b"c", 0));
    assert_eq!(s.expiring(), 0);
    assert_eq!(
        s.set(b"d", b"1", SetOptions::new().expire_at(10), 0),
        Ok(Stored)
    );
    assert_eq!(s.set_expiry(b"d", SetExpiry::Never, 0), Ok(true));
    assert_eq!(s.expiring(), 0);
    assert_eq!(
        s.set(b"e", b"1", SetOptions::new().expire_at(10), 0),
        Ok(Stored)
    );
    assert_eq!(sweep_all(s, 8, 11), 1);
    assert_eq!(s.expiring(), 0);
}

pub(crate) fn del_is_per_key(s: &mut impl ShardStore) {
    for i in 0..100u8 {
        set(s, &[b'k', i], &[i], 0);
    }
    for i in (0..100u8).step_by(2) {
        assert!(s.del(&[b'k', i], 0));
    }
    for i in 0..100u8 {
        let expected = (i % 2 == 1).then_some([i]);
        assert_eq!(s.get(&[b'k', i], 0), expected.as_ref().map(|v| &v[..]));
    }
    assert_eq!(s.len(), 50);
}

pub(crate) fn len_counts_keys(s: &mut impl ShardStore) {
    assert!(s.is_empty());
    set(s, b"a", b"1", 0);
    set(s, b"b", b"2", 0);
    set(s, b"a", b"3", 0);
    assert_eq!(s.len(), 2);

    // An expired key may still be counted until something touches it.
    assert_eq!(
        s.set(b"c", b"4", SetOptions::new().expire_at(5), 0),
        Ok(Stored)
    );
    assert_eq!(s.len(), 3);
    assert!((2..=3).contains(&s.len()));
    assert_eq!(s.get(b"c", 6), None);
    assert_eq!(s.len(), 2);

    assert!(s.del(b"a", 6));
    assert!(s.del(b"b", 6));
    assert!(s.is_empty());
}

pub(crate) fn length_limits(s: &mut impl ShardStore) {
    // A 512 MiB buffer is too much for an interpreter.
    if cfg!(miri) {
        return;
    }
    // One byte over each limit. The buffer is zeroed and never written to, so
    // the operating system does not actually back it with memory.
    let big = vec![0u8; MAX_KEY_LEN.max(MAX_VALUE_LEN) + 1];
    set(s, b"k", b"v", 0);

    let long_key = &big[..MAX_KEY_LEN + 1];
    assert_eq!(
        s.set(long_key, b"v", SetOptions::new(), 0),
        Err(StoreError::KeyTooLong)
    );
    // The limits are checked before the condition.
    assert_eq!(
        s.set(long_key, b"v", SetOptions::if_present(), 0),
        Err(StoreError::KeyTooLong)
    );

    let long_value = &big[..MAX_VALUE_LEN + 1];
    assert_eq!(
        s.set(b"k", long_value, SetOptions::new(), 0),
        Err(StoreError::ValueTooLong)
    );
    assert_eq!(
        s.get(b"k", 0),
        Some(&b"v"[..]),
        "a rejected set changes nothing"
    );
    assert_eq!(s.len(), 1);
}
