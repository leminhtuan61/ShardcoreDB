//! Tests of sorted sets beyond those against the model, which are in
//! [`tests`](super::tests).

use super::order::FIRST_LEAF;
use super::tests::{SMALL, TINY, engine as engine_with, sorted, write};
use super::{
    CollectionStore, Kind, ListStore, LoadError, ScoreBound, SetStore, SortedAddRule, SortedAdded,
    SortedSetStore, WrongType, element,
};
use crate::engine::{Config, Engine};
use crate::item::Item;
use crate::snapshot::{self, Entry};
use crate::snapshot_tests::Rng;
use crate::{CollectionError, SetOptions, ShardStore, SnapshotProgress, StoreError};

const ALL: (usize, usize) = (0, usize::MAX);

fn add(engine: &mut Engine, key: &[u8], member: &str, score: f64) -> SortedAdded {
    let members = [(member.as_bytes(), score)];
    let rule = SortedAddRule::default();
    engine.sorted_add(key, &members, rule, 0).unwrap()
}

/// Checks that no leaf has more than it may.
fn check_bound(engine: &mut Engine, key: &[u8]) {
    let id = engine.split_hash_id(key, 0).expect("the set is packed");
    let limit = engine.collections.limits.chunk_bytes;
    let set = engine.collections.get(id);
    for leaf in set.order().check() {
        let chunk = set.chunk(FIRST_LEAF + leaf.number as usize).unwrap();
        let chunk = Item::parse(engine.log.bytes(chunk));
        let bytes = element::used(chunk.value()).len();
        assert!(leaf.count == 1 || bytes <= limit, "{bytes} bytes");
    }
}

/// The members in order, joined.
fn names(engine: &mut Engine, key: &[u8]) -> String {
    let members = sorted(engine, key, ALL, false, 0).unwrap();
    let names: Vec<String> = members
        .into_iter()
        .map(|(member, _)| String::from_utf8(member).unwrap())
        .collect();
    names.join(" ")
}

/// Members with the same score are in the order of their bytes, also those
/// that are stored as integers, in both forms.
#[test]
fn equal_scores_are_in_the_order_of_the_members() {
    for more in [0, if cfg!(miri) { 90 } else { 2_000 }] {
        let mut engine = Engine::new();
        for member in ["b", "9", "10", "", "-5", "a", "100", "1x"] {
            add(&mut engine, b"z", member, 1.0);
        }
        // Negative zero is zero, and keeps its sign.
        add(&mut engine, b"z", "zero", 0.0);
        add(&mut engine, b"z", "minus", -0.0);
        for i in 0..more {
            add(&mut engine, b"z", &format!("x{i:05}"), 2.0);
        }
        engine.check_invariants();
        assert_eq!(engine.split_hash_id(b"z", 0).is_some(), more > 0);
        let first = "minus zero  -5 10 100 1x 9 a b";
        assert!(names(&mut engine, b"z").starts_with(first));
        let minus = engine.sorted_score(b"z", b"minus", 0).unwrap().unwrap();
        assert!(minus.is_sign_negative());
        let rank = engine.sorted_rank(b"z", b"10", 0);
        assert_eq!(rank, Ok(Some((4, 1.0))));
        for (score, after, before) in [
            (0.0, false, 0),
            (-0.0, true, 2),
            (1.0, false, 2),
            (1.0, true, 10),
            (f64::INFINITY, false, 10 + more),
            (f64::NEG_INFINITY, true, 0),
        ] {
            let bound = ScoreBound { score, after };
            assert_eq!(
                engine.sorted_before(b"z", bound, 0),
                Ok(before),
                "{bound:?}"
            );
        }
    }
}

#[test]
fn members_are_treated_one_after_the_other() {
    let mut engine = Engine::new();
    let mut add = |members: &[(&[u8], f64)], rule| {
        let done = engine.sorted_add(b"z", members, rule, 0).unwrap();
        let a = engine.sorted_score(b"z", b"a", 0).unwrap();
        (done.added, done.changed, a)
    };
    let rule = SortedAddRule::default();
    assert_eq!(add(&[(b"a", 1.0), (b"a", 2.0)], rule), (1, 1, Some(2.0)));
    // There and back again.
    assert_eq!(add(&[(b"a", 1.0), (b"a", 2.0)], rule), (0, 2, Some(2.0)));
    assert_eq!(add(&[(b"a", 2.0)], rule), (0, 0, Some(2.0)));
    let greater = SortedAddRule {
        only_greater: true,
        ..rule
    };
    let many: [(&[u8], f64); 4] = [(b"a", 1.0), (b"a", 5.0), (b"a", 4.0), (b"b", 0.0)];
    assert_eq!(add(&many, greater), (1, 1, Some(5.0)));
    let less = SortedAddRule {
        only_less: true,
        ..rule
    };
    assert_eq!(add(&[(b"a", 6.0), (b"a", 3.0)], less), (0, 1, Some(3.0)));
    let new = SortedAddRule {
        only_new: true,
        ..rule
    };
    assert_eq!(add(&[(b"a", 9.0), (b"c", 1.0)], new), (1, 0, Some(3.0)));
    let old = SortedAddRule {
        only_old: true,
        ..rule
    };
    assert_eq!(add(&[(b"a", 9.0), (b"d", 1.0)], old), (0, 1, Some(9.0)));
    assert_eq!(engine.sorted_size(b"z", 0).unwrap().members, 3);
    // Nothing is made for a member that is not to be added.
    let none = engine.sorted_add(b"none", &[(b"a", 1.0)], old, 0);
    assert_eq!(none, Ok(SortedAdded::default()));
    assert_eq!(engine.key_type(b"none", 0), None);
}

/// Changing scores writes one chunk of each kind, and leaves that are emptied
/// are joined: a set whose scores change for a long time stays as small as a
/// new one, or nearly.
#[test]
fn leaves_stay_filled() {
    let n = if cfg!(miri) { 120 } else { 5_000 };
    let mut rng = Rng(7);
    let mut engine = Engine::new();
    let leaves = |engine: &mut Engine| {
        let id = engine.split_hash_id(b"z", 0).expect("the set is packed");
        engine.collections.get(id).order().leaves()
    };
    for i in 0..n {
        add(&mut engine, b"z", &format!("member{i:06}"), i as f64);
    }
    engine.check_invariants();
    // In order: one leaf after the other is filled. An entry takes 17 bytes.
    let filled = leaves(&mut engine);
    assert!(filled <= n * 17 / 480 + 2, "{filled} leaves");
    for _ in 0..if cfg!(miri) { 60 } else { 4 * n } {
        let i = rng.below(n as u64);
        let score = rng.below(1_000_000) as f64 / 4.0;
        add(&mut engine, b"z", &format!("member{i:06}"), score);
        engine.clean(4_096, 0);
    }
    engine.check_invariants();
    check_bound(&mut engine, b"z");
    // An entry takes up to 23 bytes now.
    let random = leaves(&mut engine);
    assert!(random <= 2 * n * 23 / 512 + 2, "{random} leaves");
    // All but one in 16 go.
    for i in (0..n).filter(|i| i % 16 != 0) {
        let member = format!("member{i:06}");
        assert_eq!(engine.sorted_remove(b"z", &[member.as_bytes()], 0), Ok(1));
        if !cfg!(miri) && i % 101 == 0 {
            engine.check_invariants();
        }
    }
    if !cfg!(miri) {
        let few = leaves(&mut engine);
        assert!(few <= random / 4, "{few} of {random} leaves");
    }
    engine.check_invariants();
}

/// An entry that is added next to a leaf without room begins one of its own,
/// and the other leaf stays where it is: a long member is not copied for its
/// neighbours.
#[test]
fn a_full_leaf_is_not_written_for_its_neighbours() {
    let mut engine = Engine::new();
    for i in 0..100 {
        add(&mut engine, b"z", &format!("member{i:06}"), i as f64);
    }
    let long = "m".repeat(5_000);
    add(&mut engine, b"z", &long, 50.5);
    let item = |engine: &mut Engine| {
        let id = engine.split_hash_id(b"z", 0).expect("the set is packed");
        let set = engine.collections.get(id);
        let (leaf, start) = set.order().leaf(51);
        assert_eq!((leaf.count, start), (1, 51));
        set.chunk(FIRST_LEAF + leaf.number as usize)
    };
    let before = item(&mut engine);
    for (i, score) in [50.6, 50.4, 51.5, 49.5].into_iter().enumerate() {
        // Those before it are taken away again, so that its rank stays.
        let member = format!("new{i}");
        add(&mut engine, b"z", &member, score);
        engine.check_invariants();
        if score < 50.5 {
            let removed = engine.sorted_remove(b"z", &[member.as_bytes()], 0);
            assert_eq!(removed, Ok(1));
        }
        assert_eq!(item(&mut engine), before, "{score}");
    }
    engine.check_invariants();
}

/// A write that is refused changes neither the scores nor the order, and
/// members can be removed without any memory.
#[test]
fn a_refused_add_changes_nothing_and_a_removal_needs_no_memory() {
    let config = Config {
        max_segments: if cfg!(miri) { 4 } else { 10 },
        ..TINY
    };
    let mut engine = engine_with(config, SMALL);
    let rule = SortedAddRule::default();
    let mut members: Vec<String> = Vec::new();
    loop {
        let member = format!("member{}", members.len());
        let score = (members.len() * 37 % 101) as f64 / 2.0;
        let answer = write(&mut engine, 0, |engine| {
            engine.sorted_add(b"z", &[(member.as_bytes(), score)], rule, 0)
        });
        if answer.is_err() {
            break;
        }
        members.push(member);
    }
    assert!(members.len() > 30);
    let before = sorted(&mut engine, b"z", ALL, false, 0);
    // All scores at once: both kinds of chunks would be written anew.
    let all: Vec<(&[u8], f64)> = (members.iter())
        .map(|member| (member.as_bytes(), 0.123))
        .collect();
    let answer = write(&mut engine, 0, |engine| {
        engine.sorted_add(b"z", &all, rule, 0)
    });
    assert_eq!(answer, Err(StoreError::OutOfMemory.into()));
    assert_eq!(sorted(&mut engine, b"z", ALL, false, 0), before);
    engine.check_invariants();
    for (i, member) in members.iter().enumerate() {
        assert_eq!(engine.sorted_remove(b"z", &[member.as_bytes()], 0), Ok(1));
        if !cfg!(miri) || i % 40 == 0 {
            engine.check_invariants();
        }
    }
    assert_eq!(engine.key_type(b"z", 0), None);
}

#[test]
fn many_members_at_once() {
    let n = if cfg!(miri) { 150 } else { 30_000 };
    let mut rng = Rng(3);
    let mut engine = Engine::new();
    let rule = SortedAddRule::default();
    for round in 0..3 {
        let names: Vec<String> = (0..n).map(|i| format!("m{}", i * (round + 1))).collect();
        let members: Vec<(&[u8], f64)> = (names.iter())
            .map(|name| (name.as_bytes(), rng.below(500) as f64 / 8.0))
            .collect();
        engine.sorted_add(b"z", &members, rule, 0).unwrap();
        engine.check_invariants();
        check_bound(&mut engine, b"z");
        for (member, score) in members.iter().rev().take(50) {
            assert_eq!(engine.sorted_score(b"z", member, 0), Ok(Some(*score)));
        }
    }
    let names: Vec<String> = (0..3 * n).map(|i| format!("m{i}")).collect();
    let names: Vec<&[u8]> = names.iter().map(|name| name.as_bytes()).collect();
    let size = engine.sorted_size(b"z", 0).unwrap().members;
    assert_eq!(engine.sorted_remove(b"z", &names, 0), Ok(size));
    assert_eq!(engine.len(), 0);
    engine.check_invariants();
}

#[test]
fn a_sorted_set_and_the_other_types_refuse_each_other() {
    let mut engine = Engine::new();
    engine.set(b"s", b"1", SetOptions::new(), 0).unwrap();
    engine.hash_set(b"h", &[(b"f", b"1")], false, 0).unwrap();
    engine.set_add(b"m", &[b"f"], 0).unwrap();
    let rule = SortedAddRule::default();
    for key in [&b"s"[..], b"h", b"m"] {
        let answer = engine.sorted_add(key, &[(b"f", 1.0)], rule, 0);
        assert_eq!(answer, Err(CollectionError::WrongType));
        assert_eq!(engine.sorted_add_need(key, &[(b"f", Some(1.0))], 0), 0);
        assert_eq!(engine.sorted_remove(key, &[b"f"], 0), Err(WrongType));
        assert_eq!(engine.sorted_score(key, b"f", 0), Err(WrongType));
        assert_eq!(engine.sorted_rank(key, b"f", 0), Err(WrongType));
        assert_eq!(engine.sorted_size(key, 0), Err(WrongType));
        assert_eq!(sorted(&mut engine, key, ALL, false, 0), Err(WrongType));
    }
    for count in [3, 100] {
        for i in 0..count {
            add(&mut engine, b"z", &format!("{i}"), 1.0);
        }
        assert_eq!(engine.hash_size(b"z", 0), Err(WrongType));
        assert_eq!(engine.set_has(b"z", b"1", 0), Err(WrongType));
        assert_eq!(engine.list_size(b"z", 0), Err(WrongType));
        assert_eq!(engine.get_string(b"z", 0), Err(WrongType));
    }
    engine.check_invariants();
}

/// The two kinds of parts of a sorted set have to tell the same: neither a
/// member nor its score nor its place is taken on trust.
#[test]
fn a_sorted_set_is_loaded_from_parts_that_agree() {
    let n = if cfg!(miri) { 90 } else { 1_000 };
    let mut engine = Engine::new();
    for i in 0..n {
        add(
            &mut engine,
            b"z",
            &format!("member:{i}"),
            (i * 7 % 50) as f64,
        );
    }
    let expected = sorted(&mut engine, b"z", ALL, false, 0).unwrap();
    engine.snapshot_begin(0);
    while engine.snapshot_step(64) != SnapshotProgress::Complete {}
    let mut stream = Vec::new();
    engine.snapshot_swap_buffer(&mut stream);
    let entries: Vec<Entry<'_>> = snapshot::entries(&stream).map(Result::unwrap).collect();

    let load = |entries: &[Entry<'_>]| {
        let mut engine = Engine::new();
        for entry in entries {
            engine.load(*entry, 0)?;
        }
        engine.load_end()?;
        engine.check_invariants();
        let loaded = sorted(&mut engine, b"z", ALL, false, 0).unwrap();
        // It goes on from there.
        add(&mut engine, b"z", "one more", 3.0);
        assert_eq!(engine.sorted_remove(b"z", &[b"one more"], 0), Ok(1));
        engine.check_invariants();
        Ok(loaded)
    };
    assert_eq!(load(&entries), Ok(expected.clone()));
    let mut rng = Rng(5);
    for _ in 0..if cfg!(miri) { 1 } else { 5 } {
        let mut shuffled = entries.clone();
        for at in (2..shuffled.len()).rev() {
            shuffled.swap(at, 1 + rng.below(at as u64) as usize);
        }
        assert_eq!(load(&shuffled), Ok(expected.clone()));
    }

    let is_leaf =
        |entry: &Entry<'_>| matches!(entry, Entry::Part { number, .. } if *number >= 1 << 31);
    let leaf = entries.iter().position(is_leaf).unwrap();
    assert!(leaf > 2 && entries.len() > leaf + 2);
    let refused = |entries: &[Entry<'_>], what: &str| {
        assert_eq!(load(entries), Err(LoadError::Inconsistent), "{what}");
    };
    for at in [1, leaf] {
        let mut some = entries.clone();
        let part = some.remove(at);
        refused(&some, "a part is missing");
        some.extend([part, part]);
        refused(&some, "a part too many");
        some.remove(leaf);
        refused(&some, "the same part twice");
    }
    // Changes of the elements of one part.
    let change = |at: usize, change: &dyn Fn(&mut Vec<u8>)| {
        let Entry::Part {
            number, elements, ..
        } = entries[at]
        else {
            panic!("{:?}", entries[at]);
        };
        let mut elements = elements.to_vec();
        change(&mut elements);
        let mut changed = entries.clone();
        let elements = &elements[..];
        changed[at] = Entry::Part {
            kind: Kind::SortedSet,
            key: b"z",
            number,
            elements,
        };
        load(&changed)
    };
    // The last byte of an entry is that of its score, an integer of a byte.
    let score = |elements: &mut Vec<u8>| *elements.last_mut().unwrap() ^= 64;
    let member = |elements: &mut Vec<u8>| elements[1] = b'M';
    let order = |elements: &mut Vec<u8>| {
        let first = elements[0] as usize + 3;
        elements.rotate_left(first);
    };
    for at in [1, leaf] {
        let same: &dyn Fn(&mut Vec<u8>) = &|_| {};
        assert_eq!(change(at, same), Ok(expected.clone()));
        assert_eq!(change(at, &score), Err(LoadError::Inconsistent), "{at}");
        assert_eq!(change(at, &member), Err(LoadError::Inconsistent), "{at}");
        assert_eq!(change(at, &Vec::clear), Err(LoadError::Inconsistent));
    }
    assert_eq!(change(leaf, &order), Err(LoadError::Inconsistent));
    // The entries of the hash have no order.
    assert_eq!(change(1, &order), Ok(expected));
}

/// Of a sorted set the members are stored twice. What is kept outside the log
/// is small next to that.
#[test]
#[cfg_attr(miri, ignore = "many members")]
fn the_order_takes_little_outside_the_log() {
    let mut engine = Engine::new();
    let n = 200_000u64;
    for i in 0..n {
        let score = (i.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 40) as f64;
        add(&mut engine, b"z", &format!("member:{i:08}"), score);
        if i % 64 == 0 {
            engine.clean(1 << 16, 0);
        }
    }
    let (log, outside) = (
        engine.log_stats().live_bytes,
        engine.memory_usage().collections,
    );
    assert!(outside < log / 12, "{outside} bytes next to {log}");
}

/// Who watches a large sorted set learns of every change of it, and of no
/// write that leaves it as it was, with a snapshot and without.
#[test]
fn every_change_of_a_large_sorted_set_is_noted() {
    let names: Vec<String> = (0..300).map(|i| format!("m{i}")).collect();
    let scored = |range: std::ops::Range<usize>, by: f64| -> Vec<(&[u8], f64)> {
        let score = |i: usize| (i * 37 % 300) as f64 + by;
        range.map(|i| (names[i].as_bytes(), score(i))).collect()
    };
    let any = SortedAddRule::default();
    let only_new = SortedAddRule {
        only_new: true,
        ..any
    };
    for snapshot in [false, true] {
        let mut engine = engine_with(TINY, SMALL);
        engine
            .sorted_add(b"z", &scored(0..40, 0.0), any, 0)
            .unwrap();
        engine.watch(b"z");
        if snapshot {
            engine.snapshot_begin(0);
        }
        let writes = [
            (
                "a score that leaves the place",
                true,
                scored(3..4, 0.5),
                any,
            ),
            ("one that moves the member", true, scored(3..4, 250.0), any),
            ("the score it has", false, scored(3..4, 250.0), any),
            (
                "a member that is there, if new",
                false,
                scored(3..4, 9.0),
                only_new,
            ),
            ("a new member", true, scored(40..41, 0.0), only_new),
            ("many scores", true, scored(0..30, 7.0), any),
            ("the same again", false, scored(0..30, 7.0), any),
            (
                "so many that the chunks get more",
                true,
                scored(0..300, 1.0),
                any,
            ),
            ("the same again", false, scored(0..300, 1.0), any),
            ("nothing", false, vec![], any),
        ];
        for (what, changes, members, rule) in writes {
            let before = engine.watched_number(b"z", 0);
            engine.sorted_add(b"z", &members, rule, 0).unwrap();
            let changed = engine.watched_number(b"z", 0) != before;
            assert_eq!(changed, changes, "{what}");
        }
        // Until the leaves are fewer, the set is packed, and gone.
        let parts = [1, 30, 250, 290, 299, 300];
        for (from, to) in std::iter::once(0).chain(parts).zip(parts) {
            let members: Vec<&[u8]> = names[from..to].iter().map(|name| name.as_bytes()).collect();
            for changes in [true, false] {
                let before = engine.watched_number(b"z", 0);
                let removed = engine.sorted_remove(b"z", &members, 0).unwrap();
                assert_eq!(removed, if changes { to - from } else { 0 });
                let changed = engine.watched_number(b"z", 0) != before;
                assert_eq!(changed, changes, "{from} to {to} are removed");
            }
            engine.check_invariants();
        }
        assert_eq!(engine.len(), 0);
        if snapshot {
            engine.snapshot_end();
        }
    }
}
