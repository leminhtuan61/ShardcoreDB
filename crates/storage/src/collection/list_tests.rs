//! Tests of lists beyond those against the model, which are in
//! [`tests`](super::tests).

use super::element;
use super::hash::chunk_item;
use super::table::Limits;
use super::tests::{
    SMALL, TINY, assert_holds, elements, engine as engine_with, pop, range, text, write,
};
use super::{
    CollectionError, CollectionStore, End, KeyType, Kind, ListStore, LoadError, SetStore, WrongType,
};
use crate::engine::{Config, Engine};
use crate::snapshot;
use crate::snapshot_tests::Rng;
use crate::{HashMapStore, SetOptions, ShardStore, SnapshotProgress, StoreError};

const ENDS: [End; 2] = [End::Front, End::Back];

fn push(store: &mut impl ListStore, key: &[u8], end: End, element: &[u8]) -> usize {
    store.list_push(key, end, &[element], 0).unwrap()
}

/// For each chunk of a list the length of its value and that of the
/// elements in it.
fn shape(engine: &mut Engine, key: &[u8]) -> Vec<(usize, usize)> {
    let id = engine.split_hash_id(key, 0).expect("the list is packed");
    let list = engine.collections.get(id);
    (0..list.len())
        .map(|at| {
            let (_, item) = chunk_item(&engine.log, &engine.collections, id, list.number(at));
            let elements = element::in_chunk(item.value(), Kind::List);
            (item.value().len(), elements.len())
        })
        .collect()
}

#[test]
fn a_list_changes_its_form_at_the_limits() {
    for end in ENDS {
        let mut engine = Engine::new();
        // 64 elements are packed, one more is not.
        for i in 0..64 {
            let element = format!("{i}");
            assert_eq!(push(&mut engine, b"l", end, element.as_bytes()), i + 1);
        }
        assert_eq!(engine.split_hash_id(b"l", 0), None);
        assert_eq!(engine.key_type(b"l", 0), Some(KeyType::List));
        assert_eq!(push(&mut engine, b"l", end, b"64"), 65);
        assert!(engine.split_hash_id(b"l", 0).is_some());
        assert_eq!(engine.key_type(b"l", 0), Some(KeyType::List));
        engine.check_invariants();
        // Back at half as many.
        assert_eq!(pop(&mut engine, b"l", end, 32, 0).unwrap().len(), 32);
        assert!(engine.split_hash_id(b"l", 0).is_some());
        assert_eq!(pop(&mut engine, b"l", end, 1, 0), Ok(vec![b"32".to_vec()]));
        assert_eq!(engine.split_hash_id(b"l", 0), None);
        let size = engine.list_size(b"l", 0).unwrap();
        assert_eq!((size.elements, size.bytes), (32, 10 + 2 * 22));
        engine.check_invariants();

        // By size: 1024 bytes, tags and lengths included.
        for (key, second, split) in [(&b"t"[..], 509, false), (b"u", 510, true)] {
            push(&mut engine, key, end, &[b'a'; 509]);
            push(&mut engine, key, end, &vec![b'b'; second]);
            assert_eq!(engine.split_hash_id(key, 0).is_some(), split);
        }
        // A single element stays packed whatever its size, and a list comes
        // back to one without copying a long one.
        push(&mut engine, b"v", end, &[b'm'; 100_000]);
        assert_eq!(engine.split_hash_id(b"v", 0), None);
        push(&mut engine, b"v", end, b"short");
        assert!(engine.split_hash_id(b"v", 0).is_some());
        engine.check_invariants();
        let popped = pop(&mut engine, b"v", end, 1, 0);
        assert_eq!(popped, Ok(vec![b"short".to_vec()]));
        assert!(engine.split_hash_id(b"v", 0).is_some());
        engine.check_invariants();
        assert_eq!(push(&mut engine, b"v", end, b"short"), 2);
        engine.check_invariants();
        // The last element takes the key with it.
        assert_eq!(pop(&mut engine, b"v", end, 9, 0).unwrap().len(), 2);
        assert_eq!(engine.key_type(b"v", 0), None);
        assert_eq!(pop(&mut engine, b"v", end, 1, 0), Ok(vec![]));
        engine.check_invariants();
    }
}

/// What bounds a chunk: 512 bytes of elements, whatever their number, or one
/// element that is longer. No more than an eighth of it is unused, but at
/// the ends.
#[test]
fn chunks_are_bounded_and_full() {
    // Enough for some chunks between the two at the ends.
    let (n, bytes) = if cfg!(miri) { (70, 1_700) } else { (20_000, 0) };
    let limit = Limits::default().chunk_bytes;
    // Of equal length, of lengths up to a fifth of a chunk, and of any.
    for (lengths, most_unused) in [
        (1..2, 1),
        (9..10, 2),
        (300..301, 1),
        (0..100, 7),
        (0..2_000, 7),
    ] {
        for end in ENDS {
            if cfg!(miri) && (end == End::Front) != (lengths.start == 0) {
                continue;
            }
            let mut rng = Rng(lengths.end);
            let mut engine = Engine::new();
            let (mut pushed, mut sum) = (0, 0);
            while pushed < n || sum < bytes {
                let len = lengths.start + rng.below(lengths.end - lengths.start);
                push(&mut engine, b"l", end, &vec![b'e'; len as usize]);
                (pushed, sum) = (pushed + 1, sum + len + 1);
            }
            engine.check_invariants();
            let mut chunks = shape(&mut engine, b"l");
            if end == End::Front {
                chunks.reverse();
            }
            let (_, inner) = chunks.split_last().unwrap();
            assert!(inner.len() > 1);
            let (mut all, mut used) = (0, 0);
            for &(len, elements) in inner {
                // (A tag and two bytes of length, for the longest.)
                assert!(elements <= limit || elements > limit && len == elements);
                assert!(len <= limit.max(2_003));
                assert!(len - elements <= (len / 8).max(16), "{elements} of {len}");
                all += len;
                used += elements;
            }
            // On average, which a few chunks say nothing about.
            let unused = 100 * (all - used) / all;
            assert!(
                cfg!(miri) || unused <= most_unused,
                "{lengths:?}: {unused} % unused"
            );
            // Two that follow each other would not fit into one.
            assert!(inner.windows(2).all(|two| two[0].1 + two[1].1 > limit / 2));
        }
    }
}

/// Pushes and pops at an end write into the chunk there: no garbage until
/// it is full or empty.
#[test]
fn a_push_or_a_pop_leaves_no_garbage() {
    for end in ENDS {
        let mut engine = Engine::new();
        for i in 0..200 {
            push(&mut engine, b"l", end, format!("element:{i:03}").as_bytes());
        }
        // 42 elements of 12 bytes to a chunk: the one at the end has 32.
        let before = engine.log_stats();
        for _ in 0..50 {
            for i in 0..10 {
                push(&mut engine, b"l", end, format!("another:{i:03}").as_bytes());
            }
            for i in (0..10).rev() {
                let expected = format!("another:{i:03}").into_bytes();
                assert_eq!(pop(&mut engine, b"l", end, 1, 0), Ok(vec![expected]));
            }
        }
        let after = engine.log_stats();
        assert_eq!(after.dead_bytes, before.dead_bytes);
        assert_eq!(after.live_bytes, before.live_bytes);

        // As a queue: a chunk is dead once all of it has been read, and
        // nothing else is.
        let other = if end == End::Front {
            End::Back
        } else {
            End::Front
        };
        let n = if cfg!(miri) { 100 } else { 10_000 };
        for i in 0..n {
            push(&mut engine, b"l", end, format!("element:{i:03}").as_bytes());
            assert_eq!(pop(&mut engine, b"l", other, 1, 0).unwrap().len(), 1);
        }
        let dead = engine.log_stats().dead_bytes - before.dead_bytes;
        assert!(dead <= n * 14, "{dead} bytes of garbage");
        engine.check_invariants();
    }
}

/// Every element is found by its number, and every range, however the list
/// has grown.
#[test]
fn elements_are_found_by_their_number() {
    let n = if cfg!(miri) { 120 } else { 3_000 };
    let mut rng = Rng(7);
    let mut engine = Engine::new();
    let mut model = HashMapStore::new();
    for i in 0..n {
        let end = ENDS[rng.below(2) as usize];
        let element = match rng.below(30) {
            0 => vec![b'x'; 700],
            1..10 => i.to_string().into_bytes(),
            _ => format!("element {i}").into_bytes(),
        };
        push(&mut engine, b"l", end, &element);
        push(&mut model, b"l", end, &element);
    }
    let all = elements(&mut model, b"l", 0).unwrap();
    assert_eq!(elements(&mut engine, b"l", 0).as_ref(), Ok(&all));
    for (at, element) in all.iter().enumerate() {
        let found = range(&mut engine, b"l", at, 1, 0).unwrap();
        assert_eq!(found, std::slice::from_ref(element), "{at}");
    }
    for _ in 0..if cfg!(miri) { 10 } else { 500 } {
        let (from, count) = (rng.below(n + 5) as usize, rng.below(200) as usize);
        let found = range(&mut engine, b"l", from, count, 0);
        assert_eq!(found, range(&mut model, b"l", from, count, 0));
    }
    // A reader stops when it is told to.
    for from in [0, 90] {
        let mut read = Vec::new();
        let visit = &mut |element: super::Element<'_>| {
            read.push(text(element));
            if read.len() == 7 {
                std::ops::ControlFlow::Break(())
            } else {
                std::ops::ControlFlow::Continue(())
            }
        };
        engine.list_range(b"l", from, usize::MAX, 0, visit).unwrap();
        assert_eq!(read, all[from..from + 7]);
    }
}

#[test]
fn many_elements_at_once() {
    let n = if cfg!(miri) { 200 } else { 50_000 };
    let values: Vec<Vec<u8>> = (0..n).map(|i| format!("e{i}").into_bytes()).collect();
    let values: Vec<&[u8]> = values.iter().map(|value| &value[..]).collect();
    for end in ENDS {
        let mut engine = Engine::new();
        let mut model = HashMapStore::new();
        for (key, before) in [(&b"new"[..], 0), (b"packed", 5), (b"split", 90)] {
            for part in [&values[..before], &values[..]] {
                let len = engine.list_push(key, end, part, 0);
                assert_eq!(len, model.list_push(key, end, part, 0));
            }
            assert_eq!(engine.list_size(key, 0), model.list_size(key, 0));
            let chunks = shape(&mut engine, key);
            let bytes: usize = chunks.iter().map(|chunk| chunk.1).sum();
            assert!(chunks.len() <= bytes / 480 + 2);
        }
        engine.check_invariants();
        assert_holds(&mut engine, &model.contents(0), 0, "pushed");
        // All but ten of them at once from the other end, and all.
        let other = if end == End::Front {
            End::Back
        } else {
            End::Front
        };
        for (key, count) in [(&b"new"[..], n - 10), (b"packed", n + 5), (b"split", 2 * n)] {
            let popped = pop(&mut engine, key, other, count, 0);
            assert_eq!(popped, pop(&mut model, key, other, count, 0));
        }
        engine.check_invariants();
        assert_eq!(engine.len(), 1);
        assert_eq!(engine.split_hash_id(b"new", 0), None);
        assert_holds(&mut engine, &model.contents(0), 0, "popped");
    }
}

/// A command that does not fit is refused before anything of it is stored,
/// and it leaves no garbage; and with no memory left at all elements can
/// still be taken, until there are none.
#[test]
fn a_refused_push_changes_nothing_and_a_pop_needs_no_memory() {
    let config = Config {
        max_segments: if cfg!(miri) { 5 } else { 8 },
        ..TINY
    };
    let value = [b'v'; 40];
    let too_many = vec![&value[..]; if cfg!(miri) { 450 } else { 900 }];
    // Many elements, few, and none.
    for before in [60usize, 5, 0] {
        for end in ENDS {
            if cfg!(miri) && (before == 0 || (before == 5) != (end == End::Front)) {
                continue;
            }
            let mut engine = engine_with(config, SMALL);
            let mut model = HashMapStore::new();
            for i in 0..before {
                push(&mut engine, b"l", end, format!("e{i}").as_bytes());
                push(&mut model, b"l", end, format!("e{i}").as_bytes());
            }
            engine.clean_to_quiescence(1_000, 0);
            let live = engine.log_stats().live_bytes;
            for _ in 0..if cfg!(miri) { 1 } else { 3 } {
                let answer = write(&mut engine, 0, |engine| {
                    engine.list_push(b"l", end, &too_many, 0)
                });
                assert_eq!(answer, Err(StoreError::OutOfMemory.into()));
                assert_holds(&mut engine, &model.contents(0), 0, "refused");
                engine.check_invariants();
            }
            engine.clean_to_quiescence(1_000, 0);
            assert_eq!(engine.log_stats().live_bytes, live);
            // Less than that still fits.
            let some = &too_many[..if cfg!(miri) { 40 } else { 100 }];
            let answer = write(&mut engine, 0, |engine| {
                engine.list_push(b"l", end, some, 0)
            });
            assert_eq!(answer, Ok(before + some.len()));
            model.list_push(b"l", end, some, 0).unwrap();

            let mut next = 0u32;
            while write(&mut engine, 0, |engine| {
                Ok(engine.set(&next.to_le_bytes(), b"filler", SetOptions::new(), 0)?)
            })
            .is_ok()
            {
                next += 1;
            }
            let mut rng = Rng(before as u64);
            while engine.key_type(b"l", 0).is_some() {
                let (end, count) = (ENDS[rng.below(2) as usize], 1 + rng.below(3) as usize);
                let popped = pop(&mut engine, b"l", end, count, 0);
                assert_eq!(popped, pop(&mut model, b"l", end, count, 0));
                if !cfg!(miri) || rng.below(10) == 0 {
                    engine.check_invariants();
                }
            }
            assert_eq!(model.list_size(b"l", 0).unwrap().elements, 0);
        }
    }
}

#[test]
fn a_list_and_the_other_types_refuse_each_other() {
    let mut engine = Engine::new();
    engine.set(b"s", b"v", SetOptions::new(), 0).unwrap();
    for range in [0..3, 3..300] {
        let count = range.end;
        for i in range {
            let name = format!("{i}");
            let pair = (name.as_bytes(), &b"v"[..]);
            engine.hash_set(b"h", &[pair], false, 0).unwrap();
            push(&mut engine, b"l", End::Back, name.as_bytes());
        }
        let wrong = Err(CollectionError::WrongType);
        for key in [&b"s"[..], b"h"] {
            assert_eq!(engine.list_push(key, End::Back, &[b"1"], 0), wrong);
            assert_eq!(engine.list_push(key, End::Back, &[], 0), wrong);
            assert_eq!(pop(&mut engine, key, End::Front, 1, 0), Err(WrongType));
            assert_eq!(engine.list_size(key, 0), Err(WrongType));
            assert_eq!(elements(&mut engine, key, 0), Err(WrongType));
            assert_eq!(engine.list_push_need(key, End::Back, &[b"1"], 0), 0);
        }
        assert_eq!(engine.hash_set(b"l", &[(b"1", b"v")], false, 0), wrong);
        assert_eq!(engine.set_add(b"l", &[b"1"], 0), wrong);
        assert_eq!(engine.hash_del(b"l", &[b"1"], 0), Err(WrongType));
        assert_eq!(engine.set_has(b"l", b"1", 0), Err(WrongType));
        assert_eq!(engine.get_string(b"l", 0), Err(WrongType));
        assert_eq!(engine.list_size(b"l", 0).unwrap().elements, count);
    }
    engine.check_invariants();
}

/// The parts of a list in any order make the same list; one that is
/// missing, there twice, or not one of them is an error.
#[test]
fn a_list_is_loaded_from_all_its_parts() {
    let n = if cfg!(miri) { 130 } else { 1_000 };
    let mut engine = Engine::new();
    for i in 0..n {
        let end = ENDS[i % 2];
        push(&mut engine, b"l", end, format!("element:{i}").as_bytes());
    }
    let expected = elements(&mut engine, b"l", 0);
    engine.snapshot_begin(0);
    while engine.snapshot_step(64) != SnapshotProgress::Complete {}
    let mut stream = Vec::new();
    engine.snapshot_swap_buffer(&mut stream);
    let entries: Vec<_> = snapshot::entries(&stream).map(Result::unwrap).collect();
    assert!(entries.len() > 3);

    let load = |entries: &[snapshot::Entry<'_>]| {
        let mut engine = Engine::new();
        for entry in entries {
            engine.load(*entry, 0)?;
        }
        engine.load_end()?;
        engine.check_invariants();
        // It goes on from there.
        let list = elements(&mut engine, b"l", 0);
        for end in ENDS {
            if engine.key_type(b"l", 0).is_some() {
                push(&mut engine, b"l", end, b"more");
                assert_eq!(pop(&mut engine, b"l", end, 1, 0).unwrap(), [b"more"]);
            }
        }
        engine.check_invariants();
        Ok(list)
    };
    assert_eq!(load(&entries), Ok(expected.clone()));
    let mut rng = Rng(3);
    for _ in 0..5 {
        let mut shuffled = entries.clone();
        for at in (2..shuffled.len()).rev() {
            shuffled.swap(at, 1 + rng.below(at as u64) as usize);
        }
        assert_eq!(load(&shuffled), Ok(expected.clone()));
    }
    for at in 1..entries.len() {
        let mut some = entries.clone();
        let part = some.remove(at);
        assert_eq!(load(&some), Err(LoadError::Inconsistent));
        some.extend([part, part]);
        assert_eq!(load(&some), Err(LoadError::Inconsistent));
    }
    let snapshot::Entry::Split {
        entries: count,
        parts,
        ..
    } = entries[0]
    else {
        panic!("the record of the key comes first");
    };
    assert_eq!((count, parts), (n as u64, entries.len() as u64 - 1));
    let with = |count: u64, parts: u64, field_key: [u8; 16]| {
        let mut entries = entries.clone();
        entries[0] = snapshot::Entry::Split {
            kind: Kind::List,
            key: b"l",
            entries: count,
            parts,
            field_key,
            deadline_ms: None,
        };
        load(&entries)
    };
    let none = [0; 16];
    assert_eq!(with(count, parts, none), Ok(expected));
    assert_eq!(with(count + 1, parts, none), Err(LoadError::Inconsistent));
    assert_eq!(with(count, parts + 1, none), Err(LoadError::Inconsistent));
    assert_eq!(with(count, parts - 1, none), Err(LoadError::Inconsistent));
    for parts in [0, (1 << 32) + 1, u64::MAX] {
        assert_eq!(with(count, parts, none), Err(LoadError::Inconsistent));
    }
    assert_eq!(with(count, parts, [1; 16]), Err(LoadError::Inconsistent));
    // A part without elements, which no list has.
    let mut empty = entries.clone();
    empty[0] = snapshot::Entry::Split {
        kind: Kind::List,
        key: b"l",
        entries: count,
        parts: parts + 1,
        field_key: none,
        deadline_ms: None,
    };
    empty.push(snapshot::Entry::Part {
        kind: Kind::List,
        key: b"l",
        number: parts as u32,
        elements: b"",
    });
    assert_eq!(load(&empty), Err(LoadError::Inconsistent));
    // Without the record of the key, as if it had expired: nothing.
    assert_eq!(load(&entries[1..]), Ok(Ok(vec![])));
}

/// The record of a list and the table of its chunks are small next to the
/// chunks.
#[test]
#[cfg_attr(miri, ignore = "many elements")]
fn the_table_of_a_list_is_small() {
    let mut engine = Engine::new();
    for i in 0..100_000 {
        let element = format!("element-{i}");
        push(&mut engine, b"l", End::Back, element.as_bytes());
    }
    let outside = engine.memory_usage().collections;
    let id = engine.split_hash_id(b"l", 0).unwrap();
    let stored = engine.collections.get(id).stored;
    assert!(outside * 28 < stored, "{outside} bytes next to {stored}");
}

/// Who watches a large list learns of each change, in place, with a chunk more
/// or fewer, and when it is packed and gone, and of nothing else.
#[test]
fn every_change_of_a_large_list_is_noted() {
    for (end, snapshot) in ENDS.into_iter().zip([false, true]) {
        let mut engine = engine_with(TINY, SMALL);
        let names: Vec<String> = (0..60).map(|i| format!("element{i}")).collect();
        let names: Vec<&[u8]> = names.iter().map(|name| name.as_bytes()).collect();
        engine.list_push(b"l", end, &names, 0).unwrap();
        engine.watch(b"l");
        if snapshot {
            engine.snapshot_begin(0);
        }
        let mut number = engine.watched_number(b"l", 0);
        let mut changed = |engine: &mut Engine| {
            let before = std::mem::replace(&mut number, engine.watched_number(b"l", 0));
            number != before
        };
        // Into the room of the chunk at the end, and into new ones.
        for _ in 0..30 {
            push(&mut engine, b"l", end, b"more");
            assert!(changed(&mut engine));
        }
        engine.list_push(b"l", end, &names, 0).unwrap();
        assert!(changed(&mut engine));
        assert_eq!(range(&mut engine, b"l", 0, 200, 0).unwrap().len(), 150);
        assert_eq!(engine.list_push(b"l", end, &[], 0), Ok(150));
        assert_eq!(pop(&mut engine, b"l", end, 0, 0), Ok(vec![]));
        assert!(!changed(&mut engine));
        for count in std::iter::repeat_n(1, 40).chain([70, 30, 9, 1]) {
            assert!(engine.key_type(b"l", 0).is_some());
            pop(&mut engine, b"l", end, count, 0).unwrap();
            assert!(changed(&mut engine), "{count}");
        }
        assert_eq!(engine.len(), 0);
        if snapshot {
            engine.snapshot_end();
        }
    }
}
