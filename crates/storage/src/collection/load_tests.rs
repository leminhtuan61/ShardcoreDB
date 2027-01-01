//! Tests of loading: what it takes of the memory, and what it refuses.

use super::tests::{SMALL, TINY, all, elements, engine, members, sorted};
use super::*;
use crate::engine::{Config, Engine};
use crate::snapshot::{self, Entry, RecordError};
use crate::{EvictionPolicy, LoadError, SetOptions, SnapshotProgress, StoreError};

/// The stream of a whole snapshot.
fn taken(engine: &mut Engine) -> Vec<u8> {
    engine.snapshot_begin(0);
    while engine.snapshot_step(1 << 10) != SnapshotProgress::Complete {}
    let mut stream = Vec::new();
    engine.snapshot_swap_buffer(&mut stream);
    engine.snapshot_end();
    stream
}

/// Runs a write as the server does, which cleans while that makes room.
/// Returns whether it was carried out, and how often it was tried.
fn write<T>(
    engine: &mut Engine,
    mut write: impl FnMut(&mut Engine) -> Result<T, CollectionError>,
) -> (bool, usize) {
    for tries in 1.. {
        match write(engine) {
            Ok(_) => return (true, tries),
            Err(error) => assert_eq!(error, StoreError::OutOfMemory.into()),
        }
        let mut made = false;
        loop {
            if !engine.room_pending(0) {
                if made {
                    break;
                }
                return (false, tries);
            }
            let step = engine.log.segment_size() / 4;
            made |= engine.clean(step, 0).made_room();
            if made && engine.refused_fits() {
                break;
            }
        }
    }
    unreachable!()
}

/// Adds entry `i` to the collection `key` holds, which is of this kind.
fn add(engine: &mut Engine, kind: Kind, key: &[u8], i: usize) -> bool {
    add_wide(engine, kind, key, i, 8)
}

/// The same with a field whose number has `width` digits.
fn add_wide(engine: &mut Engine, kind: Kind, key: &[u8], i: usize, width: usize) -> bool {
    let (field, value) = (format!("field{i:0width$}"), format!("value-{i:08}"));
    let stored = write(engine, |engine| match kind {
        Kind::Hash => engine.hash_set(key, &[(field.as_bytes(), value.as_bytes())], false, 0),
        Kind::Set => engine.set_add(key, &[field.as_bytes()], 0),
        Kind::List => engine.list_push(key, End::Back, &[field.as_bytes()], 0),
        Kind::SortedSet => {
            // Not in order.
            let score = (i * 7919 % 10_007) as f64 / 4.0;
            let members = [(field.as_bytes(), score)];
            let added = engine.sorted_add(key, &members, SortedAddRule::default(), 0);
            added.map(|added| added.added)
        }
    });
    if i.is_multiple_of(16) {
        engine.clean(64 * 1024, 0);
    }
    stored.0
}

/// How many digits make a field as long as it is best for a test that fills
/// memory: under Miri few long ones do that, as what a test costs there is
/// their number.
const WIDTH: usize = if cfg!(miri) { 90 } else { 8 };

const KINDS: [Kind; 4] = [Kind::Hash, Kind::Set, Kind::List, Kind::SortedSet];

/// Those that a test fills memory with: under Miri not the hashes and the
/// sets, as sorted sets have their code and more.
const FILLING: &[Kind] = if cfg!(miri) {
    &[Kind::List, Kind::SortedSet]
} else {
    &KINDS
};

/// What a shard with a memory limit holds it can load again under the same
/// limit, whatever share of it a single collection takes. With a policy no
/// key has to go for it.
#[test]
fn a_snapshot_loads_under_the_limit_it_was_taken_under() {
    // Of the limit in percent: the strings, and all; 100 is until nothing
    // more goes in.
    let mixes = [(0, 60), (0, 100), (20, 75), (50, 90)];
    let segments = if cfg!(miri) { 5 } else { 40 };
    let tiny = Config {
        max_segments: segments,
        ..TINY
    };
    let limit = segments * TINY.segment_size;
    let (mixes, policies) = match cfg!(miri) {
        true => (&mixes[2..3], &[EvictionPolicy::AllKeysClock][..]),
        false => (
            &mixes[..],
            &[EvictionPolicy::NoEviction, EvictionPolicy::AllKeysClock][..],
        ),
    };
    for &kind in FILLING {
        for &(strings, share) in mixes {
            let context = format!("{kind:?}, {strings} and {share} percent");
            let mut source = engine(tiny, SMALL);
            let mut keys = 0u32;
            while source.log_stats().live_bytes < limit * strings / 100 {
                let value = [7; 60];
                source
                    .set(&keys.to_le_bytes(), &value, SetOptions::new(), 0)
                    .unwrap();
                keys += 1;
            }
            let mut i = 0;
            while source.log_stats().live_bytes < limit * share / 100 {
                if !add_wide(&mut source, kind, b"h", i, WIDTH) {
                    break;
                }
                i += 1;
            }
            assert!(source.split_hash_id(b"h", 0).is_some(), "{context}");
            let stream = taken(&mut source);
            for &policy in policies {
                let mut loaded = engine(tiny, SMALL);
                loaded.set_eviction(policy);
                load(&mut loaded, &stream).unwrap_or_else(|error| {
                    panic!("{context}, {policy:?}: {error:?}");
                });
                loaded.check_invariants();
                assert_eq!(loaded.len(), source.len(), "{context}, {policy:?}");
                assert_eq!(loaded.eviction_stats().evicted_keys, 0, "{context}");
                match kind {
                    Kind::Hash => assert_eq!(all(&mut loaded, b"h", 0), all(&mut source, b"h", 0)),
                    Kind::Set => {
                        assert_eq!(members(&mut loaded, b"h", 0), members(&mut source, b"h", 0));
                    }
                    Kind::List => assert_eq!(
                        elements(&mut loaded, b"h", 0),
                        elements(&mut source, b"h", 0)
                    ),
                    Kind::SortedSet => {
                        let all = (0, usize::MAX);
                        assert_eq!(
                            sorted(&mut loaded, b"h", all, false, 0),
                            sorted(&mut source, b"h", all, false, 0)
                        );
                    }
                }
            }
        }
    }
}

/// The same with the sizes of a server.
#[test]
#[cfg_attr(miri, ignore = "many fields")]
fn a_snapshot_of_a_large_hash_loads_under_its_limit() {
    for percent in [60, 100] {
        let limit = 8 << 20;
        let mut source = Engine::with_memory_limit(limit);
        let mut i = 0;
        while source.log_stats().live_bytes < limit * percent / 100
            && add(&mut source, Kind::Hash, b"h", i)
        {
            i += 1;
        }
        let stream = taken(&mut source);
        let mut loaded = Engine::with_memory_limit(limit);
        assert_eq!(load(&mut loaded, &stream), Ok(()), "{percent} percent");
        assert_eq!(loaded.hash_size(b"h", 0), source.hash_size(b"h", 0));
    }
}

/// Every chunk is written once: loading leaves no garbage, and takes what
/// the collection took before.
#[test]
fn loading_takes_no_more_than_what_is_loaded() {
    let n = if cfg!(miri) { 300 } else { 100_000 };
    for kind in KINDS {
        let mut source = Engine::new();
        for i in 0..n {
            assert!(add(&mut source, kind, b"h", i));
        }
        let stream = taken(&mut source);
        let mut loaded = Engine::new();
        let mut peak = 0;
        for entry in snapshot::entries(&stream) {
            loaded.load(entry.unwrap(), 0).unwrap();
            peak = peak.max(loaded.memory_usage().collections);
        }
        loaded.load_end().unwrap();
        loaded.check_invariants();
        let (before, after) = (source.log_stats(), loaded.log_stats());
        assert!(after.live_bytes <= before.live_bytes);
        assert_eq!(after.dead_bytes - after.dead_tail_bytes, 0);
        // Outside the log a little more than in the end.
        let outside = loaded.memory_usage().collections;
        assert!(
            peak <= 6 * outside,
            "{peak} bytes, and {outside} in the end"
        );
        assert!(peak < 1_000 + after.live_bytes / 10);
    }
}

/// Loads a stream that is read without an error.
fn load(engine: &mut Engine, stream: &[u8]) -> Result<(), LoadError> {
    for entry in snapshot::entries(stream) {
        engine.load(entry.unwrap(), 0)?;
    }
    engine.load_end()
}

fn load_entries(entries: &[Entry<'_>]) -> Result<Engine, LoadError> {
    let mut engine = Engine::new();
    for &entry in entries {
        engine.load(entry, 0)?;
    }
    engine.load_end()?;
    engine.check_invariants();
    Ok(engine)
}

/// A record that claims to begin a large collection takes no memory for
/// what it claims.
#[test]
fn a_claim_takes_no_memory() {
    let mut engine = Engine::new();
    for i in 0..100u32 {
        let claim = Entry::Split {
            kind: Kind::Hash,
            key: &i.to_le_bytes(),
            entries: u64::MAX,
            parts: 1 << 32,
            field_key: [1; 16],
            deadline_ms: None,
        };
        engine.load(claim, 0).unwrap();
    }
    assert!(engine.memory_usage().collections < 100 * 400);
    assert_eq!(engine.load_end(), Err(LoadError::Inconsistent));
}

/// A file says where each field of a large collection is, and that it has as
/// many as it has. None of it is taken on trust.
#[test]
fn what_a_file_says_about_a_collection_is_checked() {
    let mut source = Engine::new();
    for i in 0..300 {
        assert!(add(&mut source, Kind::Hash, b"h", i));
    }
    let stream = taken(&mut source);
    let entries: Vec<Entry<'_>> = snapshot::entries(&stream).map(Result::unwrap).collect();
    let mut loaded = load_entries(&entries).unwrap();
    assert_eq!(all(&mut loaded, b"h", 0), all(&mut source, b"h", 0));
    let refused = |entries: &[Entry<'_>], what: &str| {
        let result = load_entries(entries).map(|_| ());
        assert_eq!(result, Err(LoadError::Inconsistent), "{what}");
    };

    let head = entries[0];
    let Entry::Split {
        kind,
        key,
        entries: fields,
        parts,
        field_key,
        deadline_ms,
    } = head
    else {
        panic!("{head:?}");
    };
    assert_eq!((fields, parts), (300, entries.len() as u64 - 1));
    let with_head = |fields, parts, field_key| {
        let mut changed = entries.clone();
        changed[0] = Entry::Split {
            kind,
            key,
            entries: fields,
            parts,
            field_key,
            deadline_ms,
        };
        changed
    };
    refused(&with_head(299, parts, field_key), "too many fields");
    refused(&with_head(301, parts, field_key), "a field is missing");
    refused(&with_head(300, parts + 1, field_key), "a part is missing");
    refused(&with_head(300, parts - 1, field_key), "too many parts");
    refused(&with_head(300, parts, [5; 16]), "another hash");
    for (fields, parts) in [(0, 2), (1, 0), (1, 1), (1, (1 << 32) + 1)] {
        refused(&with_head(fields, parts, field_key)[..1], "no such hash");
    }

    let mut twice = entries.clone();
    twice.push(entries[1]);
    refused(&twice, "a part too many");
    let mut twice = entries.clone();
    twice[2] = entries[1];
    refused(&twice, "the same part twice");
    let part = |at: usize| match entries[at] {
        Entry::Part {
            number, elements, ..
        } => (number, elements),
        entry => panic!("{entry:?}"),
    };
    let with_part = |at: usize, number, elements| {
        let mut changed = entries.clone();
        changed[at] = Entry::Part {
            kind,
            key,
            number,
            elements,
        };
        changed
    };
    refused(&with_part(1, parts as u32, part(1).1), "no such part");
    refused(
        &with_part(1, part(1).0, part(2).1),
        "fields of another part",
    );
    // The same field again, in place of another: the count is right.
    let elements = part(1).1;
    let mut of_part = element::entries(elements, kind);
    let (first, second) = (of_part.next().unwrap(), of_part.next().unwrap());
    let mut doubled = elements[..first.end].to_vec();
    doubled.extend_from_slice(&elements[..first.end]);
    doubled.extend_from_slice(&elements[second.end..]);
    refused(&with_part(1, part(1).0, &doubled), "a field twice");

    // Parts of a key that holds something else, and of one that is not there.
    let string = Entry::String(snapshot::Record {
        key,
        value: b"v",
        deadline_ms: None,
    });
    refused(&[string, entries[1]], "a part of a string");
    assert_eq!(load_entries(&entries[1..]).unwrap().len(), 0);
}

#[test]
fn what_a_file_says_about_a_small_collection_is_checked() {
    let packed = |kind, elements| Entry::Packed {
        kind,
        key: b"k",
        elements,
        deadline_ms: None,
    };
    for (kind, elements, sound) in [
        (Kind::Hash, &b"\x01a\x01b\x01b\x01a"[..], true),
        (Kind::Hash, b"\x01a\x01b\x01a\x01c", false),
        (Kind::Set, b"\x01a\x01b", true),
        (Kind::Set, b"\x01a\x01b\x01a", false),
        // A number that is not written as one would not be found.
        (Kind::Set, b"\xE0\x07", true),
        (Kind::Set, b"\x017", false),
        (Kind::Set, b"\xE1\x07\x00", false),
        (Kind::Hash, b"\x01a\x017", false),
        (Kind::Hash, b"\x01a\xE0\x07", true),
        // A list may have an element twice.
        (Kind::List, b"\x01a\x01b\x01a", true),
        (Kind::List, b"\x01a\x017", false),
        (Kind::SortedSet, b"\x01a\xE0\x02\x01b\xE0\x01", true),
        (Kind::SortedSet, b"\x01a\xE0\x02\x01a\xE0\x01", false),
        (Kind::SortedSet, b"\x01a\xE1\x02\x00", false),
        (Kind::SortedSet, b"\x01a\xE8\0\0\0\0\0\0\xF8\x3F", true),
        // (This one is 1, which is an integer, and this no number.)
        (Kind::SortedSet, b"\x01a\xE8\0\0\0\0\0\0\xF0\x3F", false),
        (Kind::SortedSet, b"\x01a\xE8\0\0\0\0\0\0\xF8\x7F", false),
        // A short string with a long head.
        (Kind::Set, b"\xF0\x01\x00a", false),
    ] {
        let result = load_entries(&[packed(kind, elements)]);
        assert_eq!(result.is_ok(), sound, "{kind:?} {elements:?}");
    }
    // No elements at all: the reader refuses that.
    let mut empty = Vec::new();
    snapshot::encode_packed(&mut empty, Kind::Set, b"k", b"", None);
    let error = Some(Err(RecordError::BadElements));
    assert_eq!(snapshot::entries(&empty).next(), error);
}

/// A write that is refused leaves everything as it was, also one of so many
/// fields that the hash would get more chunks for them.
#[test]
fn a_refused_write_takes_no_memory() {
    let (segments, count) = if cfg!(miri) { (5, 300) } else { (12, 8_000) };
    let tiny = Config {
        max_segments: segments,
        ..TINY
    };
    for &kind in FILLING {
        let mut engine = engine(tiny, SMALL);
        for i in 0..40 {
            assert!(add(&mut engine, kind, b"h", i));
        }
        while engine.clean(usize::MAX, 0).pending {}
        let id = engine.split_hash_id(b"h", 0).unwrap();
        let held = |engine: &Engine| {
            let collection = engine.collections.get(id);
            (
                collection.len(),
                collection.stored,
                engine.log_stats().live_bytes,
                engine.memory_usage().collections,
            )
        };
        let before = held(&engine);
        let fields: Vec<String> = (0..count).map(|i| format!("more{i:0WIDTH$}")).collect();
        let pairs: Vec<(&[u8], &[u8])> = (fields.iter())
            .map(|field| (field.as_bytes(), &b"v"[..]))
            .collect();
        let names: Vec<&[u8]> = fields.iter().map(|field| field.as_bytes()).collect();
        let (stored, _) = write(&mut engine, |engine| match kind {
            Kind::Hash => engine.hash_set(b"h", &pairs, false, 0),
            Kind::Set => engine.set_add(b"h", &names, 0),
            Kind::List => engine.list_push(b"h", End::Front, &names, 0),
            Kind::SortedSet => {
                let members: Vec<(&[u8], f64)> = (names.iter().enumerate())
                    .map(|(at, name)| (*name, at as f64))
                    .collect();
                let added = engine.sorted_add(b"h", &members, SortedAddRule::default(), 0);
                added.map(|added| added.added)
            }
        });
        assert!(!stored);
        assert_eq!(held(&engine), before, "{kind:?}");
        engine.check_invariants();
    }
}

/// A large write where a large hash has just been deleted waits until there
/// is room for all of it, instead of being prepared for every segment.
#[test]
fn a_large_write_is_not_tried_for_every_segment() {
    let tiny = Config {
        max_segments: if cfg!(miri) { 12 } else { 200 },
        ..TINY
    };
    let mut engine = engine(tiny, SMALL);
    let count = tiny.max_segments * TINY.segment_size * 6 / 10 / (14 + WIDTH);
    let fields: Vec<String> = (0..count).map(|i| format!("{i:0WIDTH$}a")).collect();
    let pairs: Vec<(&[u8], &[u8])> = (fields.iter())
        .map(|field| (field.as_bytes(), &b"0123456"[..]))
        .collect();
    let set = |engine: &mut Engine| {
        let result = write(engine, |engine| engine.hash_set(b"h", &pairs, false, 0));
        engine.check_invariants();
        result
    };
    assert_eq!(set(&mut engine), (true, 1));
    assert!(engine.del(b"h", 0));
    let (stored, tries) = set(&mut engine);
    assert!(
        stored && (2..=3).contains(&tries),
        "{stored}, {tries} tries"
    );
}

/// Looking for fields that are not there copies nothing, however large the
/// value is that they are looked for next to.
#[test]
fn removing_what_is_not_there_copies_nothing() {
    for kind in [Kind::Hash, Kind::Set, Kind::SortedSet] {
        let mut engine = Engine::new();
        let large = vec![b'x'; 50_000];
        match kind {
            Kind::Hash => engine.hash_set(b"h", &[(b"f", &large)], false, 0),
            Kind::SortedSet => engine
                .sorted_add(b"h", &[(&large, 1.0)], SortedAddRule::default(), 0)
                .map(|added| added.added),
            _ => engine.set_add(b"h", &[&large], 0),
        }
        .unwrap();
        engine.work = Work::default();
        let missing: [&[u8]; 3] = [b"a", b"b", b"17"];
        assert_eq!(engine.remove_entries(b"h", kind, &missing, 0), Ok(0));
        assert!(engine.work.memory_bytes() < 1_000);
        let some: [&[u8]; 3] = [b"a", if kind == Kind::Hash { b"f" } else { &large }, b"b"];
        assert_eq!(engine.remove_entries(b"h", kind, &some, 0), Ok(1));
        assert_eq!(engine.len(), 0);
    }
}
