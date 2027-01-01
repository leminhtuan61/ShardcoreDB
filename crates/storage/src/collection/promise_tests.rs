//! What has been promised is enough: a caller that has asked for the needs
//! of some writes, and has made as many bytes free, can carry all of them
//! out. That is what a transaction rests on, which must not fail halfway.

use std::collections::HashMap;

use super::table::Limits;
use super::tests::{SMALL, TINY, engine as engine_with, more_runs};
use super::{CollectionStore, SortedAddRule, SortedSetStore};
use crate::engine::{Config, Engine};
use crate::snapshot::{self, Entry, Record};
use crate::snapshot_tests::Rng;
use crate::{
    CollectionError, Demand, End, EvictionPolicy, ListStore, Room, SetExpiry, SetOptions, SetStore,
    ShardStore, SnapshotProgress, StoreError,
};

/// One command of a transaction.
#[derive(Debug)]
enum Write {
    /// A value, which has a deadline, loses it, or keeps the one there is.
    Set(Vec<u8>, usize, SetExpiry),
    /// A new deadline, or none: the value can have to be written anew.
    Expiry(Vec<u8>, SetExpiry),
    /// An `MSET`: none of its keys is evicted for another.
    Batch(Vec<(Vec<u8>, usize)>),
    /// Fields and the lengths of their values; with `true`, only new ones.
    Hash(Vec<u8>, Vec<(Vec<u8>, usize)>, bool),
    Members(Vec<u8>, Vec<Vec<u8>>),
    /// Elements are added to a list, all at one end.
    Push(Vec<u8>, End, Vec<Vec<u8>>),
    /// So many are taken off.
    Pop(Vec<u8>, End, usize),
    /// Members, each with a score and whether that is known before.
    Scores(Vec<u8>, Vec<(Vec<u8>, f64, bool)>),
    /// Fields or members are removed.
    Less(Vec<u8>, Vec<Vec<u8>>),
    Remove(Vec<u8>),
}

impl Write {
    fn keys(&self) -> Vec<&[u8]> {
        match self {
            Write::Batch(pairs) => pairs.iter().map(|pair| &pair.0[..]).collect(),
            Write::Set(key, ..)
            | Write::Expiry(key, _)
            | Write::Hash(key, ..)
            | Write::Members(key, _)
            | Write::Scores(key, _)
            | Write::Push(key, ..)
            | Write::Pop(key, ..)
            | Write::Less(key, _)
            | Write::Remove(key) => vec![key],
        }
    }
}

/// Fields with their values, as the store takes them.
type Pairs<'a> = Vec<(&'a [u8], &'a [u8])>;

/// Members with their scores, if these are known.
type Scored<'a> = Vec<(&'a [u8], Option<f64>)>;

/// Long enough for every value that is written.
static VALUE: [u8; 1 << 17] = [b'v'; 1 << 17];

fn value(len: usize) -> &'static [u8] {
    &VALUE[..len]
}

/// What the writes need, added up as the server does it: every string by
/// itself, and each collection once.
fn need_of(engine: &Engine, writes: &[Write], now: u64) -> usize {
    let string = |key: &[u8], len| engine.set_need(key.len(), len, SetExpiry::Keep);
    let mut need = 0;
    let mut longest: HashMap<&[u8], usize> = HashMap::new();
    let mut commands: HashMap<&[u8], usize> = HashMap::new();
    let mut hashes: HashMap<&[u8], Pairs<'_>> = HashMap::new();
    let mut sets: HashMap<&[u8], Vec<&[u8]>> = HashMap::new();
    let mut sorted: HashMap<&[u8], Scored<'_>> = HashMap::new();
    let mut lists: HashMap<&[u8], (End, Vec<&[u8]>)> = HashMap::new();
    for write in writes {
        for key in write.keys() {
            *commands.entry(key).or_default() += 1;
        }
        match write {
            Write::Set(key, len, _) => {
                need += string(key, *len);
                let longest = longest.entry(key).or_default();
                *longest = *len.max(longest);
            }
            Write::Expiry(key, _) => {
                let stored = engine.peek(key, now).map_or(0, <[u8]>::len);
                let stored = stored.max(longest.get(&key[..]).copied().unwrap_or(0));
                need += [SetExpiry::At(u64::MAX), SetExpiry::Never]
                    .map(|expiry| engine.set_expiry_need(key, expiry, now))
                    .into_iter()
                    .fold(string(key, stored), usize::max);
            }
            Write::Batch(pairs) => {
                for (key, len) in pairs {
                    need += string(key, *len);
                    let longest = longest.entry(key).or_default();
                    *longest = *len.max(longest);
                }
            }
            Write::Hash(key, pairs, _) => {
                let pairs = pairs.iter().map(|(field, len)| (&field[..], value(*len)));
                hashes.entry(key).or_default().extend(pairs);
            }
            Write::Members(key, members) => {
                let members = members.iter().map(|member| &member[..]);
                sets.entry(key).or_default().extend(members);
            }
            Write::Push(key, end, elements) => {
                let elements = elements.iter().map(|element| &element[..]);
                let list = lists.entry(key).or_insert((*end, Vec::new()));
                list.1.extend(elements);
            }
            Write::Scores(key, members) => {
                let members = (members.iter())
                    .map(|(member, score, known)| (&member[..], known.then_some(*score)));
                sorted.entry(key).or_default().extend(members);
            }
            Write::Pop(..) | Write::Less(..) | Write::Remove(_) => {}
        }
    }
    for (key, pairs) in &hashes {
        need += match commands[key] {
            1 => engine.hash_set_need(key, pairs, now),
            _ => engine.hash_changes_need(key, pairs, now),
        };
    }
    for (key, members) in &sets {
        need += match commands[key] {
            1 => engine.set_add_need(key, members, now),
            _ => engine.set_changes_need(key, members, now),
        };
    }
    for (key, members) in &sorted {
        need += match commands[key] {
            1 => engine.sorted_add_need(key, members, now),
            _ => engine.sorted_changes_need(key, members, now),
        };
    }
    for (key, (end, elements)) in &lists {
        need += match commands[key] {
            1 => engine.list_push_need(key, *end, elements, now),
            _ => engine.list_changes_need(key, elements, now),
        };
    }
    need
}

/// Runs `write` as the server does, and again for as long as room can be
/// made for it.
fn run<T>(
    engine: &mut Engine,
    now: u64,
    mut write: impl FnMut(&mut Engine) -> Result<T, CollectionError>,
) -> Result<T, CollectionError> {
    const OUT_OF_MEMORY: CollectionError = CollectionError::Store(StoreError::OutOfMemory);
    let mut demand = Demand::default();
    for _ in 0..1_000_000 {
        match write(engine) {
            Err(OUT_OF_MEMORY) => {}
            result => return result,
        }
        let mut made = false;
        for _ in 0..1_000_000 {
            if engine.evicts() {
                match engine.evict_step(&mut demand, now) {
                    Room::Made => made = true,
                    Room::Working => continue,
                    Room::Full => {}
                }
                break;
            }
            if !engine.room_pending(now) {
                break;
            }
            made |= engine.clean(64 * 1024, now).made_room();
            if made && engine.refused_fits() {
                break;
            }
        }
        if !made {
            return Err(OUT_OF_MEMORY);
        }
    }
    panic!("making room does not come to an end");
}

fn carry_out(engine: &mut Engine, write: &Write, now: u64) -> Result<(), CollectionError> {
    let set = |engine: &mut Engine, key: &[u8], len, options| {
        run(engine, now, |engine| {
            Ok(engine.set(key, value(len), options, now)?)
        })
        .map(|_| ())
    };
    match write {
        Write::Set(key, len, expiry) => {
            let options = SetOptions {
                expiry: *expiry,
                ..SetOptions::new()
            };
            set(engine, key, *len, options)
        }
        Write::Expiry(key, expiry) => run(engine, now, |engine| {
            Ok(engine.set_expiry(key, *expiry, now)?)
        })
        .map(|_| ()),
        Write::Batch(pairs) => {
            engine.begin_batch(pairs.iter().map(|(key, len)| (&key[..], *len)))?;
            let result = pairs
                .iter()
                .try_for_each(|(key, len)| set(engine, key, *len, SetOptions::new()));
            engine.end_batch();
            result
        }
        Write::Hash(key, pairs, only_new) => {
            let pairs: Pairs<'_> = pairs
                .iter()
                .map(|(field, len)| (&field[..], value(*len)))
                .collect();
            run(engine, now, |engine| {
                engine.hash_set(key, &pairs, *only_new, now)
            })
            .map(|_| ())
        }
        Write::Members(key, members) => {
            let members: Vec<&[u8]> = members.iter().map(|member| &member[..]).collect();
            run(engine, now, |engine| engine.set_add(key, &members, now)).map(|_| ())
        }
        Write::Push(key, end, elements) => {
            let elements: Vec<&[u8]> = elements.iter().map(|element| &element[..]).collect();
            run(engine, now, |engine| {
                engine.list_push(key, *end, &elements, now)
            })
            .map(|_| ())
        }
        Write::Pop(key, end, count) => {
            let _ = engine.list_pop(key, *end, *count, now, &mut |_| {});
            Ok(())
        }
        Write::Scores(key, members) => {
            let members: Vec<(&[u8], f64)> = (members.iter())
                .map(|(member, score, _)| (&member[..], *score))
                .collect();
            let rule = SortedAddRule::default();
            run(engine, now, |engine| {
                engine.sorted_add(key, &members, rule, now)
            })
            .map(|_| ())
        }
        Write::Less(key, entries) => {
            let entries: Vec<&[u8]> = entries.iter().map(|entry| &entry[..]).collect();
            // All but one are of the wrong type.
            let _ = engine.hash_del(key, &entries, now);
            let _ = engine.set_remove(key, &entries, now);
            let _ = engine.sorted_remove(key, &entries, now);
            Ok(())
        }
        Write::Remove(key) => {
            engine.del(key, now);
            Ok(())
        }
    }
}

/// A shard under test, and what is asked of it.
struct Shard {
    engine: Engine,
    rng: Rng,
    /// The longest item the log stores.
    item: usize,
    collections: u64,
    strings: u64,
    now: u64,
}

impl Shard {
    fn len(&mut self) -> usize {
        let item = self.item as u64;
        (match self.rng.below(20) {
            0..12 => self.rng.below(item / 20),
            12..17 => self.rng.below(item),
            17..19 => item - 40 + self.rng.below(item),
            _ => self.rng.below(6 * item),
        }) as usize
    }

    fn string(&mut self) -> Vec<u8> {
        // Now and then a key that is itself more than the log stores.
        let mut key = format!("string:{}", self.rng.below(self.strings)).into_bytes();
        if self.rng.one_in(60) {
            key.resize(self.item + 100, b'.');
        }
        key
    }

    fn collection(&mut self, kind: &str) -> Vec<u8> {
        let mut key = format!("{kind}:{}", self.rng.below(self.collections)).into_bytes();
        if self.rng.one_in(20) {
            key.resize(self.item + 100, b'.');
        }
        key
    }

    fn expiry(&mut self) -> SetExpiry {
        match self.rng.below(3) {
            0 => SetExpiry::Never,
            1 => SetExpiry::Keep,
            _ => SetExpiry::At(1 << 40),
        }
    }

    fn pairs(&mut self) -> Vec<(Vec<u8>, usize)> {
        let count = [1, 1, 2, 3, 12][self.rng.below(5) as usize];
        (0..count)
            .map(|_| {
                let field = format!("f{}", self.rng.below(80)).into_bytes();
                (field, self.len())
            })
            .collect()
    }

    fn end(&mut self) -> End {
        [End::Front, End::Back][self.rng.below(2) as usize]
    }

    fn elements(&mut self) -> Vec<Vec<u8>> {
        // More short ones than a chunk holds, or a few of any length.
        let (count, short) = match self.rng.below(4) {
            0 => (1 + self.rng.below(60), true),
            _ => (1 + self.rng.below(6), false),
        };
        (0..count)
            .map(|_| match short {
                true => vec![b'e'; self.rng.below(20) as usize],
                false => vec![b'e'; self.len()],
            })
            .collect()
    }

    /// Pairs with the value as the end of the name.
    fn members(&mut self) -> Vec<Vec<u8>> {
        let long = |(mut member, len): (Vec<u8>, usize)| {
            member.resize(member.len().max(len), b'm');
            member
        };
        self.pairs().into_iter().map(long).collect()
    }

    /// Members of a sorted set. Most are short, and have another score the
    /// next time.
    fn scores(&mut self) -> Vec<(Vec<u8>, f64, bool)> {
        let members: Vec<Vec<u8>> = match self.rng.below(4) {
            0 => self.members(),
            // Often more than a packed one holds.
            1 => {
                let count = 1 + self.rng.below(60);
                (0..count)
                    .map(|_| format!("f{}", self.rng.below(80)).into_bytes())
                    .collect()
            }
            _ => self.pairs().into_iter().map(|pair| pair.0).collect(),
        };
        let known = !self.rng.one_in(3);
        let scored = |member| (member, self.rng.below(400) as f64 / 8.0, known);
        members.into_iter().map(scored).collect()
    }

    fn write(&mut self) -> Write {
        match self.rng.below(30) {
            0..3 => {
                let (key, len) = (self.string(), self.len());
                Write::Set(key, len, self.expiry())
            }
            3 => {
                let expiry = [SetExpiry::Never, SetExpiry::At(1 << 41)][self.rng.below(2) as usize];
                let key = match self.rng.below(4) {
                    0 => {
                        let kind = ["hash", "set", "list", "sorted"][self.rng.below(4) as usize];
                        self.collection(kind)
                    }
                    _ => self.string(),
                };
                Write::Expiry(key, expiry)
            }
            4..6 => {
                let count = 1 + self.rng.below(8);
                Write::Batch((0..count).map(|_| (self.string(), self.len())).collect())
            }
            6..11 => {
                let only_new = self.rng.one_in(6);
                Write::Hash(self.collection("hash"), self.pairs(), only_new)
            }
            11..14 => {
                let members = self.members();
                Write::Members(self.collection("set"), members)
            }
            14 => Write::Remove(self.collection("hash")),
            15..17 => {
                let kind = ["hash", "set", "sorted"][self.rng.below(3) as usize];
                let count = 1 + self.rng.below(40);
                let fields = (0..count).map(|_| format!("f{}", self.rng.below(80)).into_bytes());
                let fields = fields.collect();
                Write::Less(self.collection(kind), fields)
            }
            17..21 => Write::Push(self.collection("list"), self.end(), self.elements()),
            21..23 => {
                let count = [1, 1, 3, 40][self.rng.below(4) as usize];
                Write::Pop(self.collection("list"), self.end(), count)
            }
            23 => Write::Remove(self.string()),
            _ => {
                let members = self.scores();
                Write::Scores(self.collection("sorted"), members)
            }
        }
    }
}

#[derive(Debug, Default)]
struct Seen {
    accepted: usize,
    refused: usize,
    evicted: u64,
    hashes: usize,
    pushes: usize,
    sorted: usize,
    /// Accepted by a shard that loading has brought above its limit.
    above: usize,
}

/// The shard after a restart: what loading takes can be more than the limit.
fn restarted(engine: &mut Engine, mut empty: Engine, now: u64) -> Engine {
    engine.snapshot_begin(now);
    while engine.snapshot_step(1 << 14) != SnapshotProgress::Complete {}
    let mut stream = Vec::new();
    engine.snapshot_swap_buffer(&mut stream);
    engine.snapshot_end();
    for entry in snapshot::entries(&stream) {
        empty.load(entry.unwrap(), now).unwrap();
    }
    empty.load_end().unwrap();
    empty
}

fn promised(config: Config, limits: Limits, policy: EvictionPolicy, seed: u64, seen: &mut Seen) {
    let (segments, segment_size) = (config.max_segments, config.segment_size);
    let empty = || {
        let mut engine = engine_with(config, limits);
        engine.set_eviction(policy);
        engine
    };
    let engine = empty();
    let mut shard = Shard {
        item: engine.log.max_item(),
        engine,
        rng: Rng(seed),
        collections: 4 + seed % 3 * 8,
        // Few under Miri, or most of those that are to be removed below are
        // not there, and each costs a call.
        strings: if cfg!(miri) { 150 } else { 2_000 },
        now: 1_000,
    };
    // How much of the shard collections take, in percent: what no policy
    // evicts, and what is removed here before it takes more.
    let share = [30, 60, 80, 90][seed as usize % 4];
    let all = segments * segment_size;
    let rounds = if cfg!(miri) { 6 } else { 400 };
    for round in 0..rounds {
        // Others fill what is free.
        for _ in 0..shard.rng.below(12) {
            let (key, len) = (shard.string(), shard.len());
            let write = Write::Set(key, len, SetExpiry::At(1 << 40));
            let _ = carry_out(&mut shard.engine, &write, shard.now);
        }
        while shard.engine.log_lasting_bytes() * 100 > all * share {
            let kind = ["hash", "set", "list", "sorted", "string"][shard.rng.below(5) as usize];
            let mut key = match kind {
                "string" => shard.string(),
                kind => shard.collection(kind),
            };
            shard.engine.del(&key, shard.now);
            key.resize(shard.item + 100, b'.');
            shard.engine.del(&key, shard.now);
            // The chunks of a collection that is removed stay for a while.
            shard.engine.clean(64 * 1024, shard.now);
        }

        if shard.rng.one_in(20) || (cfg!(miri) && round == 3) {
            shard.engine = restarted(&mut shard.engine, empty(), shard.now);
            // Or after that of a shard that was full, with items that leave
            // long ends of segments unused. A key can be longer than an item.
            let live =
                |engine: &Engine| engine.log_stats().live_bytes + engine.log.large_item_bytes();
            let item = shard.item;
            while shard.rng.below(2_000) > 0 && live(&shard.engine) + 3 * item < all {
                let len = item / 2 + shard.rng.below(item as u64 / 2 - 40) as usize;
                let key = shard.string();
                if shard.engine.peek(&key, shard.now).is_some() {
                    continue;
                }
                let record = Record {
                    key: &key,
                    value: value(len),
                    deadline_ms: Some(1 << 40),
                };
                let entry = Entry::String(record);
                shard.engine.load(entry, shard.now).unwrap();
            }
            shard.engine.load_end().unwrap();
        }
        let above = shard.engine.over_limit();

        let count = 1 + shard.rng.below(5);
        let mut writes: Vec<Write> = (0..count).map(|_| shard.write()).collect();
        if shard.rng.one_in(3) {
            // The same collection once more.
            let again = writes.iter().find_map(|write| match write {
                Write::Hash(key, ..) | Write::Push(key, ..) | Write::Scores(key, _) => {
                    Some(key.clone())
                }
                _ => None,
            });
            match again {
                Some(key) if key.starts_with(b"list") => {
                    let (end, elements) = (shard.end(), shard.elements());
                    writes.push(Write::Push(key, end, elements));
                }
                Some(key) if key.starts_with(b"sorted") => {
                    writes.push(Write::Scores(key, shard.scores()));
                }
                Some(key) => writes.push(Write::Hash(key, shard.pairs(), false)),
                None => {}
            }
        }
        let (engine, now) = (&mut shard.engine, shard.now);
        for key in writes.iter().flat_map(Write::keys) {
            engine.hold(key);
        }
        let need = need_of(engine, &writes, now);
        let evicted = engine.eviction_stats().evicted_keys;
        let mut demand = Demand::default();
        let made = loop {
            match engine.evict_until_free(need, &mut demand, now) {
                Room::Working => {}
                room => break room == Room::Made,
            }
        };
        if made {
            seen.accepted += 1;
            seen.above += usize::from(above);
            let free = engine.free_bytes();
            assert!(free >= need);
            for (at, write) in writes.iter().enumerate() {
                let result = carry_out(engine, write, now);
                assert!(
                    !matches!(result, Err(CollectionError::Store(_))),
                    "{policy:?}, seed {seed}, round {round}: {need} bytes were needed and {free} \
                     free, and write {at} was refused: {:?} of {writes:?}",
                    write
                );
                seen.hashes += usize::from(matches!(write, Write::Hash(..)));
                seen.sorted += usize::from(matches!(write, Write::Scores(..)));
                seen.pushes += usize::from(matches!(write, Write::Push(..)));
            }
        } else {
            seen.refused += 1;
        }
        seen.evicted += engine.eviction_stats().evicted_keys - evicted;
        for key in writes.iter().flat_map(Write::keys) {
            engine.unhold(key);
        }
        if round % 16 == 0 {
            engine.check_invariants();
        }
    }
}

#[test]
fn writes_whose_need_is_free_are_carried_out() {
    for policy in [
        EvictionPolicy::AllKeysClock,
        EvictionPolicy::VolatileClock,
        EvictionPolicy::NoEviction,
    ] {
        let mut seen = Seen::default();
        for seed in 0..if cfg!(miri) { 1 } else { 24 * more_runs() } {
            let (segment_size, max_segments, limits) = match seed % 3 {
                _ if cfg!(miri) => (4096, 12, SMALL),
                0 => (4096, 12 + seed as usize % 5 * 9, SMALL),
                1 => (4096, 64, Limits::default()),
                _ => (1 << 16, 8 + seed as usize % 7, Limits::default()),
            };
            let config = Config {
                segment_size,
                max_segments,
                ..TINY
            };
            promised(config, limits, policy, seed, &mut seen);
        }
        println!("{policy:?}: {seen:?}");
        if !cfg!(miri) {
            assert!(
                seen.accepted > 4_000 && seen.hashes.min(seen.pushes).min(seen.sorted) > 2_000,
                "{seen:?}"
            );
            assert!(seen.refused > 1_000, "{seen:?}");
            assert!(seen.above > 20, "{seen:?}");
            let evicts = policy != EvictionPolicy::NoEviction;
            assert!(!evicts || seen.evicted > 10_000, "{seen:?}");
        }
    }
}

/// Two fields too long for a chunk with others, one of them for the log: the
/// room for both was looked for as if each took whole segments.
#[test]
fn a_hash_with_long_values_gets_the_room_it_was_promised() {
    let config = Config {
        segment_size: 1 << 16,
        max_segments: 12,
        ..TINY
    };
    let mut engine = engine_with(config, Limits::default());
    engine.set_eviction(EvictionPolicy::AllKeysClock);
    let item = engine.log.max_item();
    let pairs = vec![(b"f1".to_vec(), item * 5), (b"f2".to_vec(), item * 5 / 4)];
    let mut hashes = 0;
    for number in 0..200 {
        for fill in 0..3 {
            let key = format!("fill:{number}:{fill}").into_bytes();
            let write = Write::Set(key, item * 3 / 4, SetExpiry::Never);
            carry_out(&mut engine, &write, 0).unwrap();
        }
        let writes = [Write::Hash(
            format!("hash:{number}").into_bytes(),
            pairs.clone(),
            false,
        )];
        let need = need_of(&engine, &writes, 0);
        let mut demand = Demand::default();
        let room = loop {
            match engine.evict_until_free(need, &mut demand, 0) {
                Room::Working => {}
                room => break room,
            }
        };
        if room == Room::Full {
            break;
        }
        let result = carry_out(&mut engine, &writes[0], 0);
        assert!(result.is_ok(), "hash {number}, {need} bytes: {result:?}");
        hashes += 1;
    }
    // They fill most of the log before no more are accepted.
    let taken = hashes * (item * 25 / 4);
    assert!(taken > 6 << 16 && hashes < 200, "{hashes} hashes");
    assert!(engine.eviction_stats().evicted_keys > 0);
}

/// A list of many short elements under a key too long for the log: one chunk,
/// and the item of the key. The room for both is asked for before the first.
#[test]
fn a_list_of_one_chunk_with_a_long_key_gets_the_room_it_was_promised() {
    let config = Config {
        max_segments: 12,
        ..TINY
    };
    for policy in [EvictionPolicy::AllKeysClock, EvictionPolicy::VolatileClock] {
        let mut engine = engine_with(config, SMALL);
        engine.set_eviction(policy);
        let item = engine.log.max_item();
        let mut lists = 0;
        for number in 0..100 {
            for fill in 0..number % 7 {
                let key = format!("fill:{number}:{fill}").into_bytes();
                let write = Write::Set(key, item * 3 / 4, SetExpiry::At(1 << 40));
                carry_out(&mut engine, &write, 0).unwrap();
            }
            let mut key = format!("list:{number}").into_bytes();
            key.resize(2 * item, b'.');
            let elements = vec![b"e".to_vec(); SMALL.packed_entries + 1];
            let writes = [Write::Push(key, End::Back, elements)];
            let need = need_of(&engine, &writes, 0);
            let mut demand = Demand::default();
            let room = loop {
                match engine.evict_until_free(need, &mut demand, 0) {
                    Room::Working => {}
                    room => break room,
                }
            };
            if room == Room::Full {
                break;
            }
            let result = carry_out(&mut engine, &writes[0], 0);
            assert!(
                result.is_ok(),
                "{policy:?}, list {number}, {need} bytes: {result:?}"
            );
            lists += 1;
        }
        assert!((20..100).contains(&lists), "{lists} lists");
        assert!(engine.eviction_stats().evicted_keys > 0);
        engine.check_invariants();
    }
}

/// The same for a sorted set just too large to be packed: its chunks, the
/// leaves of its order and the item of its key are asked for together.
#[test]
fn a_sorted_set_with_a_long_key_gets_the_room_it_was_promised() {
    let config = Config {
        max_segments: 12,
        ..TINY
    };
    for policy in [EvictionPolicy::AllKeysClock, EvictionPolicy::VolatileClock] {
        let mut engine = engine_with(config, SMALL);
        engine.set_eviction(policy);
        let item = engine.log.max_item();
        let mut sets = 0;
        for number in 0..100 {
            for fill in 0..number % 7 {
                let key = format!("fill:{number}:{fill}").into_bytes();
                let write = Write::Set(key, item * 3 / 4, SetExpiry::At(1 << 40));
                carry_out(&mut engine, &write, 0).unwrap();
            }
            let mut key = format!("sorted:{number}").into_bytes();
            key.resize(2 * item, b'.');
            let members = (0..=SMALL.packed_entries)
                .map(|member| {
                    (
                        format!("{member}").into_bytes(),
                        member as f64,
                        number % 2 == 0,
                    )
                })
                .collect();
            let writes = [Write::Scores(key, members)];
            let need = need_of(&engine, &writes, 0);
            let mut demand = Demand::default();
            let room = loop {
                match engine.evict_until_free(need, &mut demand, 0) {
                    Room::Working => {}
                    room => break room,
                }
            };
            if room == Room::Full {
                break;
            }
            let result = carry_out(&mut engine, &writes[0], 0);
            assert!(
                result.is_ok(),
                "{policy:?}, sorted set {number}, {need} bytes: {result:?}"
            );
            sets += 1;
        }
        assert!((10..100).contains(&sets), "{sets} sorted sets");
        assert!(engine.eviction_stats().evicted_keys > 0);
        engine.check_invariants();
    }
}
