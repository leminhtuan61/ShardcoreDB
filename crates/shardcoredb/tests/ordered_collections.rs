//! Commands on collections next to commands on keys of several shards: they wait
//! for a key that is held for one, and they do not use the memory that is
//! set aside for one.
//!
//! Two threads, driven without a network: every message between them is
//! handed over when a test says so.

mod common;

use std::sync::Arc;

use common::script::{Rng, request};
use shardcoredb::dispatch::{Dispatcher, ServerStore, shard_of};
use shardcoredb::info::ServerState;
use shardcoredb::replies::ReplyQueue;
use shardcoredb_resp::{Parsed, Parser};
use shardcoredb_storage::{
    CollectionStore, End, Engine, KeyExpiry, SetExpiry, SetOptions, SetOutcome, ShardStore,
    StoreError, Sweep,
};

/// An engine whose writes of strings have the cleaner make room, as those of
/// the server do: what is free may be garbage.
struct Store(Engine);

impl ShardStore for Store {
    fn get(&mut self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        self.0.get(key, now_ms)
    }

    fn set(
        &mut self,
        key: &[u8],
        value: &[u8],
        options: SetOptions,
        now_ms: u64,
    ) -> Result<SetOutcome, StoreError> {
        loop {
            match self.0.set(key, value, options, now_ms) {
                Err(StoreError::OutOfMemory) if self.0.room_pending(now_ms) => {
                    self.0.clean(usize::MAX, now_ms);
                }
                result => return result,
            }
        }
    }

    fn del(&mut self, key: &[u8], now_ms: u64) -> bool {
        self.0.del(key, now_ms)
    }

    fn expiry(&mut self, key: &[u8], now_ms: u64) -> KeyExpiry {
        self.0.expiry(key, now_ms)
    }

    fn set_expiry(
        &mut self,
        key: &[u8],
        expiry: SetExpiry,
        now_ms: u64,
    ) -> Result<bool, StoreError> {
        self.0.set_expiry(key, expiry, now_ms)
    }

    fn sweep(&mut self, budget: usize, now_ms: u64) -> Sweep {
        self.0.sweep(budget, now_ms)
    }

    fn expiring(&self) -> usize {
        self.0.expiring()
    }

    fn len(&self) -> usize {
        self.0.len()
    }
}

common::collections::collections_of_field!(Store, 0);

impl ServerStore for Store {
    fn clean(&mut self, budget: usize, now_ms: u64) -> bool {
        self.0.clean(budget, now_ms).pending
    }

    fn peek(&self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        self.0.peek(key, now_ms)
    }

    fn peek_expiry(&self, key: &[u8], now_ms: u64) -> KeyExpiry {
        self.0.peek_expiry(key, now_ms)
    }

    fn free_bytes(&self) -> usize {
        self.0.free_bytes()
    }

    fn set_need(&self, key_len: usize, value_len: usize, expiry: SetExpiry) -> usize {
        self.0.set_need(key_len, value_len, expiry)
    }

    fn set_expiry_need(&self, key: &[u8], expiry: SetExpiry, now_ms: u64) -> usize {
        self.0.set_expiry_need(key, expiry, now_ms)
    }

    fn hash_set_need(&self, key: &[u8], pairs: &[(&[u8], &[u8])], now_ms: u64) -> usize {
        self.0.hash_set_need(key, pairs, now_ms)
    }

    fn set_add_need(&self, key: &[u8], members: &[&[u8]], now_ms: u64) -> usize {
        self.0.set_add_need(key, members, now_ms)
    }

    fn list_push_need(&self, key: &[u8], end: End, elements: &[&[u8]], now_ms: u64) -> usize {
        self.0.list_push_need(key, end, elements, now_ms)
    }

    fn sorted_add_need(&self, key: &[u8], members: &[(&[u8], Option<f64>)], now_ms: u64) -> usize {
        self.0.sorted_add_need(key, members, now_ms)
    }
}

struct Pair {
    threads: Vec<Dispatcher<Store>>,
    queues: Vec<ReplyQueue>,
}

impl Pair {
    fn new(max_memory: usize) -> Self {
        let state = Arc::new(ServerState::new(0, false, None));
        let thread = |id| {
            let store = Store(Engine::with_memory_limit(max_memory));
            Dispatcher::with_state(id, 2, store, Arc::clone(&state))
        };
        Self {
            threads: (0..2).map(thread).collect(),
            queues: (0..2).map(|_| ReplyQueue::new()).collect(),
        }
    }

    /// A command from the connection of thread `at`, and the replies that
    /// are ready there.
    fn send(&mut self, at: usize, args: &[&[u8]]) -> String {
        let raw = request(args);
        let mut parser = Parser::new();
        let Ok(Parsed::Request(parsed)) = parser.parse(&raw) else {
            panic!("an incomplete request");
        };
        self.threads[at].dispatch(at as u32, &mut self.queues[at], parsed, &raw);
        while self.threads[at].clean(usize::MAX) {}
        self.ready(at)
    }

    fn ready(&mut self, at: usize) -> String {
        let ready = std::mem::take(self.queues[at].ready_mut());
        String::from_utf8(ready).unwrap()
    }

    /// Hands over what thread `from` has for the other.
    fn pass(&mut self, from: usize) -> bool {
        let to = 1 - from;
        let mut batch = std::mem::take(self.threads[from].outgoing_mut(to));
        let moved = !batch.is_empty();
        let queues = &mut self.queues;
        self.threads[to].receive(from, &mut batch, |ticket, body| {
            queues[ticket.conn as usize].complete(ticket.slot, body);
        });
        moved
    }

    fn settle(&mut self) {
        while self.pass(0) | self.pass(1) {}
        assert!(self.threads.iter().all(Dispatcher::ordered_idle));
    }
}

/// Names of keys of shard `shard`.
fn keys_of(shard: usize) -> impl Iterator<Item = Vec<u8>> {
    (0..)
        .map(|n| format!("key:{n}").into_bytes())
        .filter(move |key| shard_of(key, 2) == shard)
}

#[test]
fn commands_on_hashes_wait_for_a_key_that_is_held() {
    let mut pair = Pair::new(64 << 20);
    let near = keys_of(0).next().unwrap();
    let far: Vec<Vec<u8>> = keys_of(1).take(3).collect();
    assert_eq!(pair.send(1, &[b"HSET", &far[0], b"f", b"1"]), ":1\r\n");
    assert_eq!(pair.send(1, &[b"HSET", &far[2], b"f", b"3"]), ":1\r\n");

    // `MSET` replaces a hash: shard 1 holds its keys from here on.
    let command: [&[u8]; 7] = [b"MSET", &near, b"x", &far[0], b"y", &far[1], b"z"];
    assert_eq!(pair.send(0, &command), "");
    assert!(pair.pass(0));
    // A key that is not held is served, one that is held is not.
    assert_eq!(pair.send(1, &[b"HGET", &far[2], b"f"]), "$1\r\n3\r\n");
    assert_eq!(pair.send(1, &[b"HGET", &far[0], b"f"]), "");
    assert_eq!(pair.send(1, &[b"HSET", &far[1], b"f", b"2"]), "");
    assert_eq!(pair.send(1, &[b"TYPE", &far[0]]), "");
    pair.settle();
    assert_eq!(pair.ready(0), "+OK\r\n");
    let replies = pair.ready(1);
    let wrong_type = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
    assert_eq!(replies, format!("{wrong_type}{wrong_type}+string\r\n"));

    // A command that only reads holds its keys against writes alone.
    assert_eq!(pair.send(0, &[b"MGET", &near, &far[2]]), "");
    assert!(pair.pass(0));
    assert_eq!(pair.send(1, &[b"HGET", &far[2], b"f"]), "$1\r\n3\r\n");
    assert_eq!(pair.send(1, &[b"HDEL", &far[2], b"f"]), "");
    assert_eq!(pair.send(1, &[b"HINCRBY", &far[2], b"f", b"5"]), "");
    pair.settle();
    // A hash has no value for `MGET`.
    assert_eq!(pair.ready(0), "*2\r\n$1\r\nx\r\n$-1\r\n");
    assert_eq!(pair.ready(1), ":1\r\n:5\r\n");

    // `MSETNX` finds the hash, `EXISTS` counts it, `DEL` removes it.
    for (command, reply) in [(&b"MSETNX"[..], ":0\r\n"), (b"EXISTS", ":2\r\n")] {
        let mut args = vec![command, &near, &far[2]];
        if command == b"MSETNX" {
            args = vec![command, &near, b"1", &far[2], b"2"];
        }
        pair.send(0, &args);
        pair.settle();
        assert_eq!(pair.ready(0), reply);
    }
    pair.send(0, &[b"DEL", &near, &far[2]]);
    pair.settle();
    assert_eq!(pair.ready(0), ":2\r\n");
    assert_eq!(pair.send(1, &[b"HLEN", &far[2]]), ":0\r\n");
}

/// While a shard has set memory aside for an `MSET`, commands on hashes can
/// fill what is left of it, and no more: the `MSET` was answered with `+OK`
/// and is stored.
#[test]
fn commands_on_hashes_leave_the_memory_that_is_set_aside() {
    let (mut stored, mut refused, mut most_left) = (0, [0; 6], 0);
    let seeds = if cfg!(debug_assertions) { 6 } else { 24 };
    for seed in 0..seeds {
        let mut rng = Rng::new(seed);
        let mut pair = Pair::new(6 << 20);
        let near = keys_of(0).next().unwrap();
        let mut keys = keys_of(1);
        let held: Vec<Vec<u8>> = keys.by_ref().take(40).collect();
        let hashes: Vec<Vec<u8>> = keys.by_ref().take(6).collect();
        let set = keys.next().unwrap();
        let list = keys.next().unwrap();
        let sorted = keys.next().unwrap();
        // The shard fills up, but for a part of a megabyte.
        let filling = vec![b'f'; 3_000];
        for key in keys {
            if pair.threads[1].store().free_bytes() < (1 << 20) + 4_000 {
                break;
            }
            let reply = pair.send(1, &[b"SET", &key, &filling]);
            assert_eq!(reply, "+OK\r\n");
        }
        for hash in &hashes {
            assert_eq!(pair.send(1, &[b"HSET", hash, b"number", b"1"]), ":1\r\n");
        }

        // Nearly all of that is promised to this command.
        let len = 1_000 + rng.below(20_000);
        let value = vec![b'v'; len];
        let mut args: Vec<&[u8]> = vec![b"MSET", &near, b"1"];
        for key in &held {
            args.extend([&key[..], &value]);
        }
        assert_eq!(pair.send(0, &args), "");
        pair.pass(0);
        let promised: usize = held
            .iter()
            .map(|key| {
                let store = pair.threads[1].store();
                store.set_need(key.len(), len, SetExpiry::Keep)
            })
            .sum();

        let values = [vec![b'h'; 30], vec![b'h'; 600], vec![b'h'; 6_000]];
        for i in 0..3_000u32 {
            let hash = &hashes[rng.below(6)];
            let field = format!("field:{i}").into_bytes();
            let value = &values[rng.below(3)][..];
            let (kind, reply) = match rng.below(13) {
                0..5 => (0, pair.send(1, &[b"HSET", hash, &field, value])),
                5 => (1, pair.send(1, &[b"HSETNX", hash, &field, value])),
                6 => (2, pair.send(1, &[b"HINCRBY", hash, &field, b"7"])),
                7 => {
                    // Seldom needs memory, and is never refused.
                    let reply = pair.send(1, &[b"HDEL", hash, &field, b"field:1"]);
                    assert!(reply.starts_with(':'), "{reply}");
                    continue;
                }
                8 => {
                    let limit: &[&[u8]] = &[b"EXPIRE", hash, b"1000"];
                    let reply = pair.send(1, limit);
                    assert!(reply == ":1\r\n" || reply.starts_with("-OOM "), "{reply}");
                    continue;
                }
                9 => (3, pair.send(1, &[b"SADD", &set, &field, value])),
                10 => {
                    let name: &[u8] = if i.is_multiple_of(2) {
                        b"LPUSH"
                    } else {
                        b"RPUSH"
                    };
                    (4, pair.send(1, &[name, &list, &field, value]))
                }
                11 => {
                    let score = rng.below(1_000).to_string().into_bytes();
                    let name = if i.is_multiple_of(2) {
                        &b"ZADD"[..]
                    } else {
                        b"ZINCRBY"
                    };
                    let member = [&field[..], value].concat();
                    (5, pair.send(1, &[name, &sorted, &score, &member]))
                }
                _ => {
                    let pairs: Vec<Vec<u8>> = (0..20)
                        .map(|n| format!("field:{i}:{n}").into_bytes())
                        .collect();
                    let mut args: Vec<&[u8]> = vec![b"HSET", hash];
                    args.extend(pairs.iter().flat_map(|field| [&field[..], value]));
                    (0, pair.send(1, &args))
                }
            };
            if reply.starts_with("-OOM ") {
                refused[kind] += 1;
            } else {
                // `ZINCRBY` answers with the score.
                assert!(reply.starts_with([':', '$']), "{reply}");
                stored += 1;
            }
        }
        // They were refused because nothing else was left, and not before.
        let free = pair.threads[1].store().free_bytes();
        assert!(free >= promised, "seed {seed}: {free} of {promised} bytes");
        most_left = most_left.max(free - promised);
        pair.settle();
        assert_eq!(pair.ready(0), "+OK\r\n", "seed {seed}");
        let store = pair.threads[1].store_mut();
        for key in &held {
            assert_eq!(store.get(key, 0), Some(&value[..]), "seed {seed}");
        }
        for hash in &hashes {
            let size = store.hash_size(hash, 0).unwrap();
            assert!(size.fields > 0, "seed {seed}");
        }
    }
    println!("{stored} writes stored, {refused:?} refused, at most {most_left} bytes left");
    // The smallest writes bring about 40 bytes, for which a chunk is written
    // anew, and they come to every chunk, those with a long value as well.
    assert!(most_left < 16 * 1024, "{most_left} bytes left");
    // How many it takes to get there depends on which of them are long, and
    // that on the seed.
    assert!(stored > 50 * seeds as usize && refused.iter().all(|&n| n > 20));
}
