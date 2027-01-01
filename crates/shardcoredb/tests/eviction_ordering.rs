//! Commands across shards on shards that are full and evict, under every
//! order in which the messages between threads could arrive, without
//! threads.
//!
//! Several dispatchers are wired together with queues standing in for the
//! rings, as in `ordering.rs`, each with an engine of a few MiB. What is
//! tested is what the two have to do with each other: a shard makes room
//! for a command across shards by eviction and refuses it only if nothing
//! may be evicted; no key that an accepted command names is evicted before
//! the command has run or been withdrawn; and a pair that was accepted is
//! stored. The last one is an assertion of the dispatcher itself.
//!
//! The store under test notes which keys are held, and looks after every
//! write whether those that were there still are.

mod common;

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use common::script::{Rng, request};
use shardcoredb::dispatch::{Batch, Dispatcher, MultiKey, ServerStore, shard_of};
use shardcoredb::info::ServerState;
use shardcoredb::replies::ReplyQueue;
use shardcoredb_resp::{Parsed, Parser};
use shardcoredb_storage::{
    CollectionError, Demand, End, Engine, EvictionPolicy, EvictionStats, KeyExpiry, Room,
    SetExpiry, SetOptions, SetOutcome, ShardStore, StoreError, Sweep,
};

const MIB: usize = 1 << 20;
/// The limit of every shard, and what is left of it for items next to the
/// open segments and the one of the cleaner.
const LIMIT: usize = 8 * MIB;
const USABLE: usize = LIMIT - 3 * MIB;

/// An engine that checks that no held key is evicted.
struct Checked {
    engine: Engine,
    /// How often each key is held, and whether it was there when that
    /// began or has been written since.
    held: HashMap<Vec<u8>, (usize, bool)>,
}

impl Checked {
    fn new(policy: EvictionPolicy) -> Self {
        let mut engine = Engine::with_memory_limit(LIMIT);
        engine.set_eviction(policy);
        Self {
            engine,
            held: HashMap::new(),
        }
    }

    fn note(&mut self, key: &[u8], there: bool) {
        if let Some(held) = self.held.get_mut(key) {
            held.1 = there;
        }
    }

    /// A key of any type.
    fn has(&self, key: &[u8]) -> bool {
        self.engine.peek_expiry(key, 0) != KeyExpiry::Missing
    }

    fn check(&self) {
        for (key, &(_, there)) in &self.held {
            let name = String::from_utf8_lossy(key);
            assert!(
                !there || self.has(key),
                "{name} is held and has been evicted"
            );
        }
    }

    /// As the server does it: room is made until there is enough or no more
    /// to be had.
    fn write_evicting<T>(
        &mut self,
        key: &[u8],
        now_ms: u64,
        write: &mut dyn FnMut(&mut Engine) -> Result<T, CollectionError>,
    ) -> Result<T, CollectionError> {
        let mut demand = Demand::default();
        let result = loop {
            match write(&mut self.engine) {
                Err(CollectionError::Store(StoreError::OutOfMemory)) => {}
                result => break result,
            }
            let room = loop {
                match self.engine.evict_step(&mut demand, now_ms) {
                    Room::Working => {}
                    room => break room,
                }
            };
            if room == Room::Full {
                break Err(StoreError::OutOfMemory.into());
            }
        };
        if result.is_ok() {
            self.note(key, true);
        }
        self.check();
        result
    }
}

common::collections::collections_of_field!(Checked, engine, Checked::write_evicting);

impl ShardStore for Checked {
    fn get(&mut self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        self.engine.get(key, now_ms)
    }

    fn set(
        &mut self,
        key: &[u8],
        value: &[u8],
        options: SetOptions,
        now_ms: u64,
    ) -> Result<SetOutcome, StoreError> {
        let result = self.engine.set_evicting(key, value, options, now_ms);
        if result == Ok(SetOutcome::Stored) {
            self.note(key, true);
        }
        self.check();
        result
    }

    fn del(&mut self, key: &[u8], now_ms: u64) -> bool {
        self.note(key, false);
        self.engine.del(key, now_ms)
    }

    fn expiry(&mut self, key: &[u8], now_ms: u64) -> KeyExpiry {
        self.engine.expiry(key, now_ms)
    }

    fn set_expiry(
        &mut self,
        key: &[u8],
        expiry: SetExpiry,
        now_ms: u64,
    ) -> Result<bool, StoreError> {
        self.engine.set_expiry(key, expiry, now_ms)
    }

    fn sweep(&mut self, budget: usize, now_ms: u64) -> Sweep {
        self.engine.sweep(budget, now_ms)
    }

    fn expiring(&self) -> usize {
        self.engine.expiring()
    }

    fn len(&self) -> usize {
        self.engine.len()
    }
}

impl ServerStore for Checked {
    fn peek(&self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        self.engine.peek(key, now_ms)
    }

    fn peek_expiry(&self, key: &[u8], now_ms: u64) -> KeyExpiry {
        self.engine.peek_expiry(key, now_ms)
    }

    fn clean(&mut self, budget: usize, now_ms: u64) -> bool {
        let pending = ServerStore::clean(&mut self.engine, budget, now_ms);
        self.check();
        pending
    }

    fn eviction_stats(&self) -> EvictionStats {
        self.engine.eviction_stats()
    }

    fn evicts(&self) -> bool {
        self.engine.evicts()
    }

    fn make_free(&mut self, bytes: usize, now_ms: u64) -> bool {
        let made = self.engine.make_free(bytes, now_ms);
        self.check();
        made
    }

    fn hold(&mut self, key: &[u8]) {
        let there = self.has(key);
        self.held.entry(key.to_vec()).or_insert((0, there)).0 += 1;
        self.engine.hold(key);
    }

    fn unhold(&mut self, key: &[u8]) {
        let held = self.held.get_mut(key).expect("a key that is not held");
        held.0 -= 1;
        if held.0 == 0 {
            self.held.remove(key);
        }
        self.engine.unhold(key);
    }

    fn begin_batch<'k>(
        &mut self,
        pairs: impl Iterator<Item = (&'k [u8], usize)> + Clone,
    ) -> Result<(), StoreError> {
        self.engine.begin_batch(pairs)
    }

    fn end_batch(&mut self) {
        self.engine.end_batch();
    }

    fn free_bytes(&self) -> usize {
        self.engine.free_bytes()
    }

    fn set_need(&self, key_len: usize, value_len: usize, expiry: SetExpiry) -> usize {
        self.engine.set_need(key_len, value_len, expiry)
    }

    fn set_expiry_need(&self, key: &[u8], expiry: SetExpiry, now_ms: u64) -> usize {
        ServerStore::set_expiry_need(&self.engine, key, expiry, now_ms)
    }

    fn hash_set_need(&self, key: &[u8], pairs: &[(&[u8], &[u8])], now_ms: u64) -> usize {
        ServerStore::hash_set_need(&self.engine, key, pairs, now_ms)
    }

    fn set_add_need(&self, key: &[u8], members: &[&[u8]], now_ms: u64) -> usize {
        ServerStore::set_add_need(&self.engine, key, members, now_ms)
    }

    fn hash_changes_need(&self, key: &[u8], pairs: &[(&[u8], &[u8])], now_ms: u64) -> usize {
        ServerStore::hash_changes_need(&self.engine, key, pairs, now_ms)
    }

    fn set_changes_need(&self, key: &[u8], members: &[&[u8]], now_ms: u64) -> usize {
        ServerStore::set_changes_need(&self.engine, key, members, now_ms)
    }

    fn list_push_need(&self, key: &[u8], end: End, elements: &[&[u8]], now_ms: u64) -> usize {
        ServerStore::list_push_need(&self.engine, key, end, elements, now_ms)
    }

    fn list_changes_need(&self, key: &[u8], elements: &[&[u8]], now_ms: u64) -> usize {
        ServerStore::list_changes_need(&self.engine, key, elements, now_ms)
    }

    fn sorted_add_need(&self, key: &[u8], members: &[(&[u8], Option<f64>)], now_ms: u64) -> usize {
        ServerStore::sorted_add_need(&self.engine, key, members, now_ms)
    }

    fn sorted_changes_need(
        &self,
        key: &[u8],
        members: &[(&[u8], Option<f64>)],
        now_ms: u64,
    ) -> usize {
        ServerStore::sorted_changes_need(&self.engine, key, members, now_ms)
    }
}

/// Dispatchers, the batches between them, and clients with one connection
/// each; client `c` is connected to thread `c % threads`.
struct Net {
    threads: Vec<Dispatcher<Checked>>,
    /// Batches handed over and not processed yet: `rings[from][to]`.
    rings: Vec<Vec<VecDeque<Batch>>>,
    queues: Vec<ReplyQueue>,
    parser: Parser,
}

impl Net {
    fn new(threads: usize, clients: usize, policy: EvictionPolicy) -> Self {
        let state = Arc::new(ServerState::new(0, false, None));
        Self {
            threads: (0..threads)
                .map(|id| {
                    let store = Checked::new(policy);
                    let mut thread = Dispatcher::with_state(id, threads, store, state.clone());
                    thread.set_multi_key(MultiKey::Atomic);
                    thread
                })
                .collect(),
            rings: (0..threads)
                .map(|_| (0..threads).map(|_| VecDeque::new()).collect())
                .collect(),
            queues: (0..clients).map(|_| ReplyQueue::new()).collect(),
            parser: Parser::new(),
        }
    }

    fn send(&mut self, client: usize, args: &[&[u8]]) {
        let raw = request(args);
        let Ok(Parsed::Request(parsed)) = self.parser.parse(&raw) else {
            panic!("an incomplete request");
        };
        let thread = client % self.threads.len();
        let queue = &mut self.queues[client];
        self.threads[thread].dispatch(client as u32, queue, parsed, &raw);
    }

    /// Thread `from` hands over what it has for `to`.
    fn hand_over(&mut self, from: usize, to: usize) -> bool {
        let batch = std::mem::take(self.threads[from].outgoing_mut(to));
        let any = !batch.is_empty();
        if any {
            self.rings[from][to].push_back(batch);
        }
        any
    }

    /// Thread `to` processes the next batch of `from`.
    fn process(&mut self, from: usize, to: usize) -> bool {
        let Some(mut batch) = self.rings[from][to].pop_front() else {
            return false;
        };
        let queues = &mut self.queues;
        self.threads[to].receive(from, &mut batch, |ticket, body| {
            queues[ticket.conn as usize].complete(ticket.slot, body);
        });
        true
    }

    fn deliver(&mut self, from: usize, to: usize) {
        self.hand_over(from, to);
        while self.process(from, to) {}
    }

    /// Delivers everything until there is nothing left to deliver.
    fn settle(&mut self) {
        let mut moved = true;
        while moved {
            moved = false;
            for from in 0..self.threads.len() {
                for to in (0..self.threads.len()).filter(|&to| to != from) {
                    moved |= self.hand_over(from, to);
                    while self.process(from, to) {}
                }
            }
        }
    }

    fn take(&mut self, client: usize) -> Vec<u8> {
        std::mem::take(self.queues[client].ready_mut())
    }

    /// The reply to a command that is sent while nothing else is under way.
    fn call(&mut self, client: usize, args: &[&[u8]]) -> String {
        self.send(client, args);
        self.settle();
        String::from_utf8(self.take(client)).unwrap()
    }

    /// Sends `commands` between `MULTI` and `EXEC`.
    fn send_transaction(&mut self, client: usize, commands: &[Vec<&[u8]>]) {
        self.send(client, &[b"MULTI"]);
        for command in commands {
            self.send(client, command);
        }
        self.send(client, &[b"EXEC"]);
    }

    /// What `EXEC` answers, after the replies to the commands that were
    /// queued.
    fn take_transaction(&mut self, client: usize, commands: usize) -> String {
        let reply = String::from_utf8(self.take(client)).unwrap();
        let queued = [OK, &"+QUEUED\r\n".repeat(commands)].concat();
        reply.strip_prefix(&queued).expect(&reply).to_owned()
    }

    fn store(&self, shard: usize) -> &Checked {
        self.threads[shard].store()
    }

    fn has(&self, key: &[u8]) -> bool {
        let shard = shard_of(key, self.threads.len());
        self.store(shard).has(key)
    }

    fn evicted(&self) -> u64 {
        let stores = self.threads.iter().map(Dispatcher::store);
        stores.map(|s| s.eviction_stats().evicted_keys).sum()
    }

    /// Nothing is left of any command: no reservation, no key held.
    fn assert_idle(&self) {
        for thread in &self.threads {
            assert!(thread.ordered_idle());
            assert!(thread.store().held.is_empty(), "keys are still held");
        }
    }

    /// Writes keys of `shard` from a client on its own thread, `bytes` of
    /// them in all. Returns how many were refused.
    fn flood(&mut self, shard: usize, tag: &str, bytes: usize) -> usize {
        let value = vec![b'f'; 4_000];
        let client = (0..self.queues.len())
            .find(|client| client % self.threads.len() == shard)
            .unwrap();
        let mut refused = 0;
        for key in keys_on(shard, self.threads.len(), tag).take(bytes / 4_000) {
            self.send(client, &[b"SET", &key, &value]);
            let reply = self.take(client);
            refused += usize::from(reply != b"+OK\r\n");
        }
        refused
    }

    /// Writes a value to `shard`, next to one on the other of two shards,
    /// for which everything else has to go.
    fn fill(&mut self, shard: usize) {
        let (here, there) = (key_on(shard, "all"), key_on(1 - shard, "all"));
        let mut all = vec![b'a'; USABLE / 256 * 255];
        // The longest that is accepted leaves no room for another key.
        while self.call(shard, &[b"MSET", &here, &all, &there, b"1"]) != OK {
            all.truncate(all.len() - 4);
            assert!(all.len() > USABLE / 256 * 250);
        }
        assert_eq!(self.store(shard).len(), 1);
    }
}

/// Keys of `shard`, called after `tag`.
fn keys_on(shard: usize, threads: usize, tag: &str) -> impl Iterator<Item = Vec<u8>> {
    (0..)
        .map(move |n| format!("{tag}:{n}").into_bytes())
        .filter(move |key| shard_of(key, threads) == shard)
}

fn key_on(shard: usize, tag: &str) -> Vec<u8> {
    keys_on(shard, 2, tag).next().unwrap()
}

/// Two threads with a client each, and both shards full.
fn full(policy: EvictionPolicy) -> Net {
    let mut net = Net::new(2, 2, policy);
    for shard in 0..2 {
        net.flood(shard, "old", 2 * LIMIT);
    }
    net
}

const OK: &str = "+OK\r\n";

fn is_oom(reply: &str) -> bool {
    reply.starts_with("-OOM ")
}

#[test]
fn a_full_shard_makes_room_for_a_command_across_shards() {
    let mut net = full(EvictionPolicy::AllKeysClock);
    for round in 0..50 {
        let value = vec![b'v'; 20_000];
        let tag = format!("m{round}");
        let keys: Vec<_> = (0..2)
            .flat_map(|shard| keys_on(shard, 2, &tag).take(5))
            .collect();
        let evicted = net.evicted();
        for name in [&b"MSET"[..], b"MSETNX"] {
            let mut args = vec![name];
            args.extend(keys.iter().flat_map(|key| [&key[..], &value]));
            let reply = net.call(round % 2, &args);
            let expected = if name == b"MSET" { OK } else { ":0\r\n" };
            assert_eq!(reply, expected, "round {round}");
        }
        // Both commands need 100 kB on each shard, where the keys have 4 kB
        // each. When the pairs are written the shard can evict up to a
        // segment ahead, as for any write.
        assert!(keys.iter().all(|key| net.has(key)), "round {round}");
        let gone = net.evicted() - evicted;
        assert!(gone <= 2 * 2 * (30 + 262), "{gone} keys evicted");
    }
    assert!(net.evicted() > 1_000);
    net.assert_idle();
}

/// With `noeviction` the rule is the one it always was.
#[test]
fn a_full_shard_without_a_policy_refuses() {
    let mut net = full(EvictionPolicy::NoEviction);
    let value = vec![b'v'; 20_000];
    let (a, b) = (key_on(0, "a"), key_on(1, "b"));
    let reply = net.call(0, &[b"MSET", &a, &value, &b, &value]);
    assert!(is_oom(&reply), "{reply}");
    assert!(!net.has(&a) && !net.has(&b));
    assert_eq!(net.evicted(), 0);
    net.assert_idle();
}

#[test]
fn what_cannot_be_made_room_for_is_refused() {
    // No key has a time limit, so none may go.
    let mut net = full(EvictionPolicy::VolatileClock);
    let value = vec![b'v'; 20_000];
    let (a, b) = (key_on(0, "a"), key_on(1, "b"));
    let reply = net.call(0, &[b"MSET", &a, &value, &b, &value]);
    assert!(is_oom(&reply), "{reply}");
    assert_eq!(net.evicted(), 0);
    net.assert_idle();

    // More than a shard holds: nothing is evicted for it on that shard.
    let mut net = full(EvictionPolicy::AllKeysClock);
    let huge = vec![b'h'; USABLE + 1];
    let before = net.store(1).len();
    for name in [&b"MSET"[..], b"MSETNX"] {
        let reply = net.call(0, &[name, &a, b"1", &b, &huge]);
        assert!(is_oom(&reply), "{reply}");
        assert!(!net.has(&a) && !net.has(&b));
        net.assert_idle();
    }
    assert_eq!(net.store(1).len(), before);
}

/// An `MSET` that replaces most of what a shard holds may evict the old
/// values: they would otherwise keep it from ever being accepted.
#[test]
fn a_command_can_replace_most_of_a_shard() {
    let mut net = full(EvictionPolicy::AllKeysClock);
    let big = vec![b'b'; 3 * MIB];
    let (a, b) = (key_on(0, "a"), key_on(1, "b"));
    for round in 0..5 {
        let reply = net.call(round % 2, &[b"MSET", &a, &big, &b, b"1"]);
        assert_eq!(reply, OK, "round {round}");
        assert!(net.has(&a) && net.has(&b));
    }
    net.assert_idle();
}

/// Shard 1 has accepted a command of thread 0 and then everything else on
/// it is replaced twice over, before the command has run there.
#[test]
fn a_reserved_key_stays_until_the_command_has_run() {
    for name in ["MGET", "EXISTS", "DEL", "MSET", "MSETNX"] {
        let mut net = full(EvictionPolicy::AllKeysClock);
        let (near, far) = (key_on(0, "near"), key_on(1, "far"));
        let reply = net.call(0, &[b"MSET", &near, b"old", &far, b"old"]);
        assert_eq!(reply, OK);
        let value = vec![b'v'; MIB];
        let mut args = vec![name.as_bytes()];
        for key in [&near, &far] {
            args.push(key);
            if name.starts_with("MSET") {
                args.push(&value);
            }
        }
        net.send(0, &args);
        net.deliver(0, 1);
        // Accepted, and thread 0 does not know yet.
        assert!(net.store(1).held.contains_key(&far), "{name}");
        let evicted = net.evicted();
        assert_eq!(net.flood(1, "new", 2 * LIMIT), 0, "{name}");
        assert!(net.evicted() - evicted > 2_000, "{name}");
        assert!(net.has(&far), "{name}");
        // Decided, and the message to run has not arrived.
        net.deliver(1, 0);
        let reply = String::from_utf8(net.take(0)).unwrap();
        let expected = match name {
            "MGET" => "*2\r\n$3\r\nold\r\n$3\r\nold\r\n",
            "EXISTS" | "DEL" => ":2\r\n",
            "MSET" => OK,
            _ => ":0\r\n",
        };
        assert_eq!(reply, expected, "{name}");
        assert_eq!(net.flood(1, "newer", 2 * LIMIT), 0, "{name}");
        assert!(net.has(&far), "{name}");
        net.settle();
        net.assert_idle();
        assert_eq!(net.has(&far), name != "DEL", "{name}");
        if name == "MSET" {
            assert_eq!(net.store(1).peek(&far, 0), Some(&value[..]));
        }
        // A key like any other again.
        net.fill(1);
        assert!(!net.has(&far), "{name}");
    }
}

/// Writes a hash of `fields` fields with values of 1,000 bytes, one by one.
fn write_hash(net: &mut Net, client: usize, key: &[u8], fields: usize) {
    for field in 0..fields {
        let field = format!("field:{field}");
        let reply = net.call(client, &[b"HSET", key, field.as_bytes(), &[b'h'; 1_000]]);
        assert_eq!(reply, ":1\r\n", "{field}");
    }
}

/// A hash is never evicted, named by a command across shards or not, and
/// it is whole as long as it is there.
#[test]
fn a_hash_stays_whole_next_to_commands_across_shards() {
    for name in ["EXISTS", "DEL", "MSET", "MSETNX"] {
        // One item, and many.
        for fields in [3, 500] {
            let case = format!("{name}, {fields} fields");
            let mut net = full(EvictionPolicy::AllKeysClock);
            let (near, far, other) = (key_on(0, "near"), key_on(1, "far"), key_on(1, "other"));
            let evicted = net.evicted();
            write_hash(&mut net, 1, &far, fields);
            write_hash(&mut net, 0, &other, fields);
            if fields > 3 {
                assert!(net.evicted() > evicted, "{case}: strings make room");
            }
            let mut args = vec![name.as_bytes()];
            for key in [&near, &far] {
                args.push(key);
                if name.starts_with("MSET") {
                    args.push(b"new");
                }
            }
            net.send(0, &args);
            net.deliver(0, 1);
            assert!(net.store(1).held.contains_key(&far), "{case}");
            assert_eq!(net.flood(1, "new", 2 * LIMIT), 0, "{case}");
            net.deliver(1, 0);
            assert_eq!(net.flood(1, "newer", 2 * LIMIT), 0, "{case}");
            assert!(net.has(&far), "{case}");
            net.settle();
            let reply = String::from_utf8(net.take(0)).unwrap();
            let expected = match name {
                "EXISTS" | "DEL" => ":1\r\n",
                "MSET" => OK,
                _ => ":0\r\n",
            };
            assert_eq!(reply, expected, "{case}");
            net.assert_idle();
            let all = format!(":{fields}\r\n");
            match name {
                "DEL" => assert!(!net.has(&far), "{case}"),
                "MSET" => assert_eq!(net.call(0, &[b"GET", &far]), "$3\r\nnew\r\n", "{case}"),
                _ => assert_eq!(net.call(0, &[b"HLEN", &far]), all, "{case}"),
            }
            // The one no command named, after the shard has been replaced
            // several times over.
            assert_eq!(net.call(0, &[b"HLEN", &other]), all, "{case}");
        }
    }
}

/// Writes to a hash evict strings next to what is promised and do not use
/// it. Where there is nothing but hashes, a command across shards is
/// refused as without a policy.
#[test]
fn hash_writes_make_room_next_to_what_is_promised() {
    let mut net = full(EvictionPolicy::AllKeysClock);
    let (near, far, hash) = (key_on(0, "near"), key_on(1, "far"), key_on(1, "hash"));
    let big = vec![b'b'; 3 * MIB];
    net.send(0, &[b"MSET", &near, b"1", &far, &big]);
    net.deliver(0, 1);
    // 3 of 5 MiB are promised.
    let (mut stored, mut refused) = (0, 0);
    let value = [b'h'; 1_000];
    while refused < 10 {
        let field = format!("field:{}", stored + refused);
        net.send(1, &[b"HSET", &hash, field.as_bytes(), &value]);
        let reply = String::from_utf8(net.take(1)).unwrap();
        if reply == ":1\r\n" {
            stored += 1;
        } else {
            assert!(is_oom(&reply), "{reply}");
            refused += 1;
        }
        assert!(stored * 1_000 < 2 * MIB, "{stored} fields next to the pair");
    }
    assert!(stored * 1_000 > 3 * MIB / 2, "{stored} fields");
    net.settle();
    assert_eq!(net.take(0), OK.as_bytes());
    assert_eq!(net.store(1).peek(&far, 0), Some(&big[..]));
    assert_eq!(
        net.call(1, &[b"HLEN", &hash]),
        format!(":{stored}\r\n").as_str()
    );
    net.assert_idle();

    // Now the pair may go and the hash can have its room, until the shard
    // holds nothing else.
    for field in 0.. {
        let field = format!("more:{field}");
        let reply = net.call(1, &[b"HSET", &hash, field.as_bytes(), &value]);
        if reply != ":1\r\n" {
            assert!(is_oom(&reply), "{reply}");
            break;
        }
        stored += 1;
    }
    assert!(!net.has(&far));
    let reply = net.call(0, &[b"MSET", &near, &value, &far, &vec![b'b'; MIB]]);
    assert!(is_oom(&reply), "{reply}");
    assert_eq!(
        net.call(1, &[b"HLEN", &hash]),
        format!(":{stored}\r\n").as_str()
    );
    net.assert_idle();
}

/// What a command was promised is not used by plain writes, which make
/// their own room or are refused.
#[test]
fn plain_writes_make_room_next_to_what_is_promised() {
    let mut net = full(EvictionPolicy::AllKeysClock);
    let (near, far) = (key_on(0, "near"), key_on(1, "far"));
    let counter = key_on(1, "counter");
    assert_eq!(net.call(1, &[b"SET", &counter, b"41"]), OK);
    let big = vec![b'b'; 3 * MIB];
    net.send(0, &[b"MSET", &near, b"1", &far, &big]);
    net.deliver(0, 1);
    // 3 of 5 MiB are promised.
    let half = vec![b'h'; MIB];
    let most = vec![b'm'; 5 * MIB / 2];
    let (x, y) = (key_on(1, "x"), key_on(1, "y"));
    net.send(1, &[b"INCR", &counter]);
    assert_eq!(net.take(1), b":42\r\n");
    net.send(1, &[b"SET", &x, &half]);
    assert_eq!(net.take(1), OK.as_bytes());
    net.send(1, &[b"MSET", &x, &half, &y, b"1"]);
    assert_eq!(net.take(1), OK.as_bytes());
    net.send(1, &[b"SET", &y, &most]);
    let reply = String::from_utf8(net.take(1)).unwrap();
    assert!(is_oom(&reply), "{reply}");
    // The same from another thread.
    net.send(0, &[b"SET", &y, &half]);
    net.send(0, &[b"SET", &y, &most]);
    net.settle();
    let reply = String::from_utf8(net.take(0)).unwrap();
    let (first, second) = reply.split_at(2 * OK.len());
    assert_eq!(first, [OK, OK].concat());
    assert!(is_oom(second), "{second}");
    assert_eq!(net.store(1).peek(&far, 0), Some(&big[..]));
    net.assert_idle();
}

/// Shard 0 refuses; shard 1 has accepted by then and lets the keys go.
#[test]
fn a_withdrawn_command_lets_its_keys_go() {
    let mut net = full(EvictionPolicy::AllKeysClock);
    let (near, far) = (key_on(0, "near"), key_on(1, "far"));
    assert_eq!(net.call(0, &[b"SET", &far, b"old"]), OK);
    let huge = vec![b'h'; USABLE + 1];
    net.send(1, &[b"MSET", &near, &huge, &far, b"new"]);
    assert!(net.store(1).held.contains_key(&far));
    net.settle();
    let reply = String::from_utf8(net.take(1)).unwrap();
    assert!(is_oom(&reply), "{reply}");
    assert_eq!(net.store(1).peek(&far, 0), Some(&b"old"[..]));
    net.assert_idle();
    net.fill(1);
    assert!(!net.has(&far));
}

const ABORTED: &str = "-EXECABORT Transaction discarded because of: OOM ";

/// What a transaction writes is all there for its later commands and
/// afterwards, on one shard and on two, sent from the thread of the shard or
/// from the other one.
#[test]
fn a_full_shard_makes_room_for_a_transaction() {
    let mut net = full(EvictionPolicy::AllKeysClock);
    let value = vec![b'v'; 20_000];
    for round in 0..60 {
        let tag = format!("t{round}");
        let shards = [0..1, 1..2, 0..2][round % 3].clone();
        let keys: Vec<_> = shards
            .flat_map(|shard| keys_on(shard, 2, &tag).take(10))
            .collect();
        let mut commands: Vec<Vec<&[u8]>> = Vec::new();
        commands.extend(keys.iter().map(|key| vec![&b"SET"[..], key, &value]));
        let mut exists = vec![&b"EXISTS"[..]];
        exists.extend(keys.iter().map(|key| &key[..]));
        commands.push(exists);
        net.send_transaction(round / 3 % 2, &commands);
        net.settle();
        let expected = format!(
            "*{}\r\n{}:{}\r\n",
            commands.len(),
            OK.repeat(keys.len()),
            keys.len()
        );
        let reply = net.take_transaction(round / 3 % 2, commands.len());
        assert_eq!(reply, expected, "round {round}");
        assert!(keys.iter().all(|key| net.has(key)), "round {round}");
        net.assert_idle();
    }
    assert!(net.evicted() > 1_000);
}

/// A hash that is written field by field is made room for as often as it
/// takes, and is there as a whole. What is counted for it is of the size of
/// the hash, not of all its states one after the other.
#[test]
fn a_full_shard_makes_room_for_a_hash_that_grows_in_a_transaction() {
    const FIELDS: usize = 5_000;
    for client in 0..2 {
        let mut net = full(EvictionPolicy::AllKeysClock);
        let (hash, other) = (key_on(1, "hash"), key_on(0, "other"));
        let names: Vec<String> = (0..FIELDS).map(|n| format!("field:{n}")).collect();
        for across in [false, true] {
            let mut commands: Vec<Vec<&[u8]>> = Vec::new();
            commands.extend(
                names
                    .iter()
                    .map(|name| vec![&b"HINCRBY"[..], &hash, name.as_bytes(), b"7"]),
            );
            if across {
                commands.push(vec![b"SET", &other, b"1"]);
            }
            commands.push(vec![b"HLEN", &hash]);
            let before = net.store(1).len();
            net.send_transaction(client, &commands);
            net.settle();
            let reply = net.take_transaction(client, commands.len());
            let number = if across { ":14\r\n" } else { ":7\r\n" };
            assert_eq!(reply.matches(number).count(), FIELDS);
            assert!(reply.ends_with(&format!(":{FIELDS}\r\n")), "{across}");
            assert!(
                net.store(1).len() > before / 2,
                "{} of {before} keys are left",
                net.store(1).len()
            );
            net.assert_idle();
        }
    }
}

/// The same for a list that grows at both ends and loses elements on the way.
#[test]
fn a_full_shard_makes_room_for_a_list_that_grows_in_a_transaction() {
    const ROUNDS: usize = 2_000;
    let element = [b'e'; 20];
    let list = key_on(1, "list");
    for client in 0..2 {
        let mut net = full(EvictionPolicy::AllKeysClock);
        let mut commands: Vec<Vec<&[u8]>> = Vec::new();
        for _ in 0..ROUNDS {
            commands.push(vec![b"RPUSH", &list, &element]);
            commands.push(vec![b"LPUSH", &list, &element, &element]);
            commands.push(vec![b"RPOP", &list]);
        }
        let before = net.store(1).len();
        net.send_transaction(client, &commands);
        net.settle();
        let reply = net.take_transaction(client, commands.len());
        assert_eq!(reply.matches("\r\n$20\r\n").count(), ROUNDS);
        assert!(!reply.contains("\r\n-"), "a push was refused");
        assert_eq!(
            net.call(client, &[b"LLEN", &list]),
            format!(":{}\r\n", 2 * ROUNDS)
        );
        let after = net.store(1).len();
        assert!(after > before / 2, "{after} of {before} keys are left");
        net.assert_idle();
    }
}

/// The same for a sorted set whose members get their scores by increments, in
/// no order, so that what it writes is all over the set.
#[test]
fn a_full_shard_makes_room_for_a_sorted_set_that_grows_in_a_transaction() {
    const MEMBERS: usize = 3_000;
    let set = key_on(1, "sorted");
    let names: Vec<String> = (0..MEMBERS).map(|n| format!("member:{n}")).collect();
    let scores: Vec<String> = (0..MEMBERS)
        .map(|n| (n * 7919 % 1009).to_string())
        .collect();
    for client in 0..2 {
        let mut net = full(EvictionPolicy::AllKeysClock);
        let mut commands: Vec<Vec<&[u8]>> = Vec::new();
        for (at, (name, score)) in names.iter().zip(&scores).enumerate() {
            let (name, score) = (name.as_bytes(), score.as_bytes());
            commands.push(vec![b"ZINCRBY", &set, score, name]);
            if at % 3 == 0 {
                commands.push(vec![b"ZADD", &set, b"2000.5", name]);
            }
        }
        let before = net.store(1).len();
        net.send_transaction(client, &commands);
        net.settle();
        let reply = net.take_transaction(client, commands.len());
        assert!(!reply.contains("\r\n-"), "a write was refused");
        assert_eq!(
            net.call(client, &[b"ZCARD", &set]),
            format!(":{MEMBERS}\r\n")
        );
        let after = net.store(1).len();
        assert!(after > before / 2, "{after} of {before} keys are left");
        net.assert_idle();
    }
}

/// A transaction that needs more than a shard may make free does nothing,
/// and nothing is evicted for it there.
#[test]
fn a_transaction_that_finds_no_room_does_nothing() {
    let (a, b) = (key_on(0, "a"), key_on(1, "b"));
    let huge = vec![b'h'; USABLE + 1];
    let value = vec![b'v'; 20_000];
    for (policy, big) in [
        (EvictionPolicy::AllKeysClock, &huge),
        (EvictionPolicy::VolatileClock, &value),
        (EvictionPolicy::NoEviction, &value),
    ] {
        let mut net = full(policy);
        let before = net.store(1).len();
        for first in [&a, &b] {
            for client in 0..2 {
                let commands: [Vec<&[u8]>; 2] = [vec![b"SET", first, b"1"], vec![b"SET", &b, big]];
                net.send_transaction(client, &commands);
                net.settle();
                let reply = net.take_transaction(client, 2);
                assert!(reply.starts_with(ABORTED), "{reply}");
                assert!(!net.has(&a) && !net.has(&b), "{policy:?}");
                net.assert_idle();
            }
        }
        assert_eq!(net.store(1).len(), before, "{policy:?}");
    }
}

/// As [`a_reserved_key_stays_until_the_command_has_run`], for the keys that
/// a transaction reads and those it writes.
#[test]
fn the_keys_of_a_transaction_stay_until_it_has_run() {
    let mut net = full(EvictionPolicy::AllKeysClock);
    let (near, far) = (key_on(0, "near"), key_on(1, "far"));
    let counter = key_on(1, "counter");
    let reply = net.call(0, &[b"MSET", &near, b"1", &far, b"old", &counter, b"41"]);
    assert_eq!(reply, OK);
    let commands: [Vec<&[u8]>; 3] = [
        vec![b"INCR", &counter],
        vec![b"INCR", &near],
        vec![b"GET", &far],
    ];
    net.send_transaction(0, &commands);
    net.deliver(0, 1);
    for (tag, back) in [("new", true), ("newer", false)] {
        assert!(net.store(1).held.contains_key(&far), "{tag}");
        let evicted = net.evicted();
        assert_eq!(net.flood(1, tag, 2 * LIMIT), 0, "{tag}");
        assert!(net.evicted() - evicted > 2_000, "{tag}");
        assert!(net.has(&far) && net.has(&counter), "{tag}");
        if back {
            net.deliver(1, 0);
        }
    }
    net.settle();
    let reply = net.take_transaction(0, 3);
    assert_eq!(reply, "*3\r\n:42\r\n:2\r\n$3\r\nold\r\n");
    net.assert_idle();
    net.fill(1);
    assert!(!net.has(&far) && !net.has(&counter));
}

/// The replies in `stream`, each as the values it has: one for a single
/// line, one per element of an array.
fn replies(mut stream: &[u8]) -> Vec<Vec<Option<Vec<u8>>>> {
    fn line<'s>(stream: &mut &'s [u8]) -> &'s [u8] {
        let end = stream.windows(2).position(|two| two == b"\r\n").unwrap();
        let line = &stream[..end];
        *stream = &stream[end + 2..];
        line
    }
    fn number(line: &[u8]) -> usize {
        std::str::from_utf8(&line[1..]).unwrap().parse().unwrap()
    }
    fn value(stream: &mut &[u8]) -> Option<Vec<u8>> {
        let head = line(stream);
        if head == b"$-1" {
            return None;
        }
        if head[0] != b'$' {
            return Some(head.to_vec());
        }
        let value = stream[..number(head)].to_vec();
        *stream = &stream[value.len() + 2..];
        Some(value)
    }
    let mut replies = Vec::new();
    while !stream.is_empty() {
        let count = if stream[0] == b'*' {
            number(line(&mut stream))
        } else {
            1
        };
        replies.push((0..count).map(|_| value(&mut stream)).collect());
    }
    replies
}

/// Clients write, read and delete groups of keys, each only as a whole, with
/// one command or a transaction, and single keys on top, in a random order of
/// messages. Keys of a group can be evicted one by one, so a reader may miss
/// some; but it never sees values of two writes. Each client also has a hash of its own, which never loses
/// a field. Returns how many commands were refused, and how many keys
/// evicted.
fn run(seed: u64, policy: EvictionPolicy) -> (usize, u64) {
    const GROUPS: usize = 30;
    const COMMANDS: usize = 2_500;
    let mut rng = Rng::new(seed);
    let threads = rng.between(2, 4);
    let clients = rng.between(2, 6);
    let mut net = Net::new(threads, clients, policy);
    // An `MSET` that finds no room and has all its keys on one shard can
    // have stored some: there are none of those where writes are refused.
    let whole = |group: &Vec<Vec<u8>>| {
        let first = shard_of(&group[0], threads);
        policy == EvictionPolicy::AllKeysClock
            || group.iter().any(|key| shard_of(key, threads) != first)
    };
    let groups: Vec<Vec<Vec<u8>>> = (0..)
        .map(|group| {
            (0..rng.between(2, 6))
                .map(|key| format!("group:{group}:{key}").into_bytes())
                .collect()
        })
        .filter(whole)
        .take(GROUPS)
        .collect();
    // The commands of each client that are not answered: their names, and
    // the fields they write.
    let mut sent: Vec<VecDeque<(&str, usize)>> = vec![VecDeque::new(); clients];
    let mut hashes: Vec<HashSet<usize>> = vec![HashSet::new(); clients];
    let (mut commands, mut refused) = (0, 0);
    loop {
        let senders: Vec<usize> = (0..clients)
            .filter(|&c| commands < COMMANDS && sent[c].len() < 3)
            .collect();
        let pairs = (0..threads).flat_map(|from| (0..threads).map(move |to| (from, to)));
        let mut ways = Vec::new();
        for (from, to) in pairs.filter(|(from, to)| from != to) {
            if !net.threads[from].outgoing_mut(to).is_empty() {
                ways.push((from, to, true));
            }
            if !net.rings[from][to].is_empty() {
                ways.push((from, to, false));
            }
        }
        if senders.is_empty() && ways.is_empty() {
            break;
        }
        let choice = rng.below(senders.len() + ways.len());
        if let Some(&client) = senders.get(choice) {
            commands += 1;
            let group = &groups[rng.below(GROUPS)];
            let mut value = format!("<{commands}>").into_bytes();
            value.resize(rng.between(20, 60_000), b'.');
            let name = match rng.below(24) {
                0..4 => "MSET",
                4..8 => "MGET",
                8 => "DEL",
                9 => "EXISTS",
                10 => "MSETNX",
                11 => "GET",
                12..14 => "HSET",
                14 => "HLEN",
                // Transactions: a `GET` of each key, behind a `SET` or not.
                15..17 => "GETS",
                17..19 => "SETS",
                _ => "SET",
            };
            if matches!(name, "GETS" | "SETS") {
                let mut commands: Vec<Vec<&[u8]>> = Vec::new();
                if name == "SETS" {
                    commands.extend(group.iter().map(|key| vec![&b"SET"[..], key, &value]));
                }
                commands.extend(group.iter().map(|key| vec![&b"GET"[..], key]));
                net.send_transaction(client, &commands);
                sent[client].extend(std::iter::repeat_n(("MULTI", 0), 1 + commands.len()));
                sent[client].push_back((name, 0));
            } else {
                let single = format!("single:{commands}").into_bytes();
                let hash = format!("hash:{client}").into_bytes();
                let number = rng.below(200);
                let field = format!("field:{number}").into_bytes();
                let mut args = vec![name.as_bytes()];
                match name {
                    "HSET" => args.extend([&hash[..], &field, &value[..value.len().min(3_000)]]),
                    "HLEN" => args.push(&hash),
                    "SET" => args.extend([&single[..], &value]),
                    "GET" => args.push(&group[0]),
                    _ => {
                        for key in group {
                            args.push(key);
                            if name.starts_with("MSET") {
                                args.push(&value);
                            }
                        }
                    }
                }
                net.send(client, &args);
                sent[client].push_back((name, number));
            }
        } else {
            let (from, to, full) = ways[choice - senders.len()];
            if full {
                net.hand_over(from, to);
            } else {
                net.process(from, to);
            }
        }
        if rng.below(8) == 0 {
            net.threads[rng.below(threads)].clean(16 * 1024);
        }
        for (client, sent) in sent.iter_mut().enumerate() {
            for reply in replies(&net.take(client)) {
                let (name, field) = sent.pop_front().expect("a reply nobody waits for");
                let first = reply[0].as_deref().unwrap_or_default();
                if first.starts_with(b"-") {
                    let expected = match name {
                        "GETS" | "SETS" => ABORTED,
                        _ => "-OOM ",
                    };
                    assert!(
                        first.starts_with(expected.as_bytes()),
                        "seed {seed}: {name}"
                    );
                    refused += 1;
                } else if name == "SETS" {
                    let (set, got) = reply.split_at(reply.len() / 2);
                    assert!(set.iter().all(|one| *one == Some(b"+OK".to_vec())));
                    assert!(
                        got[0].is_some() && got.iter().all(|value| *value == got[0]),
                        "seed {seed}: a transaction does not find what it wrote"
                    );
                } else if name == "HSET" {
                    let new = hashes[client].insert(field);
                    let expected = format!(":{}", usize::from(new));
                    assert_eq!(first, expected.as_bytes(), "seed {seed}: field {field}");
                } else if name == "HLEN" {
                    let expected = format!(":{}", hashes[client].len());
                    assert_eq!(
                        first,
                        expected.as_bytes(),
                        "seed {seed}: a hash has changed"
                    );
                } else if matches!(name, "MGET" | "GETS") {
                    let mut seen = reply.iter().flatten();
                    let one = seen.next();
                    assert!(
                        seen.all(|value| Some(value) == one),
                        "seed {seed}: values of two writes"
                    );
                }
            }
        }
    }
    assert!(sent.iter().all(VecDeque::is_empty), "seed {seed}");
    for (client, hash) in hashes.iter().enumerate() {
        let reply = net.call(client, &[b"HLEN", format!("hash:{client}").as_bytes()]);
        assert_eq!(reply, format!(":{}\r\n", hash.len()), "seed {seed}");
    }
    net.assert_idle();
    (refused, net.evicted())
}

#[test]
fn full_shards_refuse_nothing_and_tear_nothing() {
    let (mut evicted, seeds) = (0, 60);
    for seed in 0..seeds {
        let did = run(seed, EvictionPolicy::AllKeysClock);
        assert_eq!(did.0, 0, "seed {seed}: refused");
        evicted += did.1;
    }
    assert!(evicted > 100 * seeds, "{evicted} keys evicted");
}

#[test]
fn full_shards_that_may_not_evict_tear_nothing() {
    for policy in [EvictionPolicy::NoEviction, EvictionPolicy::VolatileClock] {
        let mut refused = 0;
        for seed in 1_000..1_015 {
            let did = run(seed, policy);
            assert_eq!(did.1, 0, "seed {seed}: evicted");
            refused += did.0;
        }
        assert!(refused > 100, "{refused} refused");
    }
}
