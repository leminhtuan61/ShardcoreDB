//! The rules that keep the copies of a replicated shard the same: what
//! time the store goes by, and what happens at the memory limit.
//!
//! The dispatchers run without threads and without I/O, as in
//! `replicated.rs`, but on the storage engine, with its expiry sweep, its
//! log cleaner and its memory limit. The bytes a shard wants in its log are
//! kept, so that another copy of the shard can be started from them the
//! way a server starts from its log files: that copy executes the same
//! entries, on a store of its own, at another moment and with its own
//! sweeps and cleaner steps in between.
//!
//! The store of a server thread needs io_uring, so the store here is the
//! storage engine behind [`Store`], which does what that one does for a
//! write of the log: it is stored whatever the memory limit says.

#![cfg(feature = "replication")]

mod common;

use common::script::Rng;
use shardcoredb::dispatch::replicated::{TIME_LAG_MS, Waiting};
use shardcoredb::dispatch::{Dispatcher, ServerStore, shard_of};
use shardcoredb::replies::ReplyQueue;
use shardcoredb_replication::group::silent;
use shardcoredb_replication::node::{NodeConfig, NodeView, ShardStatus};
use shardcoredb_replication::shard::{Output, Shard, ShardConfig};
use shardcoredb_resp::{Parsed, Parser, encode};
use shardcoredb_storage::{
    ApplyError, Engine, KeyExpiry, SetExpiry, SetOptions, SetOutcome, ShardStore, StoreError, Sweep,
};

const START_MS: u64 = 1_700_000_000_000;
const MIB: usize = 1 << 20;
const OOM: &str = "-OOM the shard is out of memory\r\n";

/// The storage engine as the store of a replicated shard.
struct Store {
    engine: Engine,
    /// The writes are those of a log.
    applies: bool,
    exhausted: bool,
}

impl Store {
    fn applied<T>(&mut self, result: Result<T, ApplyError>) -> Result<T, StoreError> {
        result.map_err(|error| match error {
            ApplyError::KeyTooLong => StoreError::KeyTooLong,
            ApplyError::ValueTooLong => StoreError::ValueTooLong,
            ApplyError::Exhausted => {
                self.exhausted = true;
                StoreError::OutOfMemory
            }
        })
    }
}

impl ShardStore for Store {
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
        match self.engine.set(key, value, options, now_ms) {
            Err(StoreError::OutOfMemory) if self.applies => {
                let applied = self.engine.apply_set(key, value, options, now_ms, |_| {});
                self.applied(applied)
            }
            result => result,
        }
    }

    fn del(&mut self, key: &[u8], now_ms: u64) -> bool {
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
        match self.engine.set_expiry(key, expiry, now_ms) {
            Err(StoreError::OutOfMemory) if self.applies => {
                let applied = self.engine.apply_set_expiry(key, expiry, now_ms, |_| {});
                self.applied(applied)
            }
            result => result,
        }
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

// Never used: a replicated shard refuses the commands on collections.
common::collections::collections_of_field!(Store, engine);

impl ServerStore for Store {
    fn clean(&mut self, budget: usize, now_ms: u64) -> bool {
        self.engine.clean(budget, now_ms).pending
    }

    fn peek(&self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        self.engine.peek(key, now_ms)
    }

    fn peek_expiry(&self, key: &[u8], now_ms: u64) -> KeyExpiry {
        self.engine.peek_expiry(key, now_ms)
    }

    fn apply_writes(&mut self) {
        self.applies = true;
    }

    fn exhausted(&self) -> bool {
        self.exhausted
    }

    fn free_bytes(&self) -> usize {
        self.engine.free_bytes()
    }

    fn set_need(&self, key_len: usize, value_len: usize, expiry: SetExpiry) -> usize {
        self.engine.set_need(key_len, value_len, expiry)
    }

    fn set_expiry_need(&self, key: &[u8], expiry: SetExpiry, now_ms: u64) -> usize {
        self.engine.set_expiry_need(key, expiry, now_ms)
    }
}

struct Thread {
    dispatcher: Dispatcher<Store>,
    out: Output<Waiting>,
    /// The file of the shard's log: everything the member wanted in it.
    log: Vec<u8>,
}

impl Thread {
    /// The thread of `shard` out of `shards`, whose store is `engine` and
    /// whose log file holds `log` (nothing: a new shard). The member is
    /// the only one of its group and hands out `apply_entries` committed
    /// entries per iteration.
    fn open(
        shard: usize,
        shards: usize,
        engine: Engine,
        mut log: Vec<u8>,
        apply_entries: usize,
    ) -> Self {
        let mut config = ShardConfig::new(NodeConfig::new(1, &[1], shards as u32), shard as u32);
        config.apply_entries = apply_entries;
        let (mut replica, start) = {
            let segments: Vec<&[u8]> = if log.is_empty() {
                Vec::new()
            } else {
                vec![&log]
            };
            Shard::open(config, None, &segments, &silent()).expect("the log reads")
        };
        assert_eq!(start.segment, 0);
        assert!(start.remove.is_empty());
        log.truncate(start.len as usize);
        log.extend_from_slice(&start.write);
        assert_eq!(log.len() as u64, start.end);
        replica.wal_synced(start.segment, start.end);
        let store = Store {
            engine,
            applies: false,
            exhausted: false,
        };
        let mut dispatcher = Dispatcher::new(shard, shards, store);
        dispatcher.replicate(replica);
        assert!(dispatcher.store().applies);
        Self {
            dispatcher,
            out: Output::new(),
            log,
        }
    }

    fn engine(&self) -> &Engine {
        &self.dispatcher.store().engine
    }

    fn applied_time(&self) -> u64 {
        self.dispatcher.applied_time().unwrap()
    }

    /// Sweep steps over `slots` slots and cleaner steps over `bytes` bytes
    /// of the log, as the event loop runs them between iterations.
    /// Returns the number of keys the sweep removed.
    fn upkeep(&mut self, slots: usize, bytes: usize) -> usize {
        let mut removed = 0;
        if slots > 0 {
            removed = self.dispatcher.sweep(slots).removed;
        }
        if bytes > 0 {
            self.dispatcher.clean(bytes);
        }
        removed
    }

    /// Sweeps the whole shard.
    fn sweep_all(&mut self) -> usize {
        (0..64).map(|_| self.upkeep(1 << 16, 0)).sum()
    }
}

/// A node that is alone in the group of each of its shards, with one
/// connection, to thread 0.
struct Node {
    threads: Vec<Thread>,
    view: NodeView,
    replies: ReplyQueue,
    parser: Parser,
    now_ms: u64,
}

impl Node {
    fn new(threads: Vec<Thread>) -> Self {
        let view = NodeView::new(threads.len() as u32);
        Self {
            threads,
            view,
            replies: ReplyQueue::new(),
            parser: Parser::new(),
            now_ms: START_MS,
        }
    }

    /// A new node of `threads` threads, each with `limit` bytes for its
    /// shard (0: no limit), that serves all its shards.
    fn start(threads: usize, limit: usize) -> Self {
        let mut node = Self::new(
            (0..threads)
                .map(|shard| Thread::open(shard, threads, engine(limit), Vec::new(), 1024))
                .collect(),
        );
        node.restore(|_| {});
        node
    }

    /// Ends an iteration of `thread`; returns whether it had anything to
    /// do. What it wants in its log is appended to the file and reported
    /// as synced.
    fn finish(&mut self, thread: usize) -> bool {
        let Thread {
            dispatcher,
            out,
            log,
        } = &mut self.threads[thread];
        let replies = &mut self.replies;
        dispatcher
            .finish_iteration(self.now_ms, out, |ticket, body| {
                assert_eq!(thread, 0, "a result for a thread without a connection");
                replies.complete(ticket.slot, body);
            })
            .expect("the log can be applied");
        if !out.wal.is_empty() {
            assert_eq!((out.wal_segment, out.wal_offset), (0, log.len() as u64));
            log.extend_from_slice(&out.wal);
        }
        let (segment, end) = (out.wal_segment, out.wal_end());
        dispatcher.replica_mut().unwrap().wal_synced(segment, end);
        !out.is_empty()
    }

    fn pass(&mut self, from: usize, to: usize) -> bool {
        let mut batch = std::mem::take(self.threads[from].dispatcher.outgoing_mut(to));
        if batch.is_empty() {
            return false;
        }
        let replies = &mut self.replies;
        self.threads[to]
            .dispatcher
            .receive(from, &mut batch, |ticket, body| {
                assert_eq!(to, 0, "a result for a thread without a connection");
                replies.complete(ticket.slot, body);
            });
        true
    }

    fn round(&mut self) -> bool {
        let mut busy = false;
        for thread in 0..self.threads.len() {
            busy |= self.finish(thread);
        }
        for from in 0..self.threads.len() {
            for to in (0..self.threads.len()).filter(|&to| to != from) {
                busy |= self.pass(from, to);
            }
        }
        busy
    }

    /// Rounds until nothing moves any more.
    fn settle(&mut self) {
        let mut quiet = 0;
        for _ in 0..100_000 {
            quiet = if self.round() { 0 } else { quiet + 1 };
            if quiet == 2 {
                return;
            }
        }
        panic!("the node does not come to rest");
    }

    /// Runs the node until every shard is served and has executed its
    /// log, with `between` after every iteration of a thread.
    fn restore(&mut self, mut between: impl FnMut(&mut Thread)) {
        for _ in 0..1_000_000 {
            let mut restored = true;
            for thread in 0..self.threads.len() {
                let more = self.threads[thread].out.more;
                let replica = self.threads[thread].dispatcher.replica_mut().unwrap();
                if replica.status() == ShardStatus::Serving && replica.backlog() == 0 && !more {
                    continue;
                }
                restored = false;
                if !more {
                    replica.tick(&self.view);
                }
                self.finish(thread);
                between(&mut self.threads[thread]);
            }
            if restored {
                return;
            }
        }
        panic!("the node does not come to serve its shards");
    }

    /// The connection sends a request.
    fn send(&mut self, argv: &[&[u8]]) {
        let mut raw = Vec::new();
        encode::command(&mut raw, argv.iter().copied());
        let Parsed::Request(request) = self.parser.parse(&raw).unwrap() else {
            panic!("incomplete request");
        };
        self.threads[0]
            .dispatcher
            .dispatch_replicated(0, &mut self.replies, request, &raw);
    }

    /// The replies the connection could be sent by now.
    fn replies(&mut self) -> String {
        String::from_utf8_lossy(&std::mem::take(self.replies.ready_mut())).into_owned()
    }

    /// Sends a request, lets the node come to rest and returns the reply.
    fn call(&mut self, argv: &[&[u8]]) -> String {
        self.send(argv);
        self.settle();
        self.replies()
    }

    /// Sends a request that the node carries out in part: it has no
    /// reply, and its connection is to be closed. The node goes on with a
    /// new connection.
    #[track_caller]
    fn call_cut_off(&mut self, argv: &[&[u8]]) {
        assert_eq!(self.call(argv), "");
        assert!(self.replies.is_aborted());
        self.replies = ReplyQueue::new();
    }
}

fn engine(limit: usize) -> Engine {
    if limit == 0 {
        Engine::new()
    } else {
        Engine::with_memory_limit(limit)
    }
}

/// `n` keys of shard `shard` out of `shards`, named after `tag`.
fn keys_of(tag: &str, shard: usize, shards: usize, n: usize) -> Vec<Vec<u8>> {
    (0..)
        .map(|i| format!("{tag}:{i:06}").into_bytes())
        .filter(|key| shard_of(key, shards) == shard)
        .take(n)
        .collect()
}

/// Sends `SET key value` for the keys, `pipeline` per iteration, until one
/// is refused, and then one at a time until one is refused that had the
/// shard to itself: the writes of a pipeline are promised a little more
/// than they take. Returns how many were stored.
fn fill(node: &mut Node, keys: &[Vec<u8>], value: &[u8], pipeline: usize) -> usize {
    let mut stored = 0;
    let mut pipeline = pipeline;
    while stored < keys.len() {
        let keys = &keys[stored..keys.len().min(stored + pipeline)];
        for key in keys {
            node.send(&[b"SET", key, value]);
        }
        node.settle();
        let replies = node.replies();
        let accepted = replies.matches("+OK\r\n").count();
        stored += accepted;
        if accepted < keys.len() {
            assert_eq!(
                replies,
                "+OK\r\n".repeat(accepted) + &OOM.repeat(keys.len() - accepted)
            );
            if pipeline == 1 {
                return stored;
            }
            pipeline = 1;
        }
    }
    panic!("the node never refused a write");
}

/// Fills the shard of `keys` with values of 1000 bytes and then with the
/// smallest there are, so that nothing fits any more. Returns how many of
/// the values of 1000 bytes were stored.
fn fill_up(node: &mut Node, keys: &[Vec<u8>]) -> usize {
    let stored = fill(node, keys, &[b'v'; 1000], 64);
    let shard = shard_of(&keys[0], node.threads.len());
    let small = keys_of("s", shard, node.threads.len(), 1000);
    fill(node, &small, b"", 1);
    stored
}

/// What a store holds for the keys at `now_ms`, to a reader.
fn contents(engine: &Engine, keys: &[Vec<u8>], now_ms: u64) -> Vec<(Option<Vec<u8>>, KeyExpiry)> {
    keys.iter()
        .map(|key| {
            (
                engine.peek(key, now_ms).map(<[u8]>::to_vec),
                engine.peek_expiry(key, now_ms),
            )
        })
        .collect()
}

const KEYS: usize = 4000;
const COUNTERS: usize = 40;

fn key(n: usize) -> Vec<u8> {
    format!("k{n}").into_bytes()
}

fn counter(n: usize) -> Vec<u8> {
    format!("c{n}").into_bytes()
}

/// A random command: mostly writes, with and without deadlines, a few of
/// which run out within the test, on keys that are written again and
/// again.
fn command(rng: &mut Rng) -> Vec<Vec<u8>> {
    let any = |rng: &mut Rng| key(rng.below(KEYS));
    let value = |rng: &mut Rng| {
        let len = if rng.below(25) == 0 {
            // Too large for the log.
            rng.between(4200, 9000)
        } else {
            rng.between(500, 3800)
        };
        vec![b'a' + (len % 26) as u8; len]
    };
    let number = |n: usize| n.to_string().into_bytes();
    let text = |text: &str| text.as_bytes().to_vec();
    match rng.below(100) {
        0..38 => vec![text("SET"), any(rng), value(rng)],
        38..50 => {
            let ms = number(rng.between(1, 3000));
            vec![text("SET"), any(rng), value(rng), text("PX"), ms]
        }
        50..53 => {
            let option = ["KEEPTTL", "NX", "XX"][rng.below(3)];
            vec![text("SET"), any(rng), value(rng), text(option)]
        }
        53..56 => {
            let seconds = number(rng.between(1, 3));
            vec![text("SETEX"), any(rng), seconds, value(rng)]
        }
        56..62 => vec![text("MSET"), any(rng), value(rng), any(rng), value(rng)],
        62..74 => vec![text("DEL"), any(rng), any(rng)],
        74..80 => {
            let name = ["INCR", "DECR"][rng.below(2)];
            vec![text(name), counter(rng.below(COUNTERS))]
        }
        80..84 => {
            let ms = number(rng.between(1, 2500));
            vec![text("PEXPIRE"), counter(rng.below(COUNTERS)), ms]
        }
        84..91 => {
            let ms = number(rng.between(1, 4000));
            let mut argv = vec![text("PEXPIRE"), any(rng), ms];
            if let Some(option) = ["NX", "XX", "GT", "LT"].get(rng.below(6)) {
                argv.push(text(option));
            }
            argv
        }
        91..94 => vec![text("PERSIST"), any(rng)],
        94..96 => vec![text("GET"), any(rng)],
        96..98 => vec![text("PTTL"), any(rng)],
        _ => vec![text("EXISTS"), any(rng), counter(rng.below(COUNTERS))],
    }
}

/// The storage engine's own property, that the contents of a shard follow
/// from the writes applied to it whatever the sweep and the cleaner do in
/// between, through the server: a shard with a memory limit takes random
/// commands as the leader of its group, and copies of it are started from
/// its log, each with other sweeps and cleaner steps between the entries,
/// later on the clock. All of them hold the same.
#[test]
fn the_same_log_gives_the_same_contents_whatever_the_sweep_and_the_cleaner_do() {
    const LIMIT: usize = 8 * MIB;
    let mut refused = 0;
    for seed in 0..3 {
        let mut rng = Rng::new(0x71e5 + seed);
        let mut node = Node::start(1, LIMIT);
        let mut replies = String::new();
        for _ in 0..2500 {
            for _ in 0..rng.between(1, 12) {
                let argv = command(&mut rng);
                let argv: Vec<&[u8]> = argv.iter().map(Vec::as_slice).collect();
                node.send(&argv);
            }
            for _ in 0..rng.between(1, 3) {
                node.finish(0);
                node.threads[0].upkeep(64, 64 << 10);
                assert!(!node.threads[0].engine().over_limit());
            }
            // Now and then nothing happens for longer than a deadline
            // lasts, and for longer than a shard's time stays behind.
            node.now_ms += match rng.below(40) {
                0 => rng.between(1500, 5000) as u64,
                _ => rng.below(30) as u64,
            };
            replies.push_str(&node.replies());
        }
        node.settle();
        replies.push_str(&node.replies());
        refused += replies.matches("-OOM ").count();
        let leader = &node.threads[0];
        assert_eq!(leader.dispatcher.reserved(), 0);
        assert!(!leader.engine().over_limit());

        let all: Vec<Vec<u8>> = (0..KEYS)
            .map(key)
            .chain((0..COUNTERS).map(counter))
            .collect();
        let now_ms = node.now_ms;
        let expected = contents(leader.engine(), &all, now_ms);
        let live = expected.iter().filter(|(value, _)| value.is_some()).count();
        assert!(live > KEYS / 4, "{live} keys");

        // (slots swept, bytes cleaned) after every iteration; `None`:
        // different ones every time.
        let upkeeps = [
            Some((0, 0)),
            Some((1 << 14, 0)),
            Some((0, MIB)),
            Some((1 << 14, MIB)),
            None,
        ];
        for (copy, upkeep) in upkeeps.into_iter().enumerate() {
            let entries = 1 + rng.below(6);
            let thread = Thread::open(0, 1, engine(LIMIT), leader.log.clone(), entries);
            let mut restarted = Node::new(vec![thread]);
            // The clock is where the leader's was at its end: far ahead
            // of the entries as they are executed again.
            restarted.now_ms = now_ms;
            restarted.restore(|thread| {
                let (slots, bytes) = upkeep.unwrap_or_else(|| {
                    (
                        [0, 16, 1 << 12, 1 << 16][rng.below(4)],
                        [0, 4096, 256 << 10, 4 * MIB][rng.below(4)],
                    )
                });
                thread.upkeep(slots, bytes);
            });
            let thread = &restarted.threads[0];
            assert!(thread.applied_time() >= leader.applied_time());
            assert!(thread.applied_time() <= now_ms);
            let holds = contents(thread.engine(), &all, now_ms);
            for (key, (holds, expected)) in all.iter().zip(holds.iter().zip(&expected)) {
                assert_eq!(
                    holds,
                    expected,
                    "seed {seed}, copy {copy}: key {}",
                    String::from_utf8_lossy(key)
                );
            }
        }
    }
    // The limit was part of it.
    assert!(refused > 0);
}

/// A read answers by the clock and leaves the store alone; the sweep goes
/// by the time of the log; and a shard that gets no writes has its time
/// moved by the leader once it is a second behind, as long as it holds a
/// key with a deadline.
/// Nobody has told these dispatchers what to do with commands on keys of
/// several shards, and by default they would order them, which the shard of
/// a replication group cannot: `replicate` has them split, also for a
/// caller that uses `dispatch`.
#[test]
fn a_replicated_dispatcher_does_not_order_commands_across_shards() {
    let mut node = Node::start(2, 0);
    let (a, b) = (&keys_of("k", 0, 2, 1)[0], &keys_of("k", 1, 2, 1)[0]);
    let mut raw = Vec::new();
    encode::command(&mut raw, [&b"MSETNX"[..], a, b"1", b, b"1"]);
    let Parsed::Request(request) = node.parser.parse(&raw).unwrap() else {
        panic!("incomplete request");
    };
    let dispatcher = &mut node.threads[0].dispatcher;
    dispatcher.dispatch(0, &mut node.replies, request, &raw);
    assert!(dispatcher.ordered_idle());
    node.settle();
    let refused = node.replies();
    assert!(refused.starts_with("-CROSSSLOT "), "{refused:?}");
}

#[test]
fn keys_expire_by_the_time_of_the_log_and_an_idle_shard_still_loses_them() {
    let mut node = Node::start(1, 0);
    assert_eq!(node.call(&[b"SET", b"k", b"v", b"PX", b"500"]), "+OK\r\n");
    assert_eq!(node.call(&[b"SET", b"forever", b"v"]), "+OK\r\n");
    assert_eq!(node.threads[0].applied_time(), START_MS);

    node.now_ms += 400;
    assert_eq!(node.call(&[b"GET", b"k"]), "$1\r\nv\r\n");
    assert_eq!(node.call(&[b"PTTL", b"k"]), ":100\r\n");
    // The deadline passes on the clock: the key is gone for every kind of
    // read...
    node.now_ms += 200;
    assert_eq!(node.call(&[b"GET", b"k"]), "$-1\r\n");
    assert_eq!(node.call(&[b"TTL", b"k"]), ":-2\r\n");
    assert_eq!(node.call(&[b"EXISTS", b"k", b"forever"]), ":1\r\n");
    assert_eq!(
        node.call(&[b"MGET", b"k", b"forever"]),
        "*2\r\n$-1\r\n$1\r\nv\r\n"
    );
    // ...but none of them removed it, and neither does the sweep: by the
    // time of the log the key has 500 ms left.
    assert_eq!(node.threads[0].applied_time(), START_MS);
    assert_eq!(node.threads[0].sweep_all(), 0);
    assert_eq!(node.threads[0].engine().len(), 2);

    // Nothing is written to the shard. While its time is no more than a
    // second behind, nothing is put into its log either.
    let logged = node.threads[0].log.len();
    node.now_ms = START_MS + TIME_LAG_MS;
    node.settle();
    assert_eq!(node.threads[0].log.len(), logged);
    assert_eq!(node.threads[0].sweep_all(), 0);
    // One millisecond later the leader moves the time, and the key goes.
    node.now_ms += 1;
    node.settle();
    assert!(node.threads[0].log.len() > logged);
    assert_eq!(node.threads[0].applied_time(), node.now_ms);
    assert_eq!(node.threads[0].sweep_all(), 1);
    assert_eq!(node.threads[0].engine().len(), 1);

    // A shard without a key that can expire is left alone, however long.
    let logged = node.threads[0].log.len();
    node.now_ms += 3_600_000;
    node.settle();
    assert_eq!(node.threads[0].log.len(), logged);
    assert_eq!(node.call(&[b"GET", b"forever"]), "$1\r\nv\r\n");
}

/// A write on a key that has expired by the time of its entry finds it
/// gone, whether or not anything removed it before.
#[test]
fn a_write_finds_a_key_expired_by_the_time_of_its_entry() {
    let mut node = Node::start(1, 0);
    assert_eq!(node.call(&[b"SET", b"n", b"41", b"PX", b"100"]), "+OK\r\n");
    assert_eq!(node.call(&[b"INCR", b"n"]), ":42\r\n");
    node.now_ms += 101;
    assert_eq!(node.call(&[b"GET", b"n"]), "$-1\r\n");
    assert_eq!(node.threads[0].engine().len(), 1);
    assert_eq!(node.call(&[b"INCR", b"n"]), ":1\r\n");
    assert_eq!(node.call(&[b"TTL", b"n"]), ":-1\r\n");
    assert_eq!(node.call(&[b"EXPIRE", b"gone", b"10", b"XX"]), ":0\r\n");
}

/// A full shard says so before anything is put into its log, and goes on
/// taking what needs no room.
#[test]
fn a_write_without_room_is_refused_before_it_is_logged() {
    const LIMIT: usize = 8 * MIB;
    let mut node = Node::start(1, LIMIT);
    let keys = keys_of("full", 0, 1, 20_000);
    let value = vec![b'v'; 1000];
    let stored = fill_up(&mut node, &keys);
    let held = node.threads[0].engine().len();
    // Three segments of the limit are not counted on: the cleaner's and
    // the two the log is writing to.
    let item = 8 + keys[0].len() + value.len();
    assert!(
        stored * item > LIMIT - 4 * MIB && stored * item <= LIMIT - 3 * MIB,
        "{stored} items of {item} bytes under a limit of {LIMIT}"
    );
    assert!(!node.threads[0].engine().over_limit());
    assert_eq!(node.threads[0].dispatcher.reserved(), 0);

    // Everything that stores something is refused, and the log does not
    // grow by a byte.
    let logged = node.threads[0].log.len();
    let big = vec![b'x'; 2000];
    let refused: [&[&[u8]]; 6] = [
        &[b"SET", b"other", &value],
        &[b"SETEX", b"other", b"10", &value],
        &[b"MSET", b"other", &value, b"another", &value],
        &[b"MSETNX", b"other", &value],
        &[b"INCR", b"counter"],
        // A deadline writes the item anew.
        &[b"PEXPIRE", &keys[4], b"100000"],
    ];
    for argv in refused {
        assert_eq!(node.call(argv), OOM, "{}", String::from_utf8_lossy(argv[0]));
    }
    assert_eq!(node.call(&[b"SET", &keys[3], &big]), OOM);
    assert_eq!(node.threads[0].log.len(), logged);
    assert_eq!(node.threads[0].engine().len(), held);

    // Reads, and writes that store nothing.
    assert_eq!(node.call(&[b"GET", &keys[3]]).len(), 1000 + 9);
    assert_eq!(node.call(&[b"TTL", &keys[4]]), ":-1\r\n");
    assert_eq!(node.call(&[b"PERSIST", &keys[4]]), ":0\r\n");
    assert_eq!(node.call(&[b"EXPIRE", b"missing", b"10"]), ":0\r\n");
    assert_eq!(node.call(&[b"DEL", &keys[0], &keys[1]]), ":2\r\n");
    // What was deleted is room at once.
    assert_eq!(node.call(&[b"SET", b"other", &value]), "+OK\r\n");
    assert_eq!(node.call(&[b"PEXPIRE", b"other", b"100000"]), ":1\r\n");
    assert_eq!(node.call(&[b"SET", &keys[3], &big]), OOM);
    assert!(!node.threads[0].engine().over_limit());
    assert_eq!(node.threads[0].dispatcher.reserved(), 0);
}

/// Writes that arrive together are not all taken on the strength of the
/// same free bytes: each counts what the ones before it were promised.
#[test]
fn writes_on_their_way_count_against_the_room() {
    const LIMIT: usize = 8 * MIB;
    let mut node = Node::start(1, LIMIT);
    let keys = keys_of("burst", 0, 1, 4000);
    // 12 MiB in one iteration, before any of it is executed.
    let value = vec![b'v'; 3000];
    for key in &keys {
        node.send(&[b"SET", key, &value]);
    }
    assert!(node.threads[0].dispatcher.reserved() > 4 * MIB);
    assert!(node.threads[0].dispatcher.reserved() <= LIMIT - 3 * MIB);
    node.settle();
    let replies = node.replies();
    let stored = replies.matches("+OK\r\n").count();
    assert_eq!(
        replies,
        "+OK\r\n".repeat(stored) + &OOM.repeat(keys.len() - stored)
    );
    assert!(stored * 3000 > 4 * MIB && stored < keys.len(), "{stored}");
    // What was taken is there, within the limit.
    assert!(!node.threads[0].engine().over_limit());
    assert_eq!(node.threads[0].engine().len(), stored);
    assert_eq!(node.threads[0].dispatcher.reserved(), 0);
}

/// The parts of a command on keys of several shards, and a command that
/// another thread received, are refused like any other write. A command
/// of which one shard refused its part and another stored its own is not
/// answered with the error, which would say that nothing was stored.
#[test]
fn a_full_shard_refuses_its_part_of_a_command_and_what_other_threads_send() {
    const LIMIT: usize = 8 * MIB;
    let mut node = Node::start(2, LIMIT);
    let value = vec![b'v'; 1000];
    let here = keys_of("here", 0, 2, 20_000);
    let there = keys_of("there", 1, 2, 20_000);

    // The other shard fills up through this thread's connection.
    let stored = fill_up(&mut node, &there);
    let logged = node.threads[1].log.len();
    assert_eq!(node.call(&[b"INCR", &there[stored + 1]]), OOM);
    // Its part of an `MSET` is refused, and the part of the shard that
    // has room is stored: no reply is true.
    let (near, far) = (&here[0], &there[stored + 2]);
    node.call_cut_off(&[b"MSET", near, &value, far, &value]);
    assert_eq!(node.call(&[b"EXISTS", near, far]), ":1\r\n");
    assert_eq!(node.call(&[b"DEL", near, &there[0]]), ":2\r\n");
    assert!(node.threads[1].log.len() > logged);

    // Now this shard fills up too.
    let stored = fill_up(&mut node, &here[1..]) + 1;
    let logged = node.threads[0].log.len();
    let (near, far) = (&here[stored + 2], &there[0]);
    node.call_cut_off(&[b"MSET", near, &value, far, &value]);
    assert_eq!(node.call(&[b"MGET", near, far]).len(), 4 + 5 + 1000 + 9);
    assert_eq!(node.threads[0].log.len(), logged);
    // Both shards are full for the command: nothing is stored, and the
    // reply says why.
    let (near, far) = (&here[stored + 3], &there[stored + 3]);
    assert_eq!(node.call(&[b"MSET", near, &value, far, &value]), OOM);
    assert_eq!(node.call(&[b"EXISTS", near, far]), ":0\r\n");
    for thread in &node.threads {
        assert_eq!(thread.dispatcher.reserved(), 0);
        assert!(!thread.engine().over_limit());
    }
}

/// What is in the log is stored, whatever the limit of the copy that
/// executes it: a copy with less room than the one that took the writes
/// goes beyond its limit rather than hold less.
#[test]
fn a_write_of_the_log_is_stored_beyond_the_limit() {
    let mut node = Node::start(1, 0);
    let keys = keys_of("much", 0, 1, 6000);
    let value = vec![b'v'; 2000];
    for keys in keys.chunks(100) {
        for key in keys {
            node.send(&[b"SET", key, &value]);
        }
        node.settle();
        assert_eq!(node.replies(), "+OK\r\n".repeat(keys.len()));
    }

    let log = node.threads[0].log.clone();
    let mut small = Node::new(vec![Thread::open(0, 1, engine(8 * MIB), log, 16)]);
    small.restore(|_| {});
    let engine = small.threads[0].engine();
    assert!(engine.over_limit());
    assert_eq!(engine.len(), keys.len());
    for key in &keys {
        assert_eq!(engine.peek(key, START_MS), Some(&value[..]));
    }
    // Such a copy takes no write that needs room, and every other.
    assert_eq!(small.call(&[b"SET", b"more", b"v"]), OOM);
    assert_eq!(small.call(&[b"DEL", &keys[0]]), ":1\r\n");
}

/// A shard that is restarted from its log at the limit holds every write
/// that was acknowledged, and none that was refused.
#[test]
fn a_restart_at_the_limit_stores_every_acknowledged_write() {
    const LIMIT: usize = 8 * MIB;
    let mut node = Node::start(1, LIMIT);
    let keys = keys_of("kept", 0, 1, 20_000);
    let mut rng = Rng::new(0xa7);
    // Overwrites and deletions on the way to the limit, so that the log
    // of the store is full of garbage when the limit is reached.
    let mut expected = std::collections::HashMap::new();
    let mut refused = 0;
    for round in 0.. {
        if refused >= 200 {
            break;
        }
        assert!(round < 5000, "the shard never fills up");
        let mut sent = Vec::new();
        for _ in 0..rng.between(1, 48) {
            let key = &keys[rng.below(6000)];
            if rng.below(5) == 0 {
                node.send(&[b"DEL", key]);
                sent.push((key, None));
            } else {
                let value = vec![b'a' + rng.below(26) as u8; rng.between(500, 3500)];
                node.send(&[b"SET", key, &value]);
                sent.push((key, Some(value)));
            }
        }
        node.settle();
        node.threads[0].upkeep(64, 64 << 10);
        let replies = node.replies();
        let mut replies = replies.split_inclusive("\r\n");
        for (key, value) in sent {
            match (replies.next().unwrap(), value) {
                ("+OK\r\n", Some(value)) => {
                    expected.insert(key, value);
                }
                (":0\r\n" | ":1\r\n", None) => {
                    expected.remove(key);
                }
                (reply, Some(_)) => {
                    assert_eq!(reply, OOM);
                    refused += 1;
                }
                (reply, None) => panic!("DEL was answered {reply:?}"),
            }
        }
    }
    assert!(!node.threads[0].engine().over_limit());

    let log = node.threads[0].log.clone();
    let mut restarted = Node::new(vec![Thread::open(0, 1, engine(LIMIT), log, 64)]);
    restarted.restore(|_| {});
    let engine = restarted.threads[0].engine();
    assert_eq!(engine.len(), expected.len());
    for (key, value) in &expected {
        assert_eq!(engine.peek(key, START_MS), Some(&value[..]));
    }
}
