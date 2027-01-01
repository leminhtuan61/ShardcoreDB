//! `WATCH` and `UNWATCH` on dispatchers whose batches the tests hand over.

use std::sync::Arc;

use shardcoredb_storage::{Engine, EvictionPolicy, SetOptions, SetOutcome, ShardStore};

use super::super::tests::keys_by_shard;
use super::super::{MultiKey, MultiKey::Split};
use super::*;
use crate::info::ServerState;

/// Some threads and two connections, number 0 on thread 0 and number 1 on
/// the last thread.
struct Server {
    d: Vec<Dispatcher<Engine>>,
    queues: [ReplyQueue; 2],
    state: Arc<ServerState>,
}

const NULL: &str = "*-1\r\n";

impl Server {
    fn new(threads: usize) -> Self {
        Self::with_stores(threads, Engine::new)
    }

    fn with_stores(threads: usize, store: impl Fn() -> Engine) -> Self {
        let state = Arc::new(ServerState::new(6379, true, None));
        let d = (0..threads).map(|id| {
            let mut d = Dispatcher::with_state(id, threads, store(), Arc::clone(&state));
            d.set_now_ms(1_000);
            d
        });
        Self {
            d: d.collect(),
            queues: [ReplyQueue::new(), ReplyQueue::new()],
            state,
        }
    }

    fn thread(&self, conn: usize) -> usize {
        conn * (self.d.len() - 1)
    }

    /// Gives one command to the thread of `conn`. `false` if it has to be
    /// given again when the replies are there.
    fn dispatch(&mut self, conn: usize, command: &str) -> bool {
        let words: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
        let mut raw = Vec::new();
        encode::command(&mut raw, &words);
        let mut parser = Parser::new();
        let Parsed::Request(request) = parser.parse(&raw).unwrap() else {
            panic!("incomplete request");
        };
        let thread = self.thread(conn);
        let queue = &mut self.queues[conn];
        self.d[thread].dispatch(conn as u32, queue, request, &raw);
        !queue.take_again()
    }

    /// Hands over the batch from thread `from` to thread `to`.
    fn pass(&mut self, from: usize, to: usize) {
        let mut batch = std::mem::take(self.d[from].outgoing_mut(to));
        let queues = &mut self.queues;
        self.d[to].receive(from, &mut batch, |ticket, body| {
            queues[ticket.conn as usize].complete(ticket.slot, body);
        });
    }

    fn settle(&mut self) {
        let n = self.d.len();
        for _ in 0..16 {
            for from in 0..n {
                for to in (0..n).filter(|&to| to != from) {
                    self.pass(from, to);
                }
            }
        }
    }

    fn ready(&mut self, conn: usize) -> String {
        let ready = std::mem::take(self.queues[conn].ready_mut());
        String::from_utf8(ready).unwrap()
    }

    /// Sends commands in one go and returns the replies.
    fn run(&mut self, conn: usize, commands: &[&str]) -> String {
        for command in commands {
            if !self.dispatch(conn, command) {
                self.settle();
                assert!(self.dispatch(conn, command), "{command}");
            }
        }
        self.settle();
        assert!(self.queues[conn].is_settled());
        self.ready(conn)
    }

    fn watched(&self) -> usize {
        self.d.iter().map(|d| d.store().watched_keys()).sum()
    }

    fn wait(&mut self, ms: u64) {
        for d in &mut self.d {
            d.set_now_ms(1_000 + ms);
        }
    }

    fn check_idle(&self, context: &str) {
        assert_eq!(self.watched(), 0, "{context}");
        for d in &self.d {
            assert!(d.ordered_idle() && d.awaiting() == 0, "{context}");
        }
    }
}

/// What happens to the key `k` between `WATCH` and `EXEC`, after `before`:
/// whether the transaction is then carried out.
const CASES: &[(&str, &str, bool)] = &[
    ("SET k 1", "SET k 2", false),
    ("SET k 1", "SET k 1", false),
    ("SET k 1", "INCR k", false),
    ("SET k 1", "DEL k", false),
    ("SET k 1", "MSET k 1", false),
    ("SET k 1", "PEXPIRE k 9000", false),
    ("SET k 1 PX 9000", "PEXPIRE k 9000", false),
    ("SET k 1 PX 9000", "PERSIST k", false),
    ("SET k 1 PX 9000", "SET k 1", false),
    ("SET k 1", "PEXPIRE k 0", false),
    ("SET k 1", "SET k 2 PXAT 1", false),
    ("PING", "SET k 1", false),
    ("PING", "SET k 1;DEL k", false),
    ("HSET k f 1", "HSET k f 1", false),
    ("HSET k f 1", "HSET k g 1", false),
    ("HSET k f 1", "HDEL k f", false),
    ("HSET k f 1", "HINCRBY k f 1", false),
    ("HSET k f 1", "SET k 1", false),
    ("PING", "HSET k f 1;DEL k", false),
    ("SADD k 1", "SADD k 1 2", false),
    ("SADD k 1 2", "SREM k 3 2", false),
    ("SADD k 1", "SREM k 1", false),
    ("SADD k 1", "SREM k 1;SADD k 1", false),
    ("SADD k 1", "SET k 1", false),
    ("PING", "SADD k 1", false),
    ("PING", "PING", true),
    ("PING", "DEL k", true),
    ("PING", "PEXPIRE k 9000", true),
    ("PING", "SET k 1 XX", true),
    ("PING", "SET k 1 PXAT 1", true),
    ("PING", "SET k 1 NX PXAT 1;SET k 2 PXAT 1;GET k", true),
    ("SET k 1", "GET k;MGET k;EXISTS k;PTTL k", true),
    ("SET k 1", "SET k 2 NX", true),
    ("SET k 1", "MSETNX k 2", true),
    ("SET k x", "INCR k", true),
    ("SET k 1", "PERSIST k", true),
    ("SET k 1", "HSET k f 1", true),
    ("SET k 1", "HDEL k f", true),
    ("HSET k f 1", "HDEL k g", true),
    ("HSET k f 1", "HSETNX k f 2", true),
    ("HSET k f 1", "INCR k", true),
    ("HSET k f 1", "HGETALL k", true),
    ("SADD k 1 2", "SADD k 2 1", true),
    ("SADD k 1", "SREM k 2", true),
    ("SADD k 1", "HSET k 1 1", true),
    ("SADD k 1", "SMEMBERS k;SISMEMBER k 1;SCARD k", true),
];

/// Every case, with the watched key and the rest of the transaction on the
/// thread of the connection and on others, and the change made by another
/// connection and by this one.
#[test]
fn a_transaction_is_carried_out_unless_a_watched_key_has_changed() {
    let keys = keys_by_shard(3);
    for &(before, change, runs) in CASES {
        for (watched, other) in [(0, 0), (0, 1), (1, 1), (1, 0), (1, 2)] {
            for by in [0, 1] {
                for other_is_read in [false, true] {
                    let context = format!("{change}, {watched} {other}, by {by}");
                    let (k, o) = (&keys[watched][0], &keys[other][1]);
                    let with_key = |command: &str| {
                        let words = command.split(' ');
                        let words = words.map(|word| if word == "k" { k } else { word });
                        words.collect::<Vec<_>>().join(" ")
                    };
                    let mut server = Server::new(3);
                    server.run(1, &[&with_key(before)]);
                    assert_eq!(server.run(0, &[&format!("WATCH {k}")]), "+OK\r\n");
                    assert_eq!(server.watched(), 1);
                    let change: Vec<String> = change.split(';').map(with_key).collect();
                    let change: Vec<&str> = change.iter().map(String::as_str).collect();
                    server.run(by, &change);
                    let entry = if other_is_read {
                        format!("GET {o}")
                    } else {
                        format!("SET {o} done")
                    };
                    let reply = server.run(0, &["MULTI", &entry, "EXEC"]);
                    let expected = match (runs, other_is_read) {
                        (false, _) => NULL,
                        (true, false) => "*1\r\n+OK\r\n",
                        (true, true) => "*1\r\n$-1\r\n",
                    };
                    assert_eq!(reply, format!("+OK\r\n+QUEUED\r\n{expected}"), "{context}");
                    let done = server.run(1, &[&format!("EXISTS {o}")]);
                    let stored = usize::from(runs && !other_is_read);
                    assert_eq!(done, format!(":{stored}\r\n"), "{context}");
                    server.check_idle(&context);
                    // The next one is not concerned.
                    let reply = server.run(0, &["MULTI", &entry, "EXEC"]);
                    assert!(reply.starts_with("+OK\r\n+QUEUED\r\n*1\r\n"), "{context}");
                }
            }
        }
    }
}

/// A transaction without commands looks at the watched keys, on one shard
/// and on several.
#[test]
fn an_empty_transaction_looks_at_the_watched_keys_too() {
    let keys = keys_by_shard(3);
    for shards in [&[0][..], &[1], &[0, 1], &[1, 2], &[0, 1, 2]] {
        for changed in [None, Some(0), Some(shards.len() - 1)] {
            let mut server = Server::new(3);
            let names: Vec<&str> = shards.iter().map(|&shard| &keys[shard][0][..]).collect();
            let watch = format!("WATCH {}", names.join(" "));
            assert_eq!(server.run(0, &[&watch]), "+OK\r\n");
            if let Some(changed) = changed {
                server.run(1, &[&format!("SET {} x", names[changed])]);
            }
            let reply = server.run(0, &["MULTI", "EXEC"]);
            let expected = if changed.is_some() { NULL } else { "*0\r\n" };
            assert_eq!(reply, format!("+OK\r\n{expected}"), "{shards:?}");
            server.check_idle("empty");
            // Commands without a key need no shard of their own.
            assert_eq!(server.run(0, &[&watch]), "+OK\r\n");
            let reply = server.run(0, &["MULTI", "PING", "UNWATCH", "EXEC"]);
            assert_eq!(reply, "+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n+PONG\r\n+OK\r\n");
            server.check_idle("without a key");
        }
    }
}

/// That a watched key has expired is found before anything has removed it,
/// and if nothing has looked at it since.
#[test]
fn a_watched_key_that_expires_has_changed() {
    let keys = keys_by_shard(3);
    for watched in [0, 1] {
        for other in [0, 1, 2] {
            let (k, o) = (&keys[watched][0], &keys[other][1]);
            let set = format!("SET {k} 1 PX 50");
            let transaction = ["MULTI", &format!("SET {o} 1"), "EXEC"];
            for (at, runs) in [(50, true), (51, false)] {
                let mut server = Server::new(3);
                server.run(1, &[&set]);
                server.run(0, &[&format!("WATCH {k}")]);
                server.wait(at);
                let reply = server.run(0, &transaction);
                assert_eq!(reply.ends_with(NULL), !runs, "{at}: {reply}");
                server.check_idle("expired");
            }
            // The sweep has removed it.
            let mut server = Server::new(3);
            server.run(1, &[&set]);
            server.run(0, &[&format!("WATCH {k}")]);
            server.wait(51);
            for d in &mut server.d {
                while !d.sweep(1_000).pass_completed {}
            }
            assert!(server.run(0, &transaction).ends_with(NULL));
            // It had expired before the `WATCH`.
            let mut server = Server::new(3);
            server.run(1, &[&set]);
            server.wait(51);
            server.run(0, &[&format!("WATCH {k}")]);
            assert!(server.run(0, &transaction).ends_with("*1\r\n+OK\r\n"));
        }
    }
}

/// The deadline of a watched key passes after its shard has accepted and
/// before the transaction is decided.
#[test]
fn a_key_that_expires_before_the_decision_has_changed() {
    let keys = keys_by_shard(3);
    let (k, o) = (&keys[1][0], &keys[2][0]);
    for (decided_at, runs) in [(50, true), (51, false)] {
        let mut server = Server::new(3);
        server.run(1, &[&format!("SET {k} 1 PX 50")]);
        server.run(0, &[&format!("WATCH {k}")]);
        for command in ["MULTI", &format!("SET {o} 1"), "BGSAVE", "EXEC"] {
            assert!(server.dispatch(0, command));
        }
        server.pass(0, 1);
        server.pass(0, 2);
        server.pass(1, 0);
        server.d[0].set_now_ms(1_000 + decided_at);
        server.pass(2, 0);
        server.settle();
        let reply = server.ready(0);
        let expected = if runs {
            "*2\r\n+OK\r\n+Background saving started\r\n"
        } else {
            NULL
        };
        let begin = "+OK\r\n+QUEUED\r\n+QUEUED\r\n";
        assert!(reply.starts_with(&format!("{begin}{expected}")), "{reply}");
        assert_eq!(server.d[2].store().len(), usize::from(runs));
        assert_eq!(server.state.saving(), runs);
        server.check_idle("expired before the decision");
    }
}

/// A watched key with copies on all threads expires and is removed while
/// the shard waits for them to be taken back.
#[test]
fn a_key_that_is_removed_while_its_copies_are_taken_back_has_changed() {
    let keys = keys_by_shard(3);
    let (k, o) = (&keys[1][0], &keys[2][0]);
    for removed in [false, true] {
        let mut server = Server::new(3);
        for d in &mut server.d {
            d.set_hot_keys(Some(crate::hot::HotConfig {
                sample: 1,
                promote: 4,
                ..Default::default()
            }));
        }
        server.run(1, &[&format!("SET {k} 1 PX 50")]);
        server.run(0, &[&format!("GET {k}")[..]; 4]);
        assert_eq!(server.d[0].hot_stats().copies, 1);
        server.run(0, &[&format!("WATCH {k}")]);
        let sets = [format!("SET {k} 2"), format!("SET {o} 2")];
        for command in ["MULTI", &sets[0], &sets[1], "EXEC"] {
            assert!(server.dispatch(0, command));
        }
        server.pass(0, 1);
        assert_eq!(server.d[1].store().len(), 1, "held, and not accepted");
        if removed {
            server.d[1].set_now_ms(1_051);
            while !server.d[1].sweep(1_000).pass_completed {}
            assert_eq!(server.d[1].store().len(), 0);
        }
        server.settle();
        let reply = server.ready(0);
        assert_eq!(reply.ends_with(NULL), removed, "{reply}");
        assert_eq!(server.d[2].store().len(), usize::from(!removed));
        server.check_idle("copies");
    }
}

/// A shard that has no memory for the transaction either says that the key
/// has changed: the client then knows that it has to read again.
#[test]
fn a_changed_key_counts_before_a_lack_of_memory() {
    let keys = keys_by_shard(3);
    let value = "x".repeat(1 << 20);
    for (watched, other) in [(0, 0), (1, 1), (0, 1), (1, 0), (1, 2)] {
        for changed in [false, true] {
            let mut server = Server::with_stores(3, || Engine::with_memory_limit(8 << 20));
            let k = &keys[watched][0];
            server.run(0, &[&format!("WATCH {k}")]);
            if changed {
                server.run(1, &[&format!("SET {k} 1")]);
            }
            let small = format!("SET {} 1", keys[other][1]);
            let big = format!("SET {} {value}", keys[watched][0]);
            let mut commands = vec!["MULTI", &small];
            commands.extend([&big[..]; 9]);
            commands.push("EXEC");
            let reply = server.run(0, &commands);
            let expected = if changed {
                NULL.to_owned()
            } else {
                format!("-{OUT_OF_MEMORY}\r\n")
            };
            assert!(reply.ends_with(&expected), "{watched} {other}: {reply}");
            let stored: usize = server.d.iter().map(|d| d.store().len()).sum();
            assert_eq!(stored, usize::from(changed));
            server.check_idle("no memory");
        }
    }
}

/// A key that had to go for others has changed.
#[test]
fn a_watched_key_that_is_evicted_has_changed() {
    let keys = keys_by_shard(3);
    for (watched, other) in [(0, 0), (1, 1), (1, 2)] {
        for evicted in [false, true] {
            let mut server = Server::with_stores(3, || {
                let mut store = Engine::with_memory_limit(8 << 20);
                store.set_eviction(EvictionPolicy::AllKeysClock);
                store
            });
            let k = &keys[watched][0];
            // As large as what follows: small items have segments of their
            // own, and the one being filled is not looked at.
            server.run(1, &[&format!("SET {k} {}", "x".repeat(10_000))]);
            server.run(0, &[&format!("WATCH {k}")]);
            if evicted {
                let store = server.d[watched].store_mut();
                for filler in 0u32..2_000 {
                    let set = store.set_evicting(
                        &filler.to_le_bytes(),
                        &[b'x'; 10_000],
                        SetOptions::new(),
                        1_000,
                    );
                    assert_eq!(set, Ok(SetOutcome::Stored));
                }
                assert!(store.peek(k.as_bytes(), 1_000).is_none());
            }
            let set = format!("SET {} 1", keys[other][1]);
            let reply = server.run(0, &["MULTI", &set, "EXEC"]);
            assert_eq!(reply.ends_with(NULL), evicted, "{reply}");
            server.check_idle("evicted");
        }
    }
}

/// A transaction that fails has its place among the commands of its
/// connection too: after a write that still waits for its turn, and before a
/// read of a key that the transaction names.
#[test]
fn a_failed_transaction_keeps_its_place_on_the_connection() {
    let keys = keys_by_shard(3);
    let (k, a, b, o) = (&keys[0][0], &keys[1][0], &keys[2][0], &keys[2][1]);
    let mut server = Server::new(3);
    server.run(0, &[&format!("SET {o} old"), &format!("WATCH {k}")]);
    server.run(1, &[&format!("SET {k} 1")]);
    let write = format!("MSET {a} mine {b} mine");
    let (get_a, get_o) = (format!("GET {a}"), format!("GET {o}"));
    for command in [&write, "MULTI", &get_a, &get_o, "EXEC", &get_o] {
        assert!(server.dispatch(0, command));
    }
    // Thread 2 has all of it, and thread 1 nothing, when the command of
    // another connection writes a key of each and is the first on thread 1.
    for _ in 0..3 {
        server.pass(0, 2);
        server.pass(2, 0);
    }
    assert!(server.dispatch(1, &format!("MSET {a} other {o} other")));
    for _ in 0..3 {
        server.pass(2, 1);
        server.pass(1, 2);
        server.pass(0, 2);
        server.pass(2, 0);
    }
    server.settle();
    assert_eq!(server.ready(1), "+OK\r\n");
    let replies = server.ready(0);
    let begin = format!("+OK\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n{NULL}");
    let found = replies.strip_prefix(&begin).expect("the transaction fails");
    let last = server.run(0, &[&get_a]);
    // If the other one wrote first, the read comes after it.
    let first = last == "$4\r\nmine\r\n";
    let expected = if first {
        "$5\r\nother\r\n"
    } else {
        "$3\r\nold\r\n"
    };
    assert_eq!(found, expected, "and then {last}");
    server.check_idle("in a pipeline");
}

/// What the connection has written before the `WATCH` is no change, in one
/// pipeline, also if another thread has still to carry it out; what it
/// writes afterwards is one.
#[test]
fn own_writes_before_the_watch_do_not_count_and_later_ones_do() {
    let keys = keys_by_shard(3);
    let (a, b) = (&keys[1][0], &keys[2][0]);
    let set = format!("SET {a} 1");
    let both = format!("MSET {a} 1 {b} 1");
    let watch = format!("WATCH {a} {b}");
    let transaction = ["MULTI", &format!("GET {a}"), "EXEC"];
    for write in [&set, &both] {
        let mut server = Server::new(3);
        let mut commands = vec![&write[..], &watch];
        commands.extend(transaction);
        let reply = server.run(0, &commands);
        assert!(reply.ends_with("*1\r\n$1\r\n1\r\n"), "{write}: {reply}");

        let mut commands = vec![&watch[..], write];
        commands.extend(transaction);
        let reply = server.run(0, &commands);
        assert!(reply.ends_with(NULL), "{write}: {reply}");
        server.check_idle(write);
    }
}

/// Another connection's `MSET` has been answered and its second half has
/// not run when `WATCH` arrives: the `WATCH` waits for it.
#[test]
fn a_watch_waits_for_a_write_that_has_been_answered() {
    let keys = keys_by_shard(3);
    let (a, b) = (&keys[2][0], &keys[1][0]);
    let mut server = Server::new(3);
    assert!(server.dispatch(1, &format!("MSET {a} 1 {b} 1")));
    server.pass(2, 1);
    server.pass(1, 2);
    assert_eq!(
        server.ready(1),
        "+OK\r\n",
        "decided, and not run on shard 1"
    );
    assert!(server.dispatch(0, &format!("WATCH {b}")));
    server.pass(0, 1);
    server.pass(1, 0);
    assert_eq!(server.ready(0), "", "the key is held");
    server.settle();
    assert_eq!(server.ready(0), "+OK\r\n");
    let reply = server.run(0, &["MULTI", &format!("GET {b}"), "EXEC"]);
    assert!(reply.ends_with("*1\r\n$1\r\n1\r\n"), "{reply}");
    server.check_idle("waited");
}

/// The first `WATCH` of a key counts, and what gives the keys up does so on
/// every shard.
#[test]
fn watched_keys_are_given_up_together() {
    let keys = keys_by_shard(3);
    let all = format!("WATCH {} {} {}", keys[0][0], keys[1][0], keys[2][0]);
    let change = format!("SET {} x", keys[1][0]);
    let set = format!("SET {} x", keys[0][1]);

    let mut server = Server::new(3);
    assert_eq!(server.run(0, &[&all, &all]), "+OK\r\n+OK\r\n");
    assert_eq!(server.watched(), 3);
    server.run(1, &[&change]);
    let twice = format!("WATCH {0} {0} {1}", keys[1][0], keys[1][1]);
    server.run(0, &[&twice]);
    assert_eq!(server.watched(), 4);
    assert!(server.run(0, &["MULTI", &set, "EXEC"]).ends_with(NULL));
    server.check_idle("watched twice");

    for (ends, replies) in [
        (&["UNWATCH"][..], "+OK\r\n"),
        (&["MULTI", "DISCARD"], "+OK\r\n+OK\r\n"),
    ] {
        server.run(0, &[&all]);
        server.run(1, &[&change]);
        assert_eq!(server.run(0, ends), replies);
        server.check_idle(ends[0]);
        // The same in one pipeline, before the numbers are there.
        let mut commands = vec![&all[..]];
        commands.extend(ends);
        commands.extend(["MULTI", &set, "EXEC"]);
        let reply = server.run(0, &commands);
        assert!(reply.ends_with("*1\r\n+OK\r\n"), "{reply}");
        server.check_idle(ends[0]);
    }
    // An error in the queue comes first, whether or not a key has changed.
    for end in ["EXEC", "EXEC x"] {
        server.run(0, &[&all]);
        server.run(1, &[&change]);
        let reply = server.run(0, &["MULTI", "NOPE", end]);
        assert!(reply.contains("\r\n-EXECABORT "), "{reply}");
        server.check_idle(end);
    }
    // The end of the connection, also with replies outstanding.
    for commands in [&[&all[..]][..], &[&all, "MULTI", &set]] {
        server.run(0, commands);
        server.dispatch(0, &change);
        server.queues[0].abandon();
        let (d, queues) = (&mut server.d, &mut server.queues);
        d[0].unwatch_all(&mut queues[0]);
        server.settle();
        assert!(server.queues[0].is_settled());
        server.queues[0] = ReplyQueue::new();
        server.check_idle("the end");
    }
}

#[test]
fn inside_a_transaction_watch_is_an_error_and_unwatch_is_queued() {
    let keys = keys_by_shard(3);
    let (k, o) = (&keys[1][0], &keys[2][0]);
    let watch = format!("WATCH {k}");
    let mut server = Server::new(3);
    let inside = ["MULTI", &watch, &format!("SET {o} 1"), "UNWATCH", "EXEC"];
    let begin = format!("+OK\r\n-{WATCH_INSIDE}\r\n+QUEUED\r\n+QUEUED\r\n");
    let reply = server.run(0, &inside);
    assert_eq!(reply, format!("{begin}*2\r\n+OK\r\n+OK\r\n"));
    // `UNWATCH` comes too late for a key that has changed.
    server.run(0, &[&watch]);
    server.run(1, &[&format!("SET {k} 1")]);
    assert_eq!(server.run(0, &inside), format!("{begin}{NULL}"));
    for (command, name) in [("WATCH", "watch"), ("UNWATCH x", "unwatch")] {
        let arity = format!("-ERR wrong number of arguments for '{name}' command\r\n");
        assert_eq!(server.run(0, &[command]), arity);
        let reply = server.run(0, &["MULTI", command, "EXEC"]);
        assert_eq!(reply, format!("+OK\r\n{arity}-{SPOILED}\r\n"));
    }
    server.check_idle("inside");
}

#[test]
fn watched_keys_have_the_limits_of_a_transaction() {
    let mut server = Server::new(3);
    let keys: Vec<String> = (1..MAX_ENTRIES).map(|i| format!("k{i}")).collect();
    let many = format!("WATCH {}", keys.join(" "));
    assert_eq!(server.run(0, &[&many]), "+OK\r\n");
    let reply = server.run(0, &["WATCH a b"]);
    assert!(reply.starts_with("-ERR too many watched keys"), "{reply}");
    assert_eq!(server.watched(), MAX_ENTRIES - 1);
    // Those it has do not count again.
    assert_eq!(server.run(0, &[&many, "WATCH a"]), "+OK\r\n+OK\r\n");
    // They count towards the transaction.
    let reply = server.run(0, &["MULTI", "GET a", "EXEC"]);
    assert!(
        reply.starts_with("+OK\r\n-ERR transaction too large") && reply.contains("-EXECABORT"),
        "{reply}"
    );
    server.check_idle("too many");
    let long = format!("WATCH a {}", "x".repeat(MAX_BYTES));
    assert!(server.run(0, &[&long]).starts_with("-ERR too many"));
    server.check_idle("too long");
}

/// Without an order across shards the watched keys and those of the
/// transaction have to be on one shard, and what looks at all shards waits
/// for the watched keys all the same.
#[test]
fn a_server_that_splits_watches_on_one_shard() {
    let keys = keys_by_shard(3);
    for shard in [0, 1] {
        let (k, l, o) = (&keys[shard][0], &keys[shard][1], &keys[2][0]);
        let mut server = Server::new(3);
        for d in &mut server.d {
            d.set_multi_key(Split);
        }
        assert_ne!(MultiKey::default(), Split);
        for across in [format!("WATCH {k} {o}"), format!("WATCH {o}")] {
            server.run(0, &[&format!("WATCH {k}")]);
            assert!(server.run(0, &[&across]).starts_with("-CROSSSLOT "));
            assert_eq!(server.watched(), 1);
            let reply = server.run(0, &["MULTI", &format!("SET {o} 1"), "EXEC"]);
            assert!(reply.starts_with("+OK\r\n-CROSSSLOT "), "{reply}");
            server.check_idle("across");
        }
        let transaction = ["MULTI", &format!("SET {l} 1"), "DBSIZE", "BGSAVE", "EXEC"];
        for changed in [true, false] {
            server.run(0, &[&format!("WATCH {k}")]);
            if changed {
                server.run(1, &[&format!("SET {k} 1")]);
            }
            let reply = server.run(0, &transaction);
            let reply = reply.strip_prefix("+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n");
            let expected = if changed {
                NULL
            } else {
                "*3\r\n+OK\r\n:2\r\n+Background saving started\r\n"
            };
            assert_eq!(reply, Some(expected));
            assert_eq!(server.state.saving(), !changed);
            server.check_idle("split");
        }
    }
}
