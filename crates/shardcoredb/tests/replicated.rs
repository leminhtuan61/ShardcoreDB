//! The dispatchers of replicated shards, without threads and without I/O.
//!
//! Each simulated thread has a dispatcher whose shard is a member of a
//! replication group. The test moves the batches between the threads, ends
//! their iterations and says when the bytes a shard wants in its log count
//! as synced. Mostly the groups have one member, which elects itself and
//! commits what it syncs; where a shard must refuse, its log has failed or
//! its group has more members than the test runs.

#![cfg(feature = "replication")]

mod common;

use common::replicated::{member, only_member};
use common::script::{Rng, Script, key_name};
use shardcoredb::dispatch::replicated::{Replica, Waiting};
use shardcoredb::dispatch::{Dispatcher, shard_of};
use shardcoredb::replies::ReplyQueue;
use shardcoredb_replication::node::{NodeView, ShardStatus};
use shardcoredb_replication::shard::{Links, MAX_REQUEST_LEN, Output};
use shardcoredb_resp::{Parsed, Parser, encode};
use shardcoredb_storage::{HashMapStore, ShardStore};

/// Any time after the deadlines "in the past" of the scripts.
const START_MS: u64 = 1_700_000_000_000;

const TRY_AGAIN: &str = "-TRYAGAIN The shard of the key has no leader that serves it right now; \
                         nothing was done, try again\r\n";
/// The refusal of a node that does not lead, naming the node that does.
fn read_only(leader: u64) -> String {
    format!(
        "-READONLY Node {leader} leads the shard of the key; nothing was done, send the request \
         there\r\n"
    )
}

struct Thread {
    dispatcher: Dispatcher<HashMapStore>,
    out: Output<Waiting>,
    /// The bytes for the log are not reported as synced.
    hold_sync: bool,
}

/// A connection: the thread that accepted it, and its replies.
struct Conn {
    thread: usize,
    replies: ReplyQueue,
}

/// The threads of one node, and its connections.
struct Node {
    threads: Vec<Thread>,
    view: NodeView,
    conns: Vec<Conn>,
    parser: Parser,
    now_ms: u64,
}

impl Node {
    /// A node whose thread `i` has `replicas[i]` as the member of its
    /// shard.
    fn new(replicas: Vec<Replica>) -> Self {
        let shards = replicas.len();
        let threads = replicas
            .into_iter()
            .enumerate()
            .map(|(id, replica)| {
                let mut dispatcher = Dispatcher::new(id, shards, HashMapStore::new());
                dispatcher.replicate(replica);
                assert!(dispatcher.is_replicated());
                Thread {
                    dispatcher,
                    out: Output::new(),
                    hold_sync: false,
                }
            })
            .collect();
        Self {
            threads,
            view: NodeView::new(shards as u32),
            conns: Vec::new(),
            parser: Parser::new(),
            now_ms: START_MS,
        }
    }

    /// A node that is the only member of the group of each of its shards,
    /// and serves them all.
    fn alone(threads: usize) -> Self {
        let replicas = (0..threads)
            .map(|shard| only_member(shard, threads))
            .collect();
        let mut node = Self::new(replicas);
        for _ in 0..200 {
            if node.serves_all() {
                return node;
            }
            node.tick();
            node.settle();
        }
        panic!("a node on its own does not come to lead its shards");
    }

    fn replica(&mut self, thread: usize) -> &mut Replica {
        self.threads[thread].dispatcher.replica_mut().unwrap()
    }

    fn serves_all(&self) -> bool {
        self.threads
            .iter()
            .all(|thread| thread.dispatcher.replica().unwrap().status() == ShardStatus::Serving)
    }

    fn tick(&mut self) {
        for thread in &mut self.threads {
            thread.dispatcher.replica_mut().unwrap().tick(&self.view);
        }
    }

    /// A new connection, accepted by `thread`.
    fn connect(&mut self, thread: usize) -> usize {
        self.conns.push(Conn {
            thread,
            replies: ReplyQueue::new(),
        });
        self.conns.len() - 1
    }

    /// Connection `conn` sends the request `raw`.
    fn send_raw(&mut self, conn: usize, raw: &[u8]) {
        let Parsed::Request(request) = self.parser.parse(raw).unwrap() else {
            panic!("incomplete request");
        };
        let Conn { thread, replies } = &mut self.conns[conn];
        self.threads[*thread]
            .dispatcher
            .dispatch_on_node(conn as u32, replies, request, raw);
    }

    fn send(&mut self, conn: usize, argv: &[&[u8]]) {
        let mut raw = Vec::new();
        encode::command(&mut raw, argv);
        self.send_raw(conn, &raw);
    }

    /// Ends an iteration of `thread`; returns whether it had anything to
    /// do. What it wants in its log is reported as synced at once, unless
    /// the thread holds its syncs.
    fn finish(&mut self, thread: usize) -> bool {
        let Thread {
            dispatcher,
            out,
            hold_sync,
        } = &mut self.threads[thread];
        let conns = &mut self.conns;
        dispatcher
            .finish_iteration(self.now_ms, out, |ticket, body| {
                let conn = &mut conns[ticket.conn as usize];
                assert_eq!(conn.thread, thread, "a result for another thread");
                conn.replies.complete(ticket.slot, body);
            })
            .expect("the log can be applied");
        let busy = !out.is_empty();
        if !*hold_sync {
            let (segment, end) = (out.wal_segment, out.wal_end());
            dispatcher.replica_mut().unwrap().wal_synced(segment, end);
        }
        busy
    }

    /// Hands the open batch of `from` for `to` over; returns whether
    /// there was one.
    fn pass(&mut self, from: usize, to: usize) -> bool {
        let mut batch = std::mem::take(self.threads[from].dispatcher.outgoing_mut(to));
        if batch.is_empty() {
            return false;
        }
        let conns = &mut self.conns;
        self.threads[to]
            .dispatcher
            .receive(from, &mut batch, |ticket, body| {
                let conn = &mut conns[ticket.conn as usize];
                assert_eq!(conn.thread, to, "a result for another thread");
                conn.replies.complete(ticket.slot, body);
            });
        assert!(batch.is_empty());
        true
    }

    /// One round: every thread ends an iteration and every batch is handed
    /// over. Returns whether anything happened.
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
        for _ in 0..10_000 {
            quiet = if self.round() { 0 } else { quiet + 1 };
            // A sync reported at the end of an iteration shows in the next.
            if quiet == 2 {
                return;
            }
        }
        panic!("the node does not come to rest");
    }

    /// The replies connection `conn` could be sent by now.
    fn replies(&mut self, conn: usize) -> String {
        let ready = std::mem::take(self.conns[conn].replies.ready_mut());
        String::from_utf8(ready).unwrap()
    }

    /// What the shard that owns `key` holds for it, read past the log.
    fn stored(&mut self, key: &[u8]) -> String {
        let owner = shard_of(key, self.threads.len());
        let mut raw = Vec::new();
        encode::command(&mut raw, [&b"GET"[..], key]);
        let request = self.parser.parse(&raw).unwrap().request().unwrap();
        let mut queue = ReplyQueue::new();
        self.threads[owner]
            .dispatcher
            .dispatch(0, &mut queue, request, &raw);
        String::from_utf8(std::mem::take(queue.ready_mut())).unwrap()
    }

    /// Reads waiting for the log on any thread.
    fn parked_reads(&self) -> usize {
        self.threads
            .iter()
            .map(|thread| thread.dispatcher.parked_reads())
            .sum()
    }
}

/// `n` keys of shard `shard` out of `shards`.
fn keys_of(shard: usize, shards: usize, n: usize) -> Vec<Vec<u8>> {
    (0..)
        .map(|i| format!("key:{i}").into_bytes())
        .filter(|key| shard_of(key, shards) == shard)
        .take(n)
        .collect()
}

fn bulk(value: &[u8]) -> String {
    format!("${}\r\n{}\r\n", value.len(), String::from_utf8_lossy(value))
}

/// The replies a server that is not replicated gives to `script` on a
/// connection of thread `thread` out of `threads`, the requests arriving
/// in the pipelines `pipelines` (lengths).
fn standalone(script: &Script, threads: usize, thread: usize, pipelines: &[usize]) -> Vec<u8> {
    let mut dispatchers: Vec<Dispatcher<HashMapStore>> = (0..threads)
        .map(|id| {
            let mut dispatcher = Dispatcher::new(id, threads, HashMapStore::new());
            dispatcher.set_now_ms(START_MS);
            dispatcher
        })
        .collect();
    let mut parser = Parser::new();
    let mut queue = ReplyQueue::new();
    let mut steps = script.steps.iter();
    for &pipeline in pipelines {
        for step in steps.by_ref().take(pipeline) {
            let request = parser.parse(&step.request).unwrap().request().unwrap();
            dispatchers[thread].dispatch(0, &mut queue, request, &step.request);
        }
        loop {
            let mut busy = false;
            for from in 0..threads {
                for to in (0..threads).filter(|&to| to != from) {
                    let mut batch = std::mem::take(dispatchers[from].outgoing_mut(to));
                    if batch.is_empty() {
                        continue;
                    }
                    busy = true;
                    dispatchers[to].receive(from, &mut batch, |ticket, body| {
                        queue.complete(ticket.slot, body);
                    });
                }
            }
            if !busy {
                break;
            }
        }
    }
    assert!(queue.is_settled());
    std::mem::take(queue.ready_mut())
}

#[test]
fn every_script_gets_the_replies_of_a_server_that_is_not_replicated() {
    for threads in 1..=4 {
        for seed in 0..40u64 {
            let mut rng = Rng::new(seed ^ (threads as u64) << 32);
            let context = format!("seed {seed}, {threads} threads");
            let keys = rng.between(1, 12);
            let script = Script::generate(&mut rng, "c0", keys, 200);
            let thread = rng.below(threads);
            let mut pipelines = Vec::new();
            let mut left = script.steps.len();
            while left > 0 {
                let pipeline = rng.between(1, 40).min(left);
                pipelines.push(pipeline);
                left -= pipeline;
            }
            let expected = standalone(&script, threads, thread, &pipelines);
            assert_eq!(expected, script.output(), "{context}: not replicated");

            let mut node = Node::alone(threads);
            let conn = node.connect(thread);
            let mut steps = script.steps.iter();
            let mut replies = Vec::new();
            for &pipeline in &pipelines {
                for step in steps.by_ref().take(pipeline) {
                    node.send_raw(conn, &step.request);
                }
                // Now and then the node's clock stands still, or the log
                // is slow.
                node.now_ms += rng.below(3) as u64;
                node.threads[rng.below(threads)].hold_sync = rng.below(4) == 0;
                node.round();
                for thread in &mut node.threads {
                    thread.hold_sync = false;
                }
                node.settle();
                replies.extend(std::mem::take(node.conns[conn].replies.ready_mut()));
                // No reply is ever anything but the next part of what the
                // other server sends.
                assert!(
                    expected.starts_with(&replies),
                    "{context}: replies differ after {} bytes",
                    replies.len()
                );
            }
            assert_eq!(replies, expected, "{context}");
            assert!(node.conns[conn].replies.is_settled(), "{context}");
            assert_eq!(node.parked_reads(), 0, "{context}");
            for thread in &node.threads {
                assert_eq!(thread.dispatcher.awaiting(), 0, "{context}");
                assert_eq!(
                    thread.dispatcher.replica().unwrap().queued(),
                    0,
                    "{context}"
                );
            }
            // The shards hold what the model holds.
            for n in 0..keys {
                let key = key_name("c0", n);
                let stored = node.stored(&key);
                assert_eq!(
                    stored.as_bytes(),
                    script.model.get(&key),
                    "{context}: final value of {}",
                    String::from_utf8_lossy(&key)
                );
            }
        }
    }
}

#[test]
fn nothing_is_executed_before_the_log_has_it() {
    let mut node = Node::alone(2);
    let near = &keys_of(0, 2, 1)[0];
    let far = &keys_of(1, 2, 1)[0];
    let conn = node.connect(0);
    node.threads[0].hold_sync = true;
    node.threads[1].hold_sync = true;

    node.send(conn, &[b"SET", near, b"1"]);
    node.send(conn, &[b"GET", near]);
    node.send(conn, &[b"PING"]);
    node.send(conn, &[b"SET", far, b"2"]);
    node.send(conn, &[b"MSET", near, b"3", far, b"4"]);
    for _ in 0..5 {
        node.round();
    }
    // The bytes are on their way to the logs and nowhere else.
    assert_eq!(node.replies(conn), "");
    assert_eq!(node.stored(near), "$-1\r\n");
    assert_eq!(node.stored(far), "$-1\r\n");
    assert_eq!(node.parked_reads(), 1);
    assert_eq!(node.replica(0).queued(), 3);
    assert_eq!(node.replica(1).queued(), 2);

    // The shard of the far key syncs first: the replies still wait for
    // the first one.
    node.threads[1].hold_sync = false;
    node.settle();
    assert_eq!(node.replies(conn), "");
    assert_eq!(node.stored(far), "$1\r\n4\r\n");
    assert_eq!(node.stored(near), "$-1\r\n");

    node.threads[0].hold_sync = false;
    node.settle();
    assert_eq!(
        node.replies(conn),
        "+OK\r\n$1\r\n1\r\n+PONG\r\n+OK\r\n+OK\r\n"
    );
    assert_eq!(node.stored(near), "$1\r\n3\r\n");
    assert_eq!(node.parked_reads(), 0);
}

#[test]
fn a_write_is_executed_at_the_time_of_its_log_entry() {
    let mut node = Node::alone(1);
    let conn = node.connect(0);
    node.threads[0].hold_sync = true;
    node.send(conn, &[b"SET", b"k", b"v", b"PX", b"1000"]);
    // The entry is stamped here...
    node.round();
    // ...and is committed 400 ms later. The deadline is counted from the
    // stamp, and a read sees the node's time.
    node.now_ms += 400;
    node.threads[0].hold_sync = false;
    node.settle();
    node.send(conn, &[b"PTTL", b"k"]);
    node.settle();
    assert_eq!(node.replies(conn), "+OK\r\n:600\r\n");

    // The node's clock goes back by 300 ms while the next write is on its
    // way. A read does not see an earlier time than the last write was
    // executed with...
    node.send(conn, &[b"SET", b"j", b"v", b"PX", b"1000"]);
    node.round();
    node.now_ms -= 300;
    node.settle();
    node.send(conn, &[b"PTTL", b"j"]);
    node.settle();
    assert_eq!(node.replies(conn), "+OK\r\n:1000\r\n");
    // ...and afterwards the store's time is the node's again, for
    // whatever the thread does past the log.
    let mut raw = Vec::new();
    encode::command(&mut raw, [&b"PTTL"[..], b"j"]);
    let request = node.parser.parse(&raw).unwrap().request().unwrap();
    let mut queue = ReplyQueue::new();
    node.threads[0]
        .dispatcher
        .dispatch(0, &mut queue, request, &raw);
    assert_eq!(*queue.ready_mut(), b":1300\r\n");
}

#[test]
fn a_shard_without_a_leader_refuses_local_forwarded_and_gathered_commands() {
    // Each shard is one member of three, and the other two are not there:
    // nobody is elected.
    let replicas = (0..2)
        .map(|shard| member(1, &[1, 2, 3], shard, 2))
        .collect();
    let mut node = Node::new(replicas);
    let near = keys_of(0, 2, 2);
    let far = keys_of(1, 2, 2);
    let conn = node.connect(0);

    let commands: Vec<Vec<&[u8]>> = vec![
        // Local, a write and a read.
        vec![b"SET", &near[0], b"v"],
        vec![b"GET", &near[0]],
        vec![b"DEL", &near[0], &near[1]],
        vec![b"MGET", &near[0], &near[1]],
        // Forwarded.
        vec![b"SET", &far[0], b"v"],
        vec![b"TTL", &far[0]],
        vec![b"INCR", &far[0]],
        // Gathered from both shards.
        vec![b"DEL", &near[0], &far[0], &near[1]],
        vec![b"MSET", &far[0], b"1", &near[0], b"2"],
        vec![b"MGET", &far[0], &near[0], &far[1]],
        vec![b"EXISTS", &near[0], &far[0]],
        // Gathered from the other shard alone.
        vec![b"EXISTS", &far[0], &far[1]],
        // A read of every shard.
        vec![b"DBSIZE"],
    ];
    for command in &commands {
        node.send(conn, command);
    }
    // What reads no store is answered as ever, and what describes the
    // node is answered from what it holds.
    node.send(conn, &[b"PING"]);
    node.send(conn, &[b"DEBUG", b"KEYS"]);
    node.send(conn, &[b"INFO", b"keyspace"]);
    node.send(conn, &[b"GET"]);
    node.settle();
    let expected = TRY_AGAIN.repeat(commands.len())
        + "+PONG\r\n:0\r\n$12\r\n# Keyspace\r\n\r\n"
        + "-ERR wrong number of arguments for 'get' command\r\n";
    assert_eq!(node.replies(conn), expected);
    assert!(node.conns[conn].replies.is_settled());
    assert!(!node.conns[conn].replies.is_aborted());
    assert_eq!(node.parked_reads(), 0);
    for thread in &node.threads {
        assert_eq!(thread.dispatcher.awaiting(), 0);
        assert_eq!(thread.dispatcher.store().len(), 0);
    }
}

/// A shard that refuses its part of a command after the other shards took
/// theirs: a read is answered with the error, which is true of a read. A
/// write is answered with it only if no shard did its part; else no reply
/// is true and the connection is closed.
#[test]
fn a_multi_key_write_that_one_shard_refused_and_another_did_has_no_reply() {
    let mut node = Node::alone(3);
    let near = keys_of(0, 3, 2);
    let far = keys_of(1, 3, 2);
    let other = keys_of(2, 3, 2);
    let conn = node.connect(0);
    for key in near.iter().chain(&far).chain(&other) {
        node.send(conn, &[b"SET", key, b"old"]);
    }
    node.settle();
    assert_eq!(node.replies(conn), "+OK\r\n".repeat(6));

    // The log of shard 1 fails: the shard takes nothing any more.
    node.replica(1).wal_failed();
    let (del, mset, reads) = (node.connect(0), node.connect(0), node.connect(0));
    node.send(del, &[b"PING"]);
    node.send(del, &[b"DEL", &near[0], &far[0], &other[0]]);
    node.send(del, &[b"PING"]);
    node.send(mset, &[b"MSET", &far[1], b"new", &near[1], b"new"]);
    node.send(reads, &[b"MGET", &near[1], &far[1]]);
    node.send(reads, &[b"EXISTS", &far[0], &far[1], &near[1]]);
    // A command that needs nothing of that shard is not disturbed.
    node.send(reads, &[b"MGET", &near[1], &other[0]]);
    node.settle();
    assert_eq!(
        node.replies(reads),
        TRY_AGAIN.repeat(2) + "*2\r\n$3\r\nnew\r\n$-1\r\n"
    );
    assert!(node.conns[reads].replies.is_settled());
    assert!(!node.conns[reads].replies.is_aborted());
    // The other shards did their parts of the writes: an error would say
    // that nothing was done. What was asked before is answered, and
    // nothing after.
    assert_eq!(node.replies(del), "+PONG\r\n");
    assert_eq!(node.replies(mset), "");
    for conn in [del, mset] {
        let queue = &node.conns[conn].replies;
        assert!(queue.is_aborted() && queue.is_cut_off() && queue.is_settled());
    }
    assert_eq!(node.stored(&near[0]), "$-1\r\n");
    assert_eq!(node.stored(&other[0]), "$-1\r\n");
    assert_eq!(node.stored(&near[1]), "$3\r\nnew\r\n");
    assert_eq!(node.stored(&far[0]), "$3\r\nold\r\n");
    assert_eq!(node.stored(&far[1]), "$3\r\nold\r\n");
    assert_eq!(node.parked_reads(), 0);

    // The same from the thread whose shard refuses.
    let conn = node.connect(1);
    node.send(conn, &[b"DEL", &far[0], &near[1]]);
    node.settle();
    assert_eq!(node.replies(conn), "");
    assert!(node.conns[conn].replies.is_aborted());
    let conn = node.connect(1);
    node.send(conn, &[b"GET", &far[0]]);
    node.send(conn, &[b"GET", &near[1]]);
    node.settle();
    assert_eq!(node.replies(conn), TRY_AGAIN.to_owned() + "$-1\r\n");

    // Every shard of a write refuses its part: nothing was done, and the
    // reply says so.
    node.replica(2).wal_failed();
    let conn = node.connect(0);
    node.send(conn, &[b"DEL", &far[0], &other[1]]);
    node.send(conn, &[b"MSET", &other[1], b"new", &far[1], b"new"]);
    node.settle();
    assert_eq!(node.replies(conn), TRY_AGAIN.repeat(2));
    assert!(!node.conns[conn].replies.is_aborted());
    assert_eq!(node.stored(&other[1]), "$3\r\nold\r\n");
    assert_eq!(node.stored(&far[1]), "$3\r\nold\r\n");
}

#[test]
fn a_request_too_long_for_the_log_is_an_error() {
    let mut node = Node::alone(2);
    let near = &keys_of(0, 2, 1)[0];
    let far = &keys_of(1, 2, 2);
    let long = vec![b'x'; MAX_REQUEST_LEN];
    let error = format!(
        "-ERR the request is too long to be replicated: more than {MAX_REQUEST_LEN} bytes\r\n"
    );
    let conn = node.connect(0);
    node.send(conn, &[b"SET", near, &long]);
    node.send(conn, &[b"SET", &far[0], &long]);
    // The part of the one shard that is asked is too long.
    node.send(conn, &[b"MSET", &far[0], &long, &far[1], b"short"]);
    node.send(conn, &[b"GET", &far[1]]);
    node.settle();
    assert_eq!(node.replies(conn), error.repeat(3) + "$-1\r\n");

    // One shard's part is too long, the other's is not and is stored: the
    // error would say that nothing was.
    node.send(
        conn,
        &[b"MSET", near, b"short", &far[0], &long, &far[1], b"short"],
    );
    node.settle();
    assert_eq!(node.replies(conn), "");
    assert!(node.conns[conn].replies.is_aborted());
    assert_eq!(node.stored(near), "$5\r\nshort\r\n");
    assert_eq!(node.stored(&far[1]), "$-1\r\n");
}

#[test]
fn an_unknown_outcome_closes_the_connection_after_the_replies_before_it() {
    let mut node = Node::alone(2);
    let near = keys_of(0, 2, 2);
    let far = &keys_of(1, 2, 1)[0];
    let conn = node.connect(0);
    node.send(conn, &[b"SET", &near[0], b"1"]);
    node.settle();

    // A read on its way to the other thread, then a write that reaches
    // the log of this thread's shard, whose bytes never get to the disk.
    node.threads[0].hold_sync = true;
    node.send(conn, &[b"GET", far]);
    node.send(conn, &[b"SET", &near[0], b"2"]);
    node.send(conn, &[b"PING"]);
    assert!(node.finish(0));
    assert_eq!(node.replica(0).queued(), 1);
    node.replica(0).wal_failed();
    // Taken after the failure: these are known not to have happened.
    node.send(conn, &[b"SET", &near[1], b"3"]);
    node.send(conn, &[b"GET", &near[1]]);
    assert!(node.finish(0));

    // Whether the write will count is not known here. The reply before it
    // is still owed; nothing after it is ever sent.
    let queue = &mut node.conns[conn].replies;
    assert!(queue.is_aborted() && !queue.is_cut_off());
    assert_eq!(node.replies(conn), "+OK\r\n");
    node.settle();
    let queue = &mut node.conns[conn].replies;
    assert!(queue.is_aborted() && queue.is_cut_off() && queue.is_settled());
    assert_eq!(node.replies(conn), "$-1\r\n");
    assert_eq!(node.stored(&near[0]), "$1\r\n1\r\n");
    assert_eq!(node.parked_reads(), 0);
    assert_eq!(node.replica(0).queued(), 0);
}

#[test]
fn an_unknown_outcome_on_another_thread_closes_the_connection_too() {
    let mut node = Node::alone(2);
    let near = &keys_of(0, 2, 1)[0];
    let far = keys_of(1, 2, 2);
    let whole = node.connect(0);
    let part = node.connect(0);
    let reader = node.connect(0);

    node.threads[1].hold_sync = true;
    node.send(whole, &[b"INCR", &far[0]]);
    node.send(whole, &[b"PING"]);
    node.send(part, &[b"DEL", &far[0], near, &far[1]]);
    node.send(reader, &[b"GET", &far[0]]);
    assert!(node.pass(0, 1));
    assert!(node.finish(1));
    assert_eq!(node.replica(1).queued(), 3);
    node.replica(1).wal_failed();
    node.settle();

    // The forwarded write and the part of the `DEL` were in the log.
    for conn in [whole, part] {
        let queue = &mut node.conns[conn].replies;
        assert!(queue.is_aborted() && queue.is_cut_off() && queue.is_settled());
        assert_eq!(node.replies(conn), "");
    }
    // The read was not, and nothing happened for it.
    assert_eq!(node.replies(reader), TRY_AGAIN);
    assert!(!node.conns[reader].replies.is_aborted());
    assert_eq!(node.threads[0].dispatcher.awaiting(), 0);
    assert_eq!(node.parked_reads(), 0);
}

#[test]
fn a_connection_given_up_is_released_only_when_its_operations_have_come_back() {
    let mut node = Node::alone(2);
    let near = keys_of(0, 2, 2);
    let far = &keys_of(1, 2, 1)[0];
    let conn = node.connect(0);
    let other = node.connect(0);
    node.threads[0].hold_sync = true;
    node.threads[1].hold_sync = true;

    node.send(conn, &[b"SET", &near[0], b"1"]);
    node.send(conn, &[b"GET", &near[0]]);
    node.send(conn, &[b"INCR", far]);
    node.send(conn, &[b"MGET", &near[0], far, &near[1]]);
    node.send(conn, &[b"DEL", &near[1], far]);
    node.send(other, &[b"GET", &near[0]]);
    node.round();
    let outstanding = node.conns[conn].replies.outstanding();
    assert_eq!(outstanding, 1 + 1 + 1 + 3 + 2);
    assert_eq!(node.parked_reads(), 4);

    // The client is gone. Its slots stay until every result is in: the
    // thread must not give the connection's number to another one before.
    node.conns[conn].replies.abandon();
    assert!(!node.conns[conn].replies.is_settled());
    for _ in 0..3 {
        node.round();
        assert_eq!(node.conns[conn].replies.outstanding(), outstanding);
    }

    node.threads[0].hold_sync = false;
    node.settle();
    // What needed only this thread's shard is back.
    assert_eq!(node.conns[conn].replies.outstanding(), 1 + 1 + 1);
    assert!(!node.conns[conn].replies.is_settled());
    assert_eq!(node.replies(other), "$1\r\n1\r\n");

    node.threads[1].hold_sync = false;
    node.settle();
    let queue = &mut node.conns[conn].replies;
    assert!(queue.is_settled() && !queue.is_aborted());
    assert_eq!(queue.buffered(), 0);
    assert_eq!(node.replies(conn), "");
    assert_eq!(node.parked_reads(), 0);
    // Its writes happened all the same.
    assert_eq!(node.stored(&near[0]), "$1\r\n1\r\n");
    assert_eq!(node.stored(far), "$-1\r\n");
}

/// Two keys of every shard of a node with `threads` threads.
fn two_of_every_shard(threads: usize) -> Vec<Vec<u8>> {
    (0..threads)
        .flat_map(|shard| keys_of(shard, threads, 2))
        .collect()
}

fn command<'a>(name: &'a [u8], keys: &'a [Vec<u8>]) -> Vec<&'a [u8]> {
    std::iter::once(name)
        .chain(keys.iter().map(Vec::as_slice))
        .collect()
}

/// The reply to `INFO keyspace` of a server that holds `keys` keys.
fn keyspace(keys: usize) -> String {
    let text = format!("# Keyspace\r\ndb0:keys={keys},expires=0,avg_ttl=0\r\n");
    bulk(text.as_bytes())
}

/// Connection `conn` of `node` sets `keys`, then sends `after` in the same
/// pipeline: nothing is answered when the requests are in, and once the
/// log has the writes, `after` is answered with `expected`.
#[track_caller]
fn after_the_writes(
    node: &mut Node,
    conn: usize,
    keys: &[Vec<u8>],
    after: &[&[u8]],
    expected: &str,
) {
    for key in keys {
        node.send(conn, &[b"SET", key, b"v"]);
    }
    node.send(conn, after);
    assert_eq!(node.replies(conn), "", "answered before the log has it");
    node.settle();
    let written = "+OK\r\n".repeat(keys.len());
    assert_eq!(node.replies(conn), written + expected, "{after:?}");
    assert!(node.conns[conn].replies.is_settled());
    assert_eq!(node.parked_reads(), 0);
    // For the next command: a node without keys.
    node.send(conn, &command(b"DEL", keys));
    node.settle();
    assert_eq!(node.replies(conn), format!(":{}\r\n", keys.len()));
}

/// Every thread count up to four, and a connection of every thread.
fn every_connection(mut test: impl FnMut(&mut Node, usize, &[Vec<u8>])) {
    for threads in 1..=4 {
        let keys = two_of_every_shard(threads);
        let mut node = Node::alone(threads);
        for thread in 0..threads {
            let conn = node.connect(thread);
            test(&mut node, conn, &keys);
        }
    }
}

#[test]
fn dbsize_counts_the_writes_before_it_in_the_pipeline() {
    every_connection(|node, conn, keys| {
        let expected = format!(":{}\r\n", keys.len());
        after_the_writes(node, conn, keys, &[b"DBSIZE"], &expected);
    });
}

#[test]
fn info_counts_the_writes_before_it_in_the_pipeline() {
    every_connection(|node, conn, keys| {
        let expected = keyspace(keys.len());
        after_the_writes(node, conn, keys, &[b"INFO", b"keyspace"], &expected);
    });
    // Every section that holds a figure of the shards waits, and so does
    // `INFO` as a whole.
    let mut node = Node::alone(2);
    let conn = node.connect(0);
    let keys = two_of_every_shard(2);
    for section in ["", "memory", "stats", "persistence"] {
        node.send(conn, &[b"SET", &keys[0], b"v"]);
        let sections: Vec<Vec<u8>> = section.split_whitespace().map(Vec::from).collect();
        node.send(conn, &command(b"INFO", &sections));
        assert_eq!(node.replies(conn), "");
        node.settle();
        let replies = node.replies(conn);
        assert!(replies.starts_with("+OK\r\n$"), "{section}: {replies}");
    }
}

#[test]
fn debug_keys_counts_the_writes_before_it_in_the_pipeline() {
    every_connection(|node, conn, keys| {
        // The keys of the shard of the connection's thread.
        after_the_writes(node, conn, keys, &[b"DEBUG", b"KEYS"], ":2\r\n");
    });
}

#[test]
fn exists_and_mget_on_every_shard_see_the_writes_before_them_in_the_pipeline() {
    every_connection(|node, conn, keys| {
        let expected = format!(":{}\r\n", keys.len());
        after_the_writes(node, conn, keys, &command(b"EXISTS", keys), &expected);
        let expected = format!("*{}\r\n", keys.len()) + &bulk(b"v").repeat(keys.len());
        after_the_writes(node, conn, keys, &command(b"MGET", keys), &expected);
    });
}

#[test]
fn what_reads_no_store_does_not_wait_for_the_log() {
    let mut node = Node::alone(1);
    let conn = node.connect(0);
    let commands: [&[&[u8]]; 6] = [
        &[b"PING"],
        &[b"INFO", b"server"],
        &[b"INFO", b"clients", b"replication"],
        &[b"DEBUG", b"CORE"],
        &[b"DEBUG", b"SHARD", b"k"],
        &[b"LASTSAVE"],
    ];
    for command in commands {
        node.send(conn, command);
        assert!(!node.replies(conn).is_empty(), "{command:?} waits");
        assert!(node.conns[conn].replies.is_settled());
    }
    // With more threads the sections of `INFO` still take a round trip
    // to the other threads, which answer when they are asked.
    let mut node = Node::alone(2);
    let conn = node.connect(0);
    node.threads[1].hold_sync = true;
    node.send(conn, &[b"SET", &keys_of(1, 2, 1)[0], b"v"]);
    let other = node.connect(0);
    node.send(other, &[b"INFO", b"server"]);
    node.settle();
    assert!(node.replies(other).starts_with('$'));
    assert_eq!(node.replies(conn), "", "the write is not in the log");
}

/// A replicated shard has no transactions: everything from `MULTI` to
/// `EXEC` is refused, behind the replies to the commands before it, and
/// nothing of it reaches the log.
#[test]
fn a_transaction_is_refused_in_its_place_in_the_pipeline() {
    const REFUSED: &str = "-ERR transactions are not available with --peers, nothing was done\r\n";
    let aborted = REFUSED.replace("-ERR ", "-EXECABORT Transaction discarded because of: ");
    let mut node = Node::alone(2);
    let near = &keys_of(0, 2, 1)[0];
    let far = &keys_of(1, 2, 1)[0];
    for key in [near, far] {
        let conn = node.connect(0);
        node.threads[0].hold_sync = true;
        node.threads[1].hold_sync = true;
        node.send(conn, &[b"SET", key, b"1"]);
        node.send(conn, &[b"MULTI"]);
        node.send(conn, &[b"SET", key, b"2"]);
        node.send(conn, &[b"EXEC"]);
        for _ in 0..5 {
            node.round();
        }
        assert_eq!(node.replies(conn), "", "the first write is not in the log");
        node.threads[0].hold_sync = false;
        node.threads[1].hold_sync = false;
        node.settle();
        assert_eq!(
            node.replies(conn),
            format!("+OK\r\n+OK\r\n{REFUSED}{aborted}")
        );
        assert_eq!(node.stored(key), "$1\r\n1\r\n");

        // It is over, and so it is after a `DISCARD`.
        let in_between: [&[&[u8]]; 5] = [
            &[b"PING"],
            &[b"MEMBER", b"LIST"],
            &[b"NOPE"],
            &[b"MULTI"],
            &[b"GET", key],
        ];
        node.send(conn, &[b"MULTI"]);
        for command in in_between {
            node.send(conn, command);
        }
        node.send(conn, &[b"DISCARD"]);
        node.send(conn, &[b"SET", key, b"3"]);
        node.send(conn, &[b"EXEC"]);
        node.settle();
        assert_eq!(
            node.replies(conn),
            format!(
                "+OK\r\n{}+OK\r\n+OK\r\n-ERR EXEC without MULTI\r\n",
                REFUSED.repeat(5)
            )
        );
        assert_eq!(node.stored(key), "$1\r\n3\r\n");
    }
}

/// Two nodes, one thread each, that replicate the one shard between them.
struct Pair {
    nodes: [Node; 2],
    links: [Links; 2],
}

impl Pair {
    fn new() -> Self {
        let replicas = [1, 2].map(|id| member(id, &[1, 2], 0, 1));
        let mut links = replicas
            .each_ref()
            .map(|replica| Links::new(replica.config().hello(), replica.config().node.id));
        // Node 1 has made the connection, node 2 has accepted it.
        links[0].open(1, Some(2));
        links[1].open(1, None);
        Self {
            nodes: replicas.map(|replica| Node::new(vec![replica])),
            links,
        }
    }

    /// Both nodes end an iteration and what they send each other arrives.
    fn round(&mut self) -> bool {
        let mut busy = false;
        for at in 0..2 {
            busy |= self.nodes[at].finish(0);
            let thread = &mut self.nodes[at].threads[0];
            let replica = thread.dispatcher.replica_mut().unwrap();
            self.links[at].route(&mut thread.out, replica);
            let out = &mut thread.out;
            let sends = std::mem::take(&mut out.sends);
            let peer = 1 - at;
            for (connection, bytes) in sends {
                let replica = self.nodes[peer].replica(0);
                self.links[peer]
                    .received(connection, &bytes, replica)
                    .expect("frames of a member of the group");
            }
        }
        busy
    }

    fn settle(&mut self) {
        let mut quiet = 0;
        while quiet < 2 {
            quiet = if self.round() { 0 } else { quiet + 1 };
        }
    }

    /// Ticks until one node serves the shard; returns (leader, follower).
    fn elect(&mut self) -> (usize, usize) {
        for _ in 0..500 {
            for node in &mut self.nodes {
                node.tick();
            }
            self.settle();
            if let Some(leader) = (0..2).find(|&at| self.nodes[at].serves_all()) {
                return (leader, 1 - leader);
            }
        }
        panic!("no node comes to lead");
    }
}

#[test]
fn a_follower_refuses_with_readonly_and_executes_what_the_leader_logs() {
    let mut pair = Pair::new();
    let (leader, follower) = pair.elect();
    let status = pair.nodes[follower].replica(0).status();
    assert_eq!(
        status,
        ShardStatus::NotLeader {
            leader: leader as u64 + 1
        }
    );

    let writer = pair.nodes[leader].connect(0);
    let refused = pair.nodes[follower].connect(0);
    pair.nodes[leader].send(writer, &[b"SET", b"a", b"1"]);
    pair.nodes[leader].send(writer, &[b"MSET", b"b", b"2", b"c", b"3"]);
    pair.nodes[leader].send(writer, &[b"DEL", b"c", b"missing"]);
    pair.nodes[leader].send(writer, &[b"MGET", b"a", b"b", b"c"]);
    pair.nodes[follower].send(refused, &[b"SET", b"a", b"other"]);
    pair.nodes[follower].send(refused, &[b"GET", b"a"]);
    pair.nodes[follower].send(refused, &[b"DEL", b"a", b"b"]);
    pair.nodes[follower].send(refused, &[b"PING"]);
    pair.settle();
    // The follower hears of the commit with the leader's next message.
    for node in &mut pair.nodes {
        node.tick();
    }
    pair.settle();

    assert_eq!(
        pair.nodes[leader].replies(writer),
        "+OK\r\n+OK\r\n:1\r\n*3\r\n$1\r\n1\r\n$1\r\n2\r\n$-1\r\n"
    );
    assert_eq!(
        pair.nodes[follower].replies(refused),
        read_only(leader as u64 + 1).repeat(3) + "+PONG\r\n"
    );
    // Nobody waits on the follower for the replies to the leader's
    // writes; its store has them all the same.
    for node in &mut pair.nodes {
        assert_eq!(node.stored(b"a"), bulk(b"1"));
        assert_eq!(node.stored(b"b"), bulk(b"2"));
        assert_eq!(node.stored(b"c"), "$-1\r\n");
        assert_eq!(node.parked_reads(), 0);
        assert_eq!(node.replica(0).queued(), 0);
    }
}

#[test]
fn a_follower_refuses_dbsize_and_reports_what_it_holds() {
    let mut pair = Pair::new();
    let (leader, follower) = pair.elect();
    let writer = pair.nodes[leader].connect(0);
    pair.nodes[leader].send(writer, &[b"MSET", b"a", b"1", b"b", b"2"]);
    pair.nodes[leader].send(writer, &[b"DBSIZE"]);
    pair.settle();
    for node in &mut pair.nodes {
        node.tick();
    }
    pair.settle();
    assert_eq!(pair.nodes[leader].replies(writer), "+OK\r\n:2\r\n");

    // A read like any other: only the leader answers it. What describes
    // the node is answered by the follower as well, from its own store.
    let asking = pair.nodes[follower].connect(0);
    pair.nodes[follower].send(asking, &[b"DBSIZE"]);
    pair.nodes[follower].send(asking, &[b"DEBUG", b"KEYS"]);
    pair.nodes[follower].send(asking, &[b"INFO", b"keyspace"]);
    pair.settle();
    assert_eq!(
        pair.nodes[follower].replies(asking),
        read_only(leader as u64 + 1) + ":2\r\n" + &keyspace(2)
    );
    assert_eq!(pair.nodes[follower].parked_reads(), 0);
}
