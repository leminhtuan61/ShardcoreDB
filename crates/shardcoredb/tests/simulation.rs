//! Reply ordering under every interleaving the threads of a server could
//! produce, without threads.
//!
//! The parts of a server thread that decide what is executed where and in
//! which order replies go out (`Session`, `Dispatcher`, `ReplyQueue`) do no
//! I/O. Here several of them are wired together with queues standing in for
//! the rings, and a seeded scheduler decides, step by step, which connection
//! receives a few more bytes, which batch is handed over and which is
//! processed. Each connection runs a random script and must end up with
//! exactly the replies of the single-threaded model, and at no point with
//! anything but a prefix of them.
//!
//! The scheduler also decides when a client reads replies, and the
//! connections follow the server's rules for clients that do not
//! (`OutputLimits`, with small random limits): a connection whose pending
//! output is over the limit parses no more requests, holds the input that
//! still arrives, and resumes once enough has been read. Now and then a
//! connection is given up in the middle of its script, as the server does
//! with one that exceeds the hard limit; the results still on their way to
//! it must be dropped without disturbing anyone.
//!
//! Replies that are ready wait for the rest of their pipeline, as the
//! server makes them (`ReplyQueue::hold_back`): a client gets to read only
//! once the queue lets go of them, or once the scheduler decides that the
//! server has waited long enough. Whatever the interleaving, every reply
//! must still arrive.
//!
//! Every interleaving is also run with hot-key copies that are made after a
//! few reads (`HotConfig` below): reads are then answered from copies on
//! the connection's own thread, and must still see every write the
//! connection made before them.
//!
//! A failure names its seed, and replays exactly.

mod common;

use std::collections::VecDeque;

use common::script::{Rng, Script, key_name};
use shardcoredb::dispatch::{Batch, Dispatcher, shard_of};
use shardcoredb::hot::HotConfig;
use shardcoredb::replies::{OutputLimits, ReplyQueue};
use shardcoredb::session::{Flow, ProtocolError, Session};
use shardcoredb_resp::Parser;
use shardcoredb_storage::{Engine, ShardStore};

/// Most keys one connection uses.
const MAX_KEYS: usize = 12;
/// Most results a single command of a script can wait for: the keys of an
/// `MGET`, `DEL` or `EXISTS`.
const MAX_PARTS: usize = 6;

struct Conn {
    /// The simulated thread that accepted the connection.
    node: usize,
    session: Session,
    replies: ReplyQueue,
    input: Vec<u8>,
    /// How much of `input` the server has received.
    fed: usize,
    expected: Vec<u8>,
    /// How many bytes of replies the client has read; they are no longer in
    /// the queue's ready buffer.
    taken: usize,
    /// How much of the replies (read or ready) has been compared with
    /// `expected`.
    checked: usize,
    /// The server has begun to send the ready replies: they no longer wait
    /// for the rest of their pipeline.
    sending: bool,
    /// No requests are parsed: the pending output is over the limit.
    paused: bool,
    /// The connection was given up.
    killed: bool,
    script: Script,
}

impl Conn {
    /// Parses held input followed by `data` until the limit is reached, as
    /// the server's event loop does.
    fn feed(&mut self, id: usize, data: &[u8], node: &mut Node, limits: &OutputLimits) {
        let dispatcher = &mut node.dispatcher;
        let replies = &mut self.replies;
        let fed = self.session.feed(data, &mut node.parser, |request, raw| {
            dispatcher.dispatch(id as u32, replies, request, raw);
            if limits.is_over(replies, 0) {
                Flow::Stop
            } else {
                Flow::Continue
            }
        });
        if let Err(ProtocolError(message)) = fed {
            panic!("connection {id}: protocol error: {message}");
        }
        self.paused = limits.is_over(&self.replies, 0);
    }
}

struct Node {
    /// The shard is the storage engine the server runs with, so this also
    /// checks the engine against the model.
    dispatcher: Dispatcher<Engine>,
    parser: Parser,
}

enum Action {
    /// A connection receives more input.
    Feed(usize),
    /// A client reads some of the replies that are ready.
    Read(usize),
    /// A paused connection whose output has drained takes requests again.
    Resume(usize),
    /// A connection is given up.
    Kill(usize),
    /// A thread hands its open batch for another thread to the ring.
    HandOver(usize, usize),
    /// A thread takes a batch from one of its rings.
    Receive(usize, usize),
}

/// Runs one interleaving; returns how often ready replies were found
/// waiting for the rest of their pipeline, and how many reads were answered
/// from hot-key copies and writes held for them.
fn run(seed: u64, threads: usize, hot: bool) -> (usize, u64, u64) {
    let mut rng = Rng::new(seed ^ (threads as u64) << 48);
    let context = format!("seed {seed}, {threads} threads, hot keys {hot}");
    let ring_capacity = rng.between(1, 4);
    let max_chunk = [1, 7, 64, 4096][rng.below(4)];
    let limits = OutputLimits {
        soft: [0, 1, 64, 300, 5_000, 1 << 20][rng.below(6)],
        hard: 0,
        max_outstanding: [1, 2, 5, 1024][rng.below(4)],
    };
    // One connection in a few runs is given up on the way.
    let mut kill = (rng.below(4) == 0).then(|| rng.below(6));
    let context = format!("{context}, {limits:?}");

    let mut nodes: Vec<Node> = (0..threads)
        .map(|id| {
            let mut dispatcher = Dispatcher::new(id, threads, Engine::new());
            // Copies made after a few reads and given up after a short
            // window, so that both happen many times in one script.
            dispatcher.set_hot_keys(hot.then_some(HotConfig {
                sample: 1,
                window: 32,
                promote: 3,
                keep: 1,
                max_keys: 4,
                max_value: 32 * 1024,
                write_share: 4,
                cooldown: 0,
            }));
            // Any time after the deadlines "in the past" of the scripts.
            dispatcher.set_now_ms(1_700_000_000_000 + id as u64);
            Node {
                dispatcher,
                parser: Parser::new(),
            }
        })
        .collect();
    let mut conns: Vec<Conn> = (0..rng.between(1, 6))
        .map(|id| {
            let keys = rng.between(1, MAX_KEYS);
            let len = rng.between(1, 150);
            let script = Script::generate(&mut rng, &format!("c{id}"), keys, len);
            Conn {
                node: rng.below(threads),
                session: Session::new(),
                replies: ReplyQueue::with_estimate(limits.initial_estimate()),
                input: script.input(),
                fed: 0,
                expected: script.output(),
                taken: 0,
                checked: 0,
                sending: false,
                paused: false,
                killed: false,
                script,
            }
        })
        .collect();
    // rings[from][to]
    let mut rings: Vec<Vec<VecDeque<Batch>>> = (0..threads)
        .map(|_| (0..threads).map(|_| VecDeque::new()).collect())
        .collect();

    // The largest reply of any script: no single result is longer.
    let largest = conns
        .iter()
        .flat_map(|conn| &conn.script.steps)
        .map(|step| step.reply.len())
        .max()
        .unwrap_or(0);

    let mut held = 0;
    loop {
        let mut actions = Vec::new();
        for (id, conn) in conns.iter_mut().enumerate() {
            if conn.killed {
                continue;
            }
            if conn.fed < conn.input.len() {
                actions.push(Action::Feed(id));
            }
            if !conn.replies.ready_mut().is_empty() {
                if !conn.sending {
                    if !conn.replies.hold_back() {
                        conn.sending = true;
                    } else if rng.below(16) == 0 {
                        // The server has waited long enough.
                        conn.replies.send_now();
                        conn.sending = true;
                    } else {
                        held += 1;
                    }
                }
                if conn.sending {
                    actions.push(Action::Read(id));
                }
            }
            if conn.paused && limits.is_under(&conn.replies, 0) {
                actions.push(Action::Resume(id));
            }
            if kill == Some(id) && rng.below(40) == 0 {
                actions.push(Action::Kill(id));
            }
        }
        for (from, node) in nodes.iter_mut().enumerate() {
            for (to, ring) in rings[from].iter().enumerate() {
                if from == to {
                    continue;
                }
                if !node.dispatcher.outgoing_mut(to).is_empty() && ring.len() < ring_capacity {
                    actions.push(Action::HandOver(from, to));
                }
                if !ring.is_empty() {
                    actions.push(Action::Receive(from, to));
                }
            }
        }
        if actions.is_empty() {
            break;
        }

        match actions.swap_remove(rng.below(actions.len())) {
            Action::Feed(id) => {
                let conn = &mut conns[id];
                let end = (conn.fed + rng.between(1, max_chunk)).min(conn.input.len());
                let data = conn.input[conn.fed..end].to_vec();
                if conn.paused {
                    // What arrives before the server has stopped reading.
                    conn.session.hold(&data).unwrap();
                } else {
                    let node = conn.node;
                    conn.feed(id, &data, &mut nodes[node], &limits);
                }
                conn.fed = end;
            }
            Action::Read(id) => {
                let conn = &mut conns[id];
                let ready = conn.replies.ready_mut();
                let count = rng.between(1, ready.len());
                ready.drain(..count);
                conn.sending = !ready.is_empty();
                conn.taken += count;
                // Bytes are compared before they can be read.
                assert!(conn.taken <= conn.checked, "{context}: connection {id}");
            }
            Action::Resume(id) => {
                let conn = &mut conns[id];
                let node = conn.node;
                conn.feed(id, &[], &mut nodes[node], &limits);
            }
            Action::Kill(id) => {
                let conn = &mut conns[id];
                conn.killed = true;
                conn.replies.abandon();
                conn.session.clear();
                kill = None;
            }
            Action::HandOver(from, to) => {
                let batch = std::mem::take(nodes[from].dispatcher.outgoing_mut(to));
                rings[from][to].push_back(batch);
            }
            Action::Receive(from, to) => {
                let mut batch = rings[from][to].pop_front().unwrap();
                nodes[to]
                    .dispatcher
                    .receive(from, &mut batch, |ticket, body| {
                        let conn = &mut conns[ticket.conn as usize];
                        assert_eq!(conn.node, to, "{context}: result sent to the wrong thread");
                        conn.replies.complete(ticket.slot, body);
                    });
                assert!(batch.is_empty());
            }
        }

        for (id, conn) in conns.iter_mut().enumerate() {
            // The figures the limits work with are right...
            let (held, outstanding) = conn.replies.recount();
            let ready = conn.replies.ready_mut().len();
            assert_eq!(
                (conn.replies.buffered(), conn.replies.outstanding()),
                (ready + held, outstanding),
                "{context}: connection {id}"
            );
            if conn.killed {
                assert_eq!(conn.replies.buffered(), 0, "{context}: connection {id}");
                continue;
            }
            if limits.soft == 0 {
                continue;
            }
            // ...and they bound what a connection has under way: a request
            // is only taken below the limits, and adds at most its own
            // parts.
            let most = limits.max_outstanding - 1 + MAX_PARTS;
            assert!(
                outstanding <= most,
                "{context}: connection {id}: {outstanding} results outstanding"
            );
            assert!(
                conn.replies.buffered() <= limits.soft + (most + 1) * largest,
                "{context}: connection {id}: {} bytes buffered",
                conn.replies.buffered()
            );
        }

        // Whatever happened, no connection may have been sent anything but
        // the beginning of what it is due.
        for (id, conn) in conns.iter_mut().enumerate() {
            if conn.killed {
                continue;
            }
            // `ready` continues what the client has read.
            let taken = conn.taken;
            let ready = conn.replies.ready_mut();
            // Only what was added since the last look.
            let checked = conn.checked;
            conn.checked = taken + ready.len();
            if conn.expected.get(checked..conn.checked) == Some(&ready[checked - taken..]) {
                continue;
            }
            let at = taken
                + ready
                    .iter()
                    .zip(&conn.expected[taken..])
                    .position(|(a, b)| a != b)
                    .unwrap_or(conn.expected.len() - taken);
            let mut offset = 0;
            let step = conn
                .script
                .steps
                .iter()
                .position(|step| {
                    offset += step.reply.len();
                    offset > at
                })
                .unwrap_or(conn.script.steps.len());
            panic!(
                "{context}: connection {id}: replies differ at byte {at}, in the reply to \
                 command {step} ({}): got {:?}",
                conn.script.steps.get(step).map_or("-", |s| s.text.as_str()),
                String::from_utf8_lossy(
                    &ready[(at - taken).saturating_sub(20)..(at - taken + 40).min(ready.len())]
                ),
            );
        }
    }

    // Everything was answered...
    for (id, conn) in conns.iter_mut().enumerate() {
        assert!(conn.replies.is_settled(), "{context}: connection {id}");
        assert_eq!(conn.session.buffered(), 0, "{context}: connection {id}");
        if conn.killed {
            continue;
        }
        assert_eq!(conn.fed, conn.input.len(), "{context}: connection {id}");
        assert_eq!(
            conn.taken + conn.replies.ready_mut().len(),
            conn.expected.len(),
            "{context}: connection {id}: replies missing"
        );
    }
    for node in &nodes {
        assert_eq!(node.dispatcher.awaiting(), 0, "{context}");
    }
    // ...and the shards together hold what the models hold, every key on
    // the shard it hashes to.
    // (A connection that was given up did not run its script to the end.)
    for (id, conn) in conns.iter().enumerate().filter(|(_, conn)| !conn.killed) {
        for n in 0..MAX_KEYS {
            let key = key_name(&format!("c{id}"), n);
            // Asked of the thread that owns the key, so answered at once.
            let node = &mut nodes[shard_of(&key, threads)];
            let mut queue = ReplyQueue::new();
            let mut raw = Vec::new();
            shardcoredb_resp::encode::command(&mut raw, [&b"GET"[..], &key]);
            let request = node.parser.parse(&raw).unwrap().request().unwrap();
            node.dispatcher.dispatch(0, &mut queue, request, &raw);
            assert_eq!(
                *queue.ready_mut(),
                conn.script.model.get(&key),
                "{context}: final value of {}",
                String::from_utf8_lossy(&key)
            );
        }
    }
    // Nothing else is stored (expired keys may still be counted).
    let stored: usize = nodes.iter().map(|node| node.dispatcher.store().len()).sum();
    assert!(stored <= conns.len() * MAX_KEYS, "{context}: {stored} keys");
    let hits = nodes
        .iter()
        .map(|node| node.dispatcher.hot_stats().hits)
        .sum();
    let writes = nodes
        .iter()
        .map(|node| node.dispatcher.hot_stats().writes)
        .sum();
    (held, hits, writes)
}

#[test]
fn replies_match_the_model_under_random_interleavings() {
    // SHARDCOREDB_SIMULATION_SEEDS runs more (or fewer) interleavings per
    // thread count.
    let seeds = std::env::var("SHARDCOREDB_SIMULATION_SEEDS")
        .ok()
        .and_then(|seeds| seeds.parse().ok())
        .unwrap_or(150);
    let mut counts = vec![1, 2, 3, 5, 8];
    counts.extend(common::many_threads());
    for threads in counts {
        for hot in [false, true] {
            let (mut held, mut hits, mut writes) = (0, 0, 0);
            for seed in 0..seeds {
                let run = run(seed, threads, hot);
                held += run.0;
                hits += run.1;
                writes += run.2;
            }
            // With one thread nothing is ever outstanding; with more,
            // replies do wait for the rest of their pipeline.
            assert_eq!(held == 0, threads == 1 || seeds == 0, "{threads} threads");
            // Copies are made, used and written through whenever there is
            // more than one thread.
            let used = hot && threads > 1 && seeds > 0;
            assert_eq!(
                hits > 0,
                used,
                "{threads} threads, hot keys {hot}: {hits} hits"
            );
            assert_eq!(
                writes > 0,
                used,
                "{threads} threads, hot keys {hot}: {writes} writes"
            );
            if hot {
                eprintln!("{threads} threads: {hits} reads from copies, {writes} held writes");
            }
        }
    }
}
