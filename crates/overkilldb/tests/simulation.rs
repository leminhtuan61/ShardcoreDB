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
//! A failure names its seed, and replays exactly.

mod common;

use std::collections::VecDeque;

use common::script::{Rng, Script};
use overkilldb::dispatch::{Batch, Dispatcher, shard_of};
use overkilldb::replies::ReplyQueue;
use overkilldb::session::{ProtocolError, Session};
use overkilldb_resp::Parser;
use overkilldb_storage::{Engine, ShardStore};

/// Most keys one connection uses.
const MAX_KEYS: usize = 12;

struct Conn {
    /// The simulated thread that accepted the connection.
    node: usize,
    session: Session,
    replies: ReplyQueue,
    input: Vec<u8>,
    /// How much of `input` the server has received.
    fed: usize,
    expected: Vec<u8>,
    /// How much of the ready replies has been compared with `expected`.
    checked: usize,
    script: Script,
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
    /// A thread hands its open batch for another thread to the ring.
    HandOver(usize, usize),
    /// A thread takes a batch from one of its rings.
    Receive(usize, usize),
}

fn run(seed: u64, threads: usize) {
    let mut rng = Rng::new(seed ^ (threads as u64) << 48);
    let context = format!("seed {seed}, {threads} threads");
    let ring_capacity = rng.between(1, 4);
    let max_chunk = [1, 7, 64, 4096][rng.below(4)];

    let mut nodes: Vec<Node> = (0..threads)
        .map(|id| {
            let mut dispatcher = Dispatcher::new(id, threads, Engine::new());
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
                replies: ReplyQueue::new(),
                input: script.input(),
                fed: 0,
                expected: script.output(),
                checked: 0,
                script,
            }
        })
        .collect();
    // rings[from][to]
    let mut rings: Vec<Vec<VecDeque<Batch>>> = (0..threads)
        .map(|_| (0..threads).map(|_| VecDeque::new()).collect())
        .collect();

    loop {
        let mut actions = Vec::new();
        for (id, conn) in conns.iter().enumerate() {
            if conn.fed < conn.input.len() {
                actions.push(Action::Feed(id));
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
                let node = &mut nodes[conn.node];
                let end = (conn.fed + rng.between(1, max_chunk)).min(conn.input.len());
                let dispatcher = &mut node.dispatcher;
                let replies = &mut conn.replies;
                let fed = conn.session.feed(
                    &conn.input[conn.fed..end],
                    &mut node.parser,
                    |request, raw| dispatcher.dispatch(id as u32, replies, request, raw),
                );
                if let Err(ProtocolError(message)) = fed {
                    panic!("{context}: connection {id}: protocol error: {message}");
                }
                conn.fed = end;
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
                        conn.replies.complete(ticket.slot, ticket.part, body);
                    });
                assert!(batch.is_empty());
            }
        }

        // Whatever happened, no connection may have been sent anything but
        // the beginning of what it is due.
        for (id, conn) in conns.iter_mut().enumerate() {
            let ready = conn.replies.ready_mut();
            // Only what was added since the last look.
            let checked = conn.checked;
            conn.checked = ready.len();
            if conn.expected.get(checked..ready.len()) == Some(&ready[checked..]) {
                continue;
            }
            let at = ready
                .iter()
                .zip(&conn.expected)
                .position(|(a, b)| a != b)
                .unwrap_or(conn.expected.len());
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
                String::from_utf8_lossy(&ready[at.saturating_sub(20)..(at + 40).min(ready.len())]),
            );
        }
    }

    // Everything was answered...
    for (id, conn) in conns.iter_mut().enumerate() {
        assert!(conn.replies.is_settled(), "{context}: connection {id}");
        assert_eq!(
            conn.replies.ready_mut().len(),
            conn.expected.len(),
            "{context}: connection {id}: replies missing"
        );
    }
    for node in &nodes {
        assert_eq!(node.dispatcher.awaiting(), 0, "{context}");
    }
    // ...and the shards together hold what the models hold, every key on
    // the shard it hashes to.
    for (id, conn) in conns.iter().enumerate() {
        for n in 0..MAX_KEYS {
            let key = format!("c{id}:{n}").into_bytes();
            // Asked of the thread that owns the key, so answered at once.
            let node = &mut nodes[shard_of(&key, threads)];
            let mut queue = ReplyQueue::new();
            let mut raw = Vec::new();
            overkilldb_resp::encode::command(&mut raw, [&b"GET"[..], &key]);
            let request = node.parser.parse(&raw).unwrap().request().unwrap();
            node.dispatcher.dispatch(0, &mut queue, request, &raw);
            assert_eq!(
                *queue.ready_mut(),
                conn.script.model.get(&key),
                "{context}: final value of c{id}:{n}"
            );
        }
    }
    // Nothing else is stored (expired keys may still be counted).
    let stored: usize = nodes.iter().map(|node| node.dispatcher.store().len()).sum();
    assert!(stored <= conns.len() * MAX_KEYS, "{context}: {stored} keys");
}

#[test]
fn replies_match_the_model_under_random_interleavings() {
    // OVERKILLDB_SIMULATION_SEEDS runs more (or fewer) interleavings per
    // thread count.
    let seeds = std::env::var("OVERKILLDB_SIMULATION_SEEDS")
        .ok()
        .and_then(|seeds| seeds.parse().ok())
        .unwrap_or(150);
    for threads in [1, 2, 3, 5, 8] {
        for seed in 0..seeds {
            run(seed, threads);
        }
    }
}
