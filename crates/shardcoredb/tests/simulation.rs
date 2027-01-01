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
//! With the `replication` feature, every interleaving is run once more with
//! shards that are replicated (each the only member of its group): a
//! command on a key then waits for its shard's log. The scheduler decides
//! as well when a thread ends an iteration, which is when its shard
//! proposes what it has taken and executes what is committed, and when the
//! bytes a shard wants in its log count as synced. The replies must be the
//! same.
//!
//! A failure names its seed, and replays exactly.

mod common;

use std::collections::VecDeque;

use common::script::{Rng, Script, key_name};
#[cfg(feature = "replication")]
use shardcoredb::dispatch::replicated::Waiting;
use shardcoredb::dispatch::{Batch, Dispatcher, shard_of};
use shardcoredb::hot::HotConfig;
use shardcoredb::replies::{OutputLimits, ReplyQueue};
use shardcoredb::session::{Flow, ProtocolError, Session};
#[cfg(feature = "replication")]
use shardcoredb_replication::node::{NodeView, ShardStatus};
#[cfg(feature = "replication")]
use shardcoredb_replication::shard::Output;
use shardcoredb_resp::Parser;
use shardcoredb_storage::{Engine, ShardStore};

/// Most keys one connection uses.
const MAX_KEYS: usize = 12;
/// Most results a single command of a script can wait for: the keys of an
/// `MGET`, `DEL` or `EXISTS`, and for an `MGET` on keys of several shards
/// the word that all of them have accepted it.
const MAX_PARTS: usize = 6 + 1;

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
        // Chosen once for all the requests received together, as the
        // server's event loop does.
        #[cfg(feature = "replication")]
        let replicated = node.log.is_some();
        #[cfg(not(feature = "replication"))]
        let replicated = false;
        let fed = self.session.feed(data, &mut node.parser, |request, raw| {
            if replicated {
                #[cfg(feature = "replication")]
                dispatcher.dispatch_replicated(id as u32, replies, request, raw);
            } else {
                dispatcher.dispatch(id as u32, replies, request, raw);
            }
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
        #[cfg(feature = "replication")]
        if let Some(log) = &mut node.log {
            log.dirty = true;
        }
    }
}

/// What a thread with a replicated shard has besides its dispatcher.
#[cfg(feature = "replication")]
struct Log {
    /// What the last end of an iteration left to be done.
    out: Output<Waiting>,
    /// How far the shard's log is written and not reported as synced: a
    /// segment and an offset.
    unsynced: Option<(u64, u64)>,
    /// Something has happened since the thread last ended an iteration
    /// with nothing to do.
    dirty: bool,
    now_ms: u64,
}

#[cfg(feature = "replication")]
impl Node {
    /// Ends an iteration, delivering the results for this thread's
    /// connections.
    fn finish(&mut self, id: usize, conns: &mut [Conn], context: &str) {
        let log = self.log.as_mut().unwrap();
        self.dispatcher
            .finish_iteration(log.now_ms, &mut log.out, |ticket, body| {
                let conn = &mut conns[ticket.conn as usize];
                assert_eq!(conn.node, id, "{context}: result sent to the wrong thread");
                conn.replies.complete(ticket.slot, body);
            })
            .unwrap_or_else(|fatal| panic!("{context}: thread {id}: {fatal}"));
        if !log.out.wal.is_empty() || log.out.sync {
            log.unsynced = Some((log.out.wal_segment, log.out.wal_end()));
        }
        log.dirty = !log.out.is_empty();
    }

    /// The shard's log is synced as far as it was written.
    fn sync(&mut self) {
        let log = self.log.as_mut().unwrap();
        let (segment, offset) = log.unsynced.take().unwrap();
        let replica = self.dispatcher.replica_mut().unwrap();
        replica.wal_synced(segment, offset);
        log.dirty = true;
    }

    /// Makes the shard replicated, with this node as the only member of
    /// its group, and has it elect itself.
    fn replicate(&mut self, id: usize, threads: usize, view: &NodeView, now_ms: u64) {
        let replica = common::replicated::only_member(id, threads);
        self.dispatcher.replicate(replica);
        self.log = Some(Log {
            out: Output::new(),
            unsynced: None,
            dirty: false,
            now_ms,
        });
        for _ in 0..1_000 {
            let replica = self.dispatcher.replica_mut().unwrap();
            if replica.status() == ShardStatus::Serving {
                return;
            }
            replica.tick(view);
            self.finish(id, &mut [], "election");
            if self.log.as_ref().unwrap().unsynced.is_some() {
                self.sync();
            }
        }
        panic!("thread {id} does not come to serve its shard");
    }
}

struct Node {
    /// The shard is the storage engine the server runs with, so this also
    /// checks the engine against the model.
    dispatcher: Dispatcher<Engine>,
    parser: Parser,
    /// The shard is replicated.
    #[cfg(feature = "replication")]
    log: Option<Log>,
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
    /// A thread with a replicated shard ends an iteration.
    #[cfg(feature = "replication")]
    Finish(usize),
    /// The log of a thread's shard is synced as far as it is written.
    #[cfg(feature = "replication")]
    Sync(usize),
}

/// Runs one interleaving; returns how often ready replies were found
/// waiting for the rest of their pipeline, and how many reads were answered
/// from hot-key copies and writes held for them. `replicated`: the shards
/// are replicated, which takes the `replication` feature.
fn run(seed: u64, threads: usize, hot: bool, replicated: bool) -> (usize, u64, u64) {
    let mut rng = Rng::new(seed ^ (threads as u64) << 48);
    let context =
        format!("seed {seed}, {threads} threads, hot keys {hot}, replicated {replicated}");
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

    #[cfg(feature = "replication")]
    let view = NodeView::new(threads as u32);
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
            let now_ms = 1_700_000_000_000 + id as u64;
            dispatcher.set_now_ms(now_ms);
            #[cfg_attr(not(feature = "replication"), allow(unused_mut))]
            let mut node = Node {
                dispatcher,
                parser: Parser::new(),
                #[cfg(feature = "replication")]
                log: None,
            };
            #[cfg(feature = "replication")]
            if replicated {
                node.replicate(id, threads, &view, now_ms);
            }
            node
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
            #[cfg(feature = "replication")]
            if let Some(log) = &node.log {
                if log.dirty {
                    actions.push(Action::Finish(from));
                }
                if log.unsynced.is_some() {
                    actions.push(Action::Sync(from));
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
                #[cfg(feature = "replication")]
                if let Some(log) = &mut nodes[to].log {
                    log.dirty = true;
                }
            }
            #[cfg(feature = "replication")]
            Action::Finish(id) => {
                let node = &mut nodes[id];
                let log = node.log.as_mut().unwrap();
                // The thread's clock moves, or stands still.
                log.now_ms += rng.below(3) as u64;
                if rng.below(8) == 0 {
                    node.dispatcher.replica_mut().unwrap().tick(&view);
                }
                node.finish(id, &mut conns, &context);
            }
            #[cfg(feature = "replication")]
            Action::Sync(id) => nodes[id].sync(),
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
        // Nothing is left waiting for a log.
        #[cfg(feature = "replication")]
        if let Some(replica) = node.dispatcher.replica() {
            assert_eq!(replica.queued(), 0, "{context}");
            assert_eq!(node.dispatcher.parked_reads(), 0, "{context}");
        }
    }
    // ...and the shards together hold what the models hold, every key on
    // the shard it hashes to.
    // (A connection that was given up did not run its script to the end.)
    for (id, conn) in conns.iter().enumerate().filter(|(_, conn)| !conn.killed) {
        for n in 0..MAX_KEYS {
            let key = key_name(&format!("c{id}"), n);
            // Asked of the thread that owns the key, so answered at once
            // (also by a replicated shard: this goes past its log).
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
                let run = run(seed, threads, hot, false);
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

#[cfg(feature = "replication")]
#[test]
fn replies_match_the_model_when_every_shard_waits_for_its_log() {
    let seeds = std::env::var("SHARDCOREDB_SIMULATION_SEEDS")
        .ok()
        .and_then(|seeds| seeds.parse().ok())
        .unwrap_or(150);
    let mut counts = vec![1, 2, 3, 5, 8];
    counts.extend(common::many_threads());
    for threads in counts {
        let mut held = 0;
        for seed in 0..seeds {
            let (waiting, hits, writes) = run(seed, threads, false, true);
            held += waiting;
            // A replicated shard has no copies of hot keys.
            assert_eq!((hits, writes), (0, 0), "{threads} threads, seed {seed}");
        }
        // Even with one thread a reply waits now: for the log.
        assert_eq!(held == 0, seeds == 0, "{threads} threads");
    }
}
