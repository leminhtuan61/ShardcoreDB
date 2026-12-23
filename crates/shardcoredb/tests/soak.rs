//! Soak test of the log cleaner on a running server.
//!
//! The server runs with a memory limit several times larger than the data
//! the clients keep alive, and the clients produce garbage for as long as
//! the test lasts: overwrites with values of another size, deletes, keys
//! that expire after a short time, `SET NX` and counters. Every reply is
//! compared with a model, and all the while a monitor reads `INFO` and the
//! resident memory of the server process and checks that the cleaner keeps
//! up: no write is refused, the figures of the log are consistent, dead
//! bytes stay within a bound and memory does not grow.
//!
//! # Workload
//!
//! Every connection has keys of its own, so that it alone decides what its
//! replies are, and repeats four phases, all connections in step:
//!
//! 1. **Mixed.** Random commands on a fixed set of keys, chosen uniformly
//!    half of the time and with a strong skew the other half: `SET` with a
//!    value of 8 to 12,000 bytes (so most overwrites change the size, and
//!    some values are too large for the log), `SET NX`, `GET`, `DEL`,
//!    `INCR`, and `SET PX` with a time limit between 20 ms and 4 s followed
//!    later by `GET` or `DEL`.
//! 2. **Whole segments die.** A run of keys is written in order and then
//!    deleted in order, except one key in 251: the segments these writes
//!    filled lose nearly everything.
//! 3. **Every segment keeps a few live keys.** The same, except that one
//!    key in 16 is kept, a different one in every run: no segment empties
//!    by itself and the cleaner has to copy from each of them.
//! 4. **Bursts.** The keys of a run are written twenty times over, in
//!    random order and with values of changing size, in one pipeline of
//!    120,000 commands that is sent without waiting for replies: garbage arrives far faster than
//!    the cleaner's steps between requests collect it, and the log fills
//!    up with it.
//!
//! The keys of the first phase stay where they are during the others, as
//! data that lives long among data that does not.
//!
//! # Checks
//!
//! - Every reply is the model's. A key with a time limit may be reported
//!   either way while its deadline is within [`CLOCK_SLACK_MS`] of the
//!   command; before that it must be there and after that it must not.
//! - No write is answered with `-OOM`. The clients keep at most half of the
//!   memory limit alive (each asserts its share, by the size of its items),
//!   so when the log is full at least half of it is garbage, and a server
//!   that refuses a write then has not looked for room.
//! - Each `INFO` sample: the three parts of the dead bytes add up to
//!   `log_dead_bytes`; live and dead bytes fit in the segments; the
//!   segments fit in `used_memory`; the log is within the memory limit;
//!   the cleaner's counters never go down.
//! - Once the cleaner has cleaned its first segment, the dead bytes it can
//!   reclaim (`log_dead_closed_bytes`) stay below [`MAX_DEAD_SHARE`] of the
//!   log while the clients write; the highest share of every phase is
//!   printed.
//! - Between phases the clients pause (a checkpoint): `DBSIZE` and
//!   `log_live_bytes` must then equal the model's number of keys and the
//!   bytes of its items exactly, and the idle cleaner must bring the
//!   reclaimable dead bytes under its threshold.
//! - Resident memory, as its median over each cycle of the phases: it must
//!   never exceed the memory limit by more than
//!   [`RSS_OVER_LIMIT_PER_THREAD`] for every thread, and in a run of at
//!   least [`RSS_CYCLES`] cycles (12 minutes) the last cycle must not
//!   exceed the middle one by more than [`RSS_GROWTH_PER_THREAD`] for
//!   every thread. The first half of a run is the warm-up; a shorter run
//!   has only the first of the two checks.
//! - At the end every key is read back, then everything is deleted and the
//!   log must be empty.
//!
//! # Running it
//!
//! `SHARDCOREDB_SOAK_SECONDS` sets the duration (default 10),
//! `SHARDCOREDB_SOAK_THREADS` the number of server threads (default 2),
//! `SHARDCOREDB_SOAK_LIMIT_MIB` the memory limit per thread (default 32),
//! `SHARDCOREDB_SOAK_CLIENTS` the connections per thread (default 2) and
//! `SHARDCOREDB_SOAK_SEED` the seed. A summary is printed at the end
//! (`--nocapture` shows it).
#![cfg(target_os = "linux")]

mod common;

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::process::{Server, info_text};
use common::script::{Rng, request};

const MIB: u64 = 1 << 20;
/// The memory limit of the server, per thread.
const LIMIT_PER_THREAD: u64 = 32 * MIB;
/// Connections per server thread.
const CLIENTS_PER_THREAD: usize = 2;
/// Keys of the mixed phase, per connection.
const MIXED_KEYS: usize = 4_000;
/// Keys of one run of the other two phases, per connection.
const RUN_KEYS: usize = 6_000;
/// Counters and keys with a time limit, per connection.
const COUNTERS: usize = 200;
const TIMED_KEYS: usize = 1_000;
/// Commands per pipeline at most, and the bytes of requests (and of
/// expected replies) after which a pipeline is sent: small enough for the
/// socket buffers, so a client can write all of it before it reads.
const PIPELINE: usize = 64;
const PIPELINE_BYTES: usize = 16 * 1024;
/// How many times a burst writes the keys of a run over, in one pipeline.
const BURST_ROUNDS: usize = 20;
/// An item of at most this many bytes is stored in the log; a larger one
/// is not, and does not count in `log_live_bytes`.
const MAX_LOG_ITEM: usize = 4096;
/// Bytes of an item's header.
const ITEM_HEADER: usize = 8;

/// How far the time the server acts on may differ from the time the client
/// brackets a command with. The server reads its clock once per iteration
/// of its event loop, and its threads can be kept waiting on a busy
/// machine.
const CLOCK_SLACK_MS: u64 = 1_000;

/// The most the reclaimable dead bytes (`log_dead_closed_bytes`) may be, as
/// a share of the bytes the log holds, once the cleaner has started and
/// while the clients are writing.
///
/// The cleaner starts at a fifth, but its regular step is fixed and the
/// garbage the clients produce is not, so what bounds the garbage under
/// load is the memory limit, at which writes wait for the cleaner: all of
/// the limit but what is alive can be dead then. How close a run gets
/// depends on the machine. In runs of 30 minutes on 2 and on 4 threads and
/// of 10 minutes on 1, on 8 cores, the share stayed below 0.33 outside the
/// bursts and reached 0.45 in them, and 0.82 on 1 thread, where a whole
/// burst is executed between two steps of the cleaner; on a machine with
/// 4 cores the single thread reached 0.67 outside the bursts as well.
///
/// The bound is what a log at the limit allows: of a shard's 30 or so
/// segments, two are open and nearly three hold the live keys of the mixed
/// phase, so at most 0.85 of it can be dead in closed segments. More than
/// 0.90 means the figures are wrong or the limit does not hold. The bound
/// that does not depend on the load is the one at rest: at every
/// checkpoint the cleaner must get below its threshold.
const MAX_DEAD_SHARE: f64 = 0.90;
/// What the median resident memory of the last cycle of the phases may
/// exceed that of the cycle in the middle of the run by, per server
/// thread. In the long runs memory rose for the first 12 minutes at most
/// (from 51 to 65 MiB on 2 threads, as the receive buffers and the
/// allocator's free lists filled) and was level from then on, with single
/// cycles up to 18 MiB above the others on 4 threads.
const RSS_GROWTH_PER_THREAD: u64 = 8 * MIB;
/// The fewest cycles of the phases for which the comparison is made: the
/// first half of the run is the warm-up.
const RSS_CYCLES: usize = 6;
/// What the resident memory of the server may exceed its memory limit by,
/// per thread, at any time: the receive buffers (16 MiB) and as much again
/// for everything else. The long runs stayed below the limit plus 13 MiB
/// per thread.
const RSS_OVER_LIMIT_PER_THREAD: u64 = 32 * MIB;

fn env_number(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// The phases of the workload, in the order they are run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Mixed,
    SegmentsDie,
    SparseSurvivors,
    Burst,
}

const PHASES: [Phase; 4] = [
    Phase::Mixed,
    Phase::SegmentsDie,
    Phase::SparseSurvivors,
    Phase::Burst,
];

/// The kinds of commands, for the summary.
const KINDS: [&str; 8] = [
    "SET",
    "SET NX",
    "SET PX",
    "GET",
    "DEL",
    "INCR",
    "GET (timed)",
    "DEL (timed)",
];

/// What the clients and the monitor share.
struct Shared {
    /// The run is over: finish and verify.
    stop: AtomicBool,
    /// The number of the last checkpoint asked for.
    checkpoint: AtomicU64,
    /// The number of the checkpoint that follows the end of the run; 0
    /// while the run goes on.
    last_checkpoint: AtomicU64,
    /// The number of the last checkpoint that is over.
    resumed: Mutex<u64>,
    wake: Condvar,
    /// Index into [`PHASES`].
    phase: AtomicUsize,
    commands: [AtomicU64; KINDS.len()],
    refused: AtomicU64,
}

/// A stored value: its bytes follow from the seed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Value {
    len: u32,
    seed: u32,
}

impl Value {
    fn write(self, out: &mut Vec<u8>) {
        out.clear();
        let mut state = u64::from(self.seed) << 1 | 1;
        while out.len() < self.len as usize {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let bytes = state.to_le_bytes();
            let take = bytes.len().min(self.len as usize - out.len());
            out.extend_from_slice(&bytes[..take]);
        }
    }
}

/// A key with a time limit, as far as the client can know.
#[derive(Clone, Copy, Debug)]
struct Timed {
    value: Value,
    /// A command whose reply has been read by this time found the key.
    live_until_ms: u64,
    /// A command sent after this time did not.
    dead_after_ms: u64,
}

#[derive(Clone, Copy, Debug)]
enum Op {
    Set(u32, Value),
    SetNx(u32, Value),
    Get(u32),
    Del(u32),
    Incr(u32),
    GetCounter(u32),
    SetPx(u32, Value, u64),
    GetTimed(u32),
    DelTimed(u32),
}

impl Op {
    fn kind(self) -> usize {
        match self {
            Self::Set(..) => 0,
            Self::SetNx(..) => 1,
            Self::SetPx(..) => 2,
            Self::Get(..) | Self::GetCounter(..) => 3,
            Self::Del(..) => 4,
            Self::Incr(..) => 5,
            Self::GetTimed(..) => 6,
            Self::DelTimed(..) => 7,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Reply {
    Ok,
    Nil,
    Int(i64),
    Bulk(Vec<u8>),
    Error(String),
}

fn read_reply(reader: &mut BufReader<TcpStream>) -> Reply {
    let mut line = String::new();
    reader.read_line(&mut line).expect("read a reply");
    let line = line.trim_end();
    assert!(!line.is_empty(), "the server closed the connection");
    let (kind, rest) = line.split_at(1);
    match kind {
        "+" => {
            assert_eq!(rest, "OK", "unexpected status reply");
            Reply::Ok
        }
        "-" => Reply::Error(rest.to_owned()),
        ":" => Reply::Int(rest.parse().expect("an integer reply")),
        "$" if rest == "-1" => Reply::Nil,
        "$" => {
            let len: usize = rest.parse().expect("the length of a bulk reply");
            let mut bytes = vec![0; len + 2];
            reader.read_exact(&mut bytes).expect("read a bulk reply");
            bytes.truncate(len);
            Reply::Bulk(bytes)
        }
        _ => panic!("unexpected reply {line:?}"),
    }
}

/// What a client tells the monitor at a checkpoint: the keys it holds and
/// the bytes of their items that are in the log.
struct Report {
    keys: u64,
    log_bytes: u64,
    live_bytes: u64,
}

struct Client {
    id: usize,
    reader: BufReader<TcpStream>,
    writer: TcpStream,
    rng: Rng,
    shared: Arc<Shared>,
    reports: mpsc::Sender<Report>,
    /// The last checkpoint this client has taken part in.
    checkpoint: u64,
    /// The keys of the mixed phase, then those of the runs.
    values: Vec<Option<Value>>,
    counters: Vec<Option<i64>>,
    timed: Vec<Option<Timed>>,
    /// Bytes of the items the model holds, and the most this client may
    /// keep alive.
    live_bytes: u64,
    budget: u64,
    next_seed: u32,
    /// The pipeline is not sent before [`flush`](Self::flush) is called,
    /// however long it gets.
    burst: bool,
    runs: usize,
    requests: Vec<u8>,
    ops: Vec<Op>,
    scratch: Vec<u8>,
}

fn key(client: usize, class: char, index: u32) -> Vec<u8> {
    format!("soak:{client:02}:{class}:{index:06}").into_bytes()
}

/// Bytes of the item of a value under one of this test's keys (16 bytes).
fn item_bytes(value_len: usize) -> usize {
    ITEM_HEADER + 16 + value_len
}

impl Client {
    fn seed(&mut self) -> u32 {
        self.next_seed = self.next_seed.wrapping_add(1);
        self.next_seed
    }

    /// A value of the mixed phase: mostly small, sometimes too large for
    /// the log.
    fn mixed_value(&mut self) -> Value {
        let len = match self.rng.below(100) {
            0..70 => self.rng.between(8, 128),
            70..90 => self.rng.between(129, 700),
            90..99 => self.rng.between(701, 3_000),
            _ => self.rng.between(4_100, 12_000),
        };
        Value {
            len: len as u32,
            seed: self.seed(),
        }
    }

    /// An index below `count`: uniform, or with most of the weight on the
    /// first few.
    fn pick(&mut self, count: usize, skewed: bool) -> u32 {
        if skewed {
            let unit = self.rng.below(1 << 20) as f64 / f64::from(1 << 20);
            (unit.powi(4) * count as f64) as u32
        } else {
            self.rng.below(count) as u32
        }
    }

    fn push(&mut self, op: Op) {
        let id = self.id;
        let mut value = std::mem::take(&mut self.scratch);
        let request = match op {
            Op::Set(index, v) => {
                v.write(&mut value);
                request(&[b"SET", &key(id, 'v', index), &value])
            }
            Op::SetNx(index, v) => {
                v.write(&mut value);
                request(&[b"SET", &key(id, 'v', index), &value, b"NX"])
            }
            Op::Get(index) => request(&[b"GET", &key(id, 'v', index)]),
            Op::Del(index) => request(&[b"DEL", &key(id, 'v', index)]),
            Op::Incr(index) => request(&[b"INCR", &key(id, 'c', index)]),
            Op::GetCounter(index) => request(&[b"GET", &key(id, 'c', index)]),
            Op::SetPx(index, v, ttl_ms) => {
                v.write(&mut value);
                let ttl = ttl_ms.to_string();
                request(&[b"SET", &key(id, 'x', index), &value, b"PX", ttl.as_bytes()])
            }
            Op::GetTimed(index) => request(&[b"GET", &key(id, 'x', index)]),
            Op::DelTimed(index) => request(&[b"DEL", &key(id, 'x', index)]),
        };
        self.scratch = value;
        self.requests.extend_from_slice(&request);
        self.ops.push(op);
    }

    /// Bytes the reply to `op` can have, as far as the model knows.
    fn reply_bytes(&self, op: Op) -> usize {
        match op {
            Op::Get(index) => self.values[index as usize].map_or(0, |v| v.len as usize),
            Op::GetTimed(index) => self.timed[index as usize].map_or(0, |t| t.value.len as usize),
            _ => 0,
        }
    }

    /// Sends what [`push`](Self::push) has collected and checks the replies
    /// against the model, which they update one by one.
    fn flush(&mut self) {
        if self.ops.is_empty() {
            return;
        }
        let sent_ms = unix_ms();
        let requests = std::mem::take(&mut self.requests);
        let ops = std::mem::take(&mut self.ops);
        thread::scope(|scope| {
            if requests.len() > 2 * PIPELINE_BYTES {
                // A long pipeline is written while its replies are read,
                // so that neither side waits for the other with full
                // buffers.
                let mut writer = self.writer.try_clone().expect("clone the socket");
                let requests = &requests;
                scope.spawn(move || writer.write_all(requests).expect("send requests"));
            } else {
                self.writer.write_all(&requests).expect("send requests");
            }
            for &op in &ops {
                let reply = read_reply(&mut self.reader);
                self.apply(op, reply, sent_ms);
                self.shared.commands[op.kind()].fetch_add(1, Ordering::Relaxed);
            }
        });
        self.requests = requests;
        self.requests.clear();
        self.ops = ops;
        self.ops.clear();
        assert!(
            self.live_bytes <= self.budget,
            "client {}: the workload keeps {} bytes alive, more than its share of {}",
            self.id,
            self.live_bytes,
            self.budget
        );
    }

    /// Adds `op` to the pipeline and sends the pipeline when it is full.
    fn run_op(&mut self, op: Op, expected_reply: &mut usize) {
        *expected_reply += self.reply_bytes(op);
        self.push(op);
        if !self.burst
            && (self.ops.len() >= PIPELINE
                || self.requests.len() >= PIPELINE_BYTES
                || *expected_reply >= PIPELINE_BYTES)
        {
            self.flush();
            *expected_reply = 0;
        }
    }

    /// `true` if the reply says that the server had no memory for a write.
    /// Nothing has changed then. The monitor reports it, with the state of
    /// the log.
    fn refused(&self, reply: &Reply) -> bool {
        let refused = matches!(reply, Reply::Error(message) if message.starts_with("OOM"));
        if refused {
            self.shared.refused.fetch_add(1, Ordering::Relaxed);
        }
        refused
    }

    fn store(&mut self, index: u32, value: Option<Value>) {
        let slot = &mut self.values[index as usize];
        if let Some(old) = slot.take() {
            self.live_bytes -= item_bytes(old.len as usize) as u64;
        }
        if let Some(new) = value {
            self.live_bytes += item_bytes(new.len as usize) as u64;
        }
        *slot = value;
    }

    fn expect_value(&mut self, value: Value, reply: &Reply, what: std::fmt::Arguments) {
        let mut expected = std::mem::take(&mut self.scratch);
        value.write(&mut expected);
        match reply {
            Reply::Bulk(bytes) if *bytes == expected => {}
            Reply::Bulk(bytes) => panic!(
                "client {}: {what} returned {} bytes that are not the {} bytes stored",
                self.id,
                bytes.len(),
                expected.len()
            ),
            other => panic!(
                "client {}: {what} returned {other:?}, expected {} bytes",
                self.id,
                expected.len()
            ),
        }
        self.scratch = expected;
    }

    fn apply(&mut self, op: Op, reply: Reply, sent_ms: u64) {
        let id = self.id;
        match op {
            Op::Set(index, value) => {
                if !self.refused(&reply) {
                    assert_eq!(reply, Reply::Ok, "client {id}: {op:?}");
                    self.store(index, Some(value));
                }
            }
            Op::SetNx(index, value) => {
                if self.values[index as usize].is_some() {
                    assert_eq!(
                        reply,
                        Reply::Nil,
                        "client {id}: {op:?} on a key that exists"
                    );
                } else if !self.refused(&reply) {
                    assert_eq!(reply, Reply::Ok, "client {id}: {op:?} on a missing key");
                    self.store(index, Some(value));
                }
            }
            Op::Get(index) => match self.values[index as usize] {
                Some(value) => self.expect_value(value, &reply, format_args!("{op:?}")),
                None => assert_eq!(reply, Reply::Nil, "client {id}: {op:?} on a missing key"),
            },
            Op::Del(index) => {
                let existed = self.values[index as usize].is_some();
                assert_eq!(reply, Reply::Int(i64::from(existed)), "client {id}: {op:?}");
                self.store(index, None);
            }
            Op::Incr(index) => {
                if !self.refused(&reply) {
                    let next = self.counters[index as usize].unwrap_or(0) + 1;
                    assert_eq!(reply, Reply::Int(next), "client {id}: {op:?}");
                    self.counters[index as usize] = Some(next);
                }
            }
            Op::GetCounter(index) => {
                let expected = match self.counters[index as usize] {
                    Some(count) => Reply::Bulk(count.to_string().into_bytes()),
                    None => Reply::Nil,
                };
                assert_eq!(reply, expected, "client {id}: {op:?}");
            }
            Op::SetPx(index, value, ttl_ms) => {
                if !self.refused(&reply) {
                    assert_eq!(reply, Reply::Ok, "client {id}: {op:?}");
                    // The server set the deadline by a clock reading taken
                    // between a little before the request was sent and now.
                    self.timed[index as usize] = Some(Timed {
                        value,
                        live_until_ms: (sent_ms + ttl_ms).saturating_sub(CLOCK_SLACK_MS),
                        dead_after_ms: unix_ms() + ttl_ms + CLOCK_SLACK_MS,
                    });
                }
            }
            Op::GetTimed(index) | Op::DelTimed(index) => {
                let read = matches!(op, Op::GetTimed(_));
                let gone = if read { Reply::Nil } else { Reply::Int(0) };
                let Some(timed) = self.timed[index as usize] else {
                    assert_eq!(reply, gone, "client {id}: {op:?} on a missing key");
                    return;
                };
                let must_live = unix_ms() <= timed.live_until_ms;
                let must_be_gone = sent_ms > timed.dead_after_ms;
                if reply == gone {
                    assert!(
                        !must_live,
                        "client {id}: {op:?} did not find a key whose time limit is not over"
                    );
                    self.timed[index as usize] = None;
                    return;
                }
                assert!(
                    !must_be_gone,
                    "client {id}: {op:?} found a key whose time limit is over: {reply:?}"
                );
                if read {
                    self.expect_value(timed.value, &reply, format_args!("{op:?}"));
                } else {
                    assert_eq!(reply, Reply::Int(1), "client {id}: {op:?}");
                    self.timed[index as usize] = None;
                }
            }
        }
    }

    /// One pipeline of the mixed phase.
    fn mixed(&mut self) {
        let mut expected_reply = 0;
        let commands = self.rng.between(1, PIPELINE);
        // A pipeline is either uniform or skewed, so that hot keys are hit
        // several times in a row.
        let skewed = self.rng.below(2) == 0;
        for _ in 0..commands {
            let index = self.pick(MIXED_KEYS, skewed);
            let op = match self.rng.below(100) {
                0..42 => Op::Set(index, self.mixed_value()),
                42..47 => Op::SetNx(index, self.mixed_value()),
                47..65 => Op::Get(index),
                65..75 => Op::Del(index),
                75..85 => Op::Incr(self.pick(COUNTERS, skewed)),
                85..92 => {
                    let ttl_ms = if self.rng.below(3) == 0 {
                        self.rng.between(20, 300)
                    } else {
                        self.rng.between(1_500, 4_000)
                    };
                    let len = self.rng.between(8, 400) as u32;
                    let value = Value {
                        len,
                        seed: self.seed(),
                    };
                    Op::SetPx(self.pick(TIMED_KEYS, skewed), value, ttl_ms as u64)
                }
                92..98 => Op::GetTimed(self.pick(TIMED_KEYS, skewed)),
                _ => Op::DelTimed(self.pick(TIMED_KEYS, skewed)),
            };
            self.run_op(op, &mut expected_reply);
        }
        self.flush();
    }

    /// One run of the other two phases: the run's keys are written in
    /// order, then all but one in `keep_one_in` are deleted in order, with
    /// reads of random keys of the run in between.
    fn run(&mut self, keep_one_in: usize) {
        self.runs += 1;
        let base = MIXED_KEYS as u32;
        let residue = self.runs % keep_one_in;
        let mut expected_reply = 0;
        for index in 0..RUN_KEYS as u32 {
            let value = Value {
                len: self.rng.between(100, 400) as u32,
                seed: self.seed(),
            };
            self.run_op(Op::Set(base + index, value), &mut expected_reply);
            if index % 16 == 0 {
                let other = base + self.rng.below(RUN_KEYS) as u32;
                self.run_op(Op::Get(other), &mut expected_reply);
            }
            if index % 2048 == 2047 {
                self.flush();
                expected_reply = 0;
                self.checkpoint_if_asked();
            }
        }
        for index in 0..RUN_KEYS as u32 {
            if index as usize % keep_one_in != residue {
                self.run_op(Op::Del(base + index), &mut expected_reply);
            }
            if index % 16 == 0 {
                let other = base + self.rng.below(RUN_KEYS) as u32;
                self.run_op(Op::Get(other), &mut expected_reply);
            }
            if index % 2048 == 2047 {
                self.flush();
                expected_reply = 0;
                self.checkpoint_if_asked();
            }
        }
        self.flush();
    }

    /// One burst: the keys of a run are written [`BURST_ROUNDS`] times
    /// over, every time with values of another size, in a single pipeline
    /// that is sent without waiting for any reply. All but the last
    /// version of every value is garbage as soon as it is written, and it
    /// arrives much faster than the cleaner's steps between requests
    /// collect it.
    fn burst(&mut self) {
        let base = MIXED_KEYS as u32;
        let mut expected_reply = 0;
        self.burst = true;
        for _ in 0..BURST_ROUNDS * RUN_KEYS {
            // In random order: written in order, every segment would lose
            // all of its items to the next round and be released without
            // any cleaning.
            let index = base + self.rng.below(RUN_KEYS) as u32;
            let value = Value {
                len: self.rng.between(100, 400) as u32,
                seed: self.seed(),
            };
            self.run_op(Op::Set(index, value), &mut expected_reply);
        }
        self.burst = false;
        self.flush();
        // What the burst left is what the model says.
        for _ in 0..RUN_KEYS / 16 {
            let index = base + self.rng.below(RUN_KEYS) as u32;
            self.run_op(Op::Get(index), &mut expected_reply);
        }
        self.flush();
    }

    /// Takes part in a checkpoint if the monitor has asked for one: removes
    /// the keys with a time limit, so that what the server holds is known
    /// exactly, reports what the model holds and waits to be resumed.
    fn checkpoint_if_asked(&mut self) {
        let asked = self.shared.checkpoint.load(Ordering::SeqCst);
        if asked == self.checkpoint {
            return;
        }
        debug_assert!(self.ops.is_empty());
        let mut expected_reply = 0;
        for index in 0..TIMED_KEYS as u32 {
            if self.timed[index as usize].is_some() {
                self.run_op(Op::DelTimed(index), &mut expected_reply);
            }
        }
        self.flush();
        assert!(self.timed.iter().all(Option::is_none));

        let mut report = Report {
            keys: 0,
            log_bytes: 0,
            live_bytes: self.live_bytes,
        };
        for value in self.values.iter().flatten() {
            let item = item_bytes(value.len as usize);
            report.keys += 1;
            if item <= MAX_LOG_ITEM {
                report.log_bytes += item as u64;
            }
        }
        for counter in self.counters.iter().flatten() {
            report.keys += 1;
            report.log_bytes += item_bytes(counter.to_string().len()) as u64;
        }
        self.reports.send(report).expect("report to the monitor");

        let mut resumed = self.shared.resumed.lock().unwrap();
        while *resumed < asked {
            resumed = self.shared.wake.wait(resumed).unwrap();
        }
        self.checkpoint = asked;
    }

    /// Reads every key back.
    fn verify_all(&mut self) {
        let mut expected_reply = 0;
        for index in 0..self.values.len() as u32 {
            self.run_op(Op::Get(index), &mut expected_reply);
        }
        for index in 0..TIMED_KEYS as u32 {
            self.run_op(Op::GetTimed(index), &mut expected_reply);
        }
        for index in 0..COUNTERS as u32 {
            self.run_op(Op::GetCounter(index), &mut expected_reply);
        }
        self.flush();
    }

    /// Deletes every key.
    fn delete_all(&mut self) {
        let mut expected_reply = 0;
        for index in 0..self.values.len() as u32 {
            self.run_op(Op::Del(index), &mut expected_reply);
        }
        for index in 0..TIMED_KEYS as u32 {
            self.run_op(Op::DelTimed(index), &mut expected_reply);
        }
        self.flush();
        let id = self.id;
        for index in 0..COUNTERS as u32 {
            self.requests
                .extend_from_slice(&request(&[b"DEL", &key(id, 'c', index)]));
        }
        self.writer.write_all(&self.requests).unwrap();
        self.requests.clear();
        for counter in &mut self.counters {
            let reply = read_reply(&mut self.reader);
            assert_eq!(reply, Reply::Int(i64::from(counter.take().is_some())));
        }
    }

    fn work(mut self) {
        while !self.shared.stop.load(Ordering::SeqCst) {
            self.checkpoint_if_asked();
            match PHASES[self.shared.phase.load(Ordering::SeqCst)] {
                Phase::Mixed => self.mixed(),
                Phase::SegmentsDie => self.run(251),
                Phase::SparseSurvivors => self.run(16),
                Phase::Burst => self.burst(),
            }
        }
        // The end: read everything back and, once the last checkpoint is
        // over (this client may have taken part in it already, in the
        // middle of a run), delete everything.
        self.verify_all();
        let last = self.shared.last_checkpoint.load(Ordering::SeqCst);
        while self.checkpoint < last {
            self.checkpoint_if_asked();
            thread::sleep(Duration::from_millis(1));
        }
        self.delete_all();
    }
}

/// The figures of one `INFO` reply.
struct Info(HashMap<String, String>);

impl Info {
    fn read(stream: &mut TcpStream) -> Self {
        let text = info_text(stream, "");
        Self(
            text.lines()
                .filter_map(|line| line.split_once(':'))
                .map(|(name, value)| (name.to_owned(), value.to_owned()))
                .collect(),
        )
    }

    fn get(&self, name: &str) -> u64 {
        self.0
            .get(name)
            .unwrap_or_else(|| panic!("no {name} in INFO"))
            .parse()
            .unwrap_or_else(|_| panic!("{name} in INFO is not a number"))
    }

    /// Keys with a time limit, from the keyspace line.
    fn expires(&self) -> u64 {
        self.0.get("db0").map_or(0, |line| {
            line.split(',')
                .find_map(|part| part.strip_prefix("expires="))
                .and_then(|count| count.parse().ok())
                .expect("expires= in the keyspace line")
        })
    }
}

fn dbsize(stream: &mut TcpStream) -> u64 {
    stream.write_all(&request(&[b"DBSIZE"])).unwrap();
    let mut reply = Vec::new();
    let mut byte = [0];
    while !reply.ends_with(b"\r\n") {
        stream.read_exact(&mut byte).expect("read the DBSIZE reply");
        reply.push(byte[0]);
    }
    let reply = String::from_utf8(reply).unwrap();
    reply
        .trim()
        .strip_prefix(':')
        .and_then(|count| count.parse().ok())
        .unwrap_or_else(|| panic!("unexpected reply to DBSIZE: {reply:?}"))
}

fn median(samples: &[u64]) -> u64 {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    sorted.get(sorted.len() / 2).copied().unwrap_or(0)
}

/// What the monitor has seen.
#[derive(Default)]
struct Seen {
    samples: u64,
    /// The highest share of the log that was reclaimable dead bytes, after
    /// the cleaner had started; and the highest share that was dead in any
    /// way.
    max_dead_share: [f64; PHASES.len()],
    max_total_dead_share: f64,
    max_segments: u64,
    max_used_memory: u64,
    /// The highest `log_dead_closed_bytes` left when the cleaner had come
    /// to rest at a checkpoint, as a share of the log.
    max_dead_share_at_rest: f64,
    max_live_bytes: u64,
    cleaner: [u64; 4],
    /// Resident memory with the time of the sample, in seconds from the
    /// start.
    rss: Vec<(f64, u64)>,
}

struct Monitor {
    server: Server,
    stream: TcpStream,
    threads: u64,
    max_memory: u64,
    clients: usize,
    seen: Seen,
    started: Instant,
}

impl Monitor {
    /// Reads `INFO` and checks what must hold at any moment.
    fn sample(&mut self, shared: &Shared) -> Info {
        let info = Info::read(&mut self.stream);
        let segments = info.get("log_segments");
        let log = segments * MIB;
        let live = info.get("log_live_bytes");
        let dead = info.get("log_dead_bytes");
        let closed = info.get("log_dead_closed_bytes");
        let tail = info.get("log_dead_tail_bytes");
        let open = info.get("log_dead_open_bytes");
        let used = info.get("used_memory");
        assert_eq!(
            dead,
            closed + tail + open,
            "the parts of the dead bytes do not add up"
        );
        assert!(
            live + dead <= log,
            "{live} live and {dead} dead bytes in {segments} segments"
        );
        assert!(
            log <= used,
            "{segments} segments, but used_memory is {used}"
        );
        // Every shard may hold its share, and keeps one segment as a spare.
        assert!(
            log <= self.max_memory + self.threads * MIB,
            "{segments} segments under a limit of {} bytes",
            self.max_memory
        );
        assert_eq!(info.get("maxmemory"), self.max_memory);
        // What is not items: the index and the tables of the log, which
        // grow with the number of keys, not with the garbage.
        let keys = (self.clients * (MIXED_KEYS + RUN_KEYS + COUNTERS + TIMED_KEYS)) as u64;
        assert!(
            used <= self.max_memory + self.threads * 2 * MIB + keys * 64,
            "used_memory is {used} under a limit of {}",
            self.max_memory
        );
        let cleaner = [
            info.get("log_cleaner_segments"),
            info.get("log_cleaner_copied_items"),
            info.get("log_cleaner_copied_bytes"),
            info.get("log_cleaner_expired_keys"),
        ];
        for (now, before) in cleaner.iter().zip(self.seen.cleaner) {
            assert!(*now >= before, "a counter of the cleaner went down");
        }
        let refused = shared.refused.load(Ordering::Relaxed);
        assert_eq!(
            refused, 0,
            "{refused} writes were refused for lack of memory while the clients keep at most \
             half of the limit alive: {live} live bytes, {dead} dead ({closed} in closed \
             segments), {segments} segments, limit {}",
            self.max_memory
        );

        let seen = &mut self.seen;
        seen.samples += 1;
        seen.cleaner = cleaner;
        seen.max_segments = seen.max_segments.max(segments);
        seen.max_used_memory = seen.max_used_memory.max(used);
        if log > 0 {
            seen.max_total_dead_share = seen.max_total_dead_share.max(dead as f64 / log as f64);
            if cleaner[0] > 0 {
                let share = closed as f64 / log as f64;
                // What a burst leaves is still there when the next phase
                // begins, until the checkpoint in between has let the
                // cleaner finish; `phase` only changes after that.
                let phase = shared.phase.load(Ordering::SeqCst);
                seen.max_dead_share[phase] = seen.max_dead_share[phase].max(share);
                assert!(
                    share <= MAX_DEAD_SHARE,
                    "{closed} reclaimable dead bytes in a log of {log} ({:.1}%) in phase {:?}",
                    share * 100.0,
                    PHASES[phase]
                );
            }
        }
        seen.rss.push((
            self.started.elapsed().as_secs_f64(),
            self.server.resident_memory(),
        ));
        info
    }

    /// Pauses the clients and compares what the server holds with what
    /// their models hold; then lets the idle cleaner finish and resumes
    /// them.
    fn checkpoint(
        &mut self,
        shared: &Shared,
        reports: &mpsc::Receiver<Report>,
        clients: &[thread::JoinHandle<()>],
    ) {
        let number = shared.checkpoint.fetch_add(1, Ordering::SeqCst) + 1;
        let mut total = Report {
            keys: 0,
            log_bytes: 0,
            live_bytes: 0,
        };
        for _ in 0..clients.len() {
            let report = loop {
                match reports.recv_timeout(Duration::from_millis(100)) {
                    Ok(report) => break report,
                    Err(_) => assert!(
                        !clients.iter().any(thread::JoinHandle::is_finished),
                        "a client failed (see above)"
                    ),
                }
            };
            total.keys += report.keys;
            total.log_bytes += report.log_bytes;
            total.live_bytes += report.live_bytes;
        }
        self.seen.max_live_bytes = self.seen.max_live_bytes.max(total.live_bytes);
        assert!(total.live_bytes <= self.max_memory / 2);

        let info = self.sample(shared);
        assert_eq!(dbsize(&mut self.stream), total.keys, "DBSIZE");
        assert_eq!(info.expires(), 0, "keys with a time limit are left");
        assert_eq!(
            info.get("log_live_bytes"),
            total.log_bytes,
            "log_live_bytes differs from the bytes of the items the clients stored"
        );

        // Nobody writes: the cleaner must come to rest below its threshold,
        // which is a fifth of the log or one segment, per shard.
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let info = self.sample(shared);
            let log = info.get("log_segments") * MIB;
            let closed = info.get("log_dead_closed_bytes") + info.get("log_dead_tail_bytes");
            if closed <= log / 5 + self.threads * MIB {
                let share = info.get("log_dead_closed_bytes") as f64 / log.max(1) as f64;
                self.seen.max_dead_share_at_rest = self.seen.max_dead_share_at_rest.max(share);
                assert_eq!(info.get("log_live_bytes"), total.log_bytes);
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the idle cleaner left {closed} dead bytes in closed segments of a log of {log}"
            );
            thread::sleep(Duration::from_millis(10));
        }

        *shared.resumed.lock().unwrap() = number;
        shared.wake.notify_all();
    }
}

#[test]
fn the_cleaner_keeps_up_with_continuous_garbage() {
    soak(env_number("SHARDCOREDB_SOAK_THREADS", 2));
}

/// On a single thread every command is executed by the thread that read
/// it, a whole receive ring of them per iteration of the event loop, so
/// this is where a burst gets furthest ahead of the cleaner.
#[test]
fn the_cleaner_keeps_up_on_a_single_thread() {
    soak(1);
}

fn soak(threads: u64) {
    let seconds = env_number("SHARDCOREDB_SOAK_SECONDS", 10);
    let seed = env_number("SHARDCOREDB_SOAK_SEED", 0x50a6);
    let max_memory =
        threads * env_number("SHARDCOREDB_SOAK_LIMIT_MIB", LIMIT_PER_THREAD / MIB) * MIB;
    let clients_per_thread =
        env_number("SHARDCOREDB_SOAK_CLIENTS", CLIENTS_PER_THREAD as u64) as usize;
    let threads_arg = threads.to_string();
    let max_memory_arg = max_memory.to_string();
    // The receive buffers (16 MiB per thread) become resident as they are
    // used, which is part of what the first cycles add to the resident
    // memory.
    let Some(server) = Server::start(&["--threads", &threads_arg, "--max-memory", &max_memory_arg])
    else {
        return;
    };

    let shared = Arc::new(Shared {
        stop: AtomicBool::new(false),
        checkpoint: AtomicU64::new(0),
        last_checkpoint: AtomicU64::new(0),
        resumed: Mutex::new(0),
        wake: Condvar::new(),
        phase: AtomicUsize::new(0),
        commands: Default::default(),
        refused: AtomicU64::new(0),
    });
    let (reports, received) = mpsc::channel();
    let client_count = threads as usize * clients_per_thread;
    let clients: Vec<_> = (0..client_count)
        .map(|id| {
            let stream = server.connect();
            // A checkpoint can keep a client waiting for longer than the
            // usual timeout only on its condition variable, never on the
            // socket.
            let client = Client {
                id,
                reader: BufReader::new(stream.try_clone().unwrap()),
                writer: stream,
                rng: Rng::new(seed << 8 | id as u64),
                shared: Arc::clone(&shared),
                reports: reports.clone(),
                checkpoint: 0,
                values: vec![None; MIXED_KEYS + RUN_KEYS],
                counters: vec![None; COUNTERS],
                timed: vec![None; TIMED_KEYS],
                live_bytes: 0,
                budget: max_memory / 2 / client_count as u64,
                next_seed: (id as u32) << 24,
                burst: false,
                runs: 0,
                requests: Vec::new(),
                ops: Vec::new(),
                scratch: Vec::new(),
            };
            thread::Builder::new()
                .name(format!("soak client {id}"))
                .spawn(move || client.work())
                .unwrap()
        })
        .collect();
    drop(reports);

    let stream = server.connect();
    let mut monitor = Monitor {
        server,
        stream,
        threads,
        max_memory,
        clients: client_count,
        seen: Seen::default(),
        started: Instant::now(),
    };

    // Every phase lasts between one and thirty seconds, and the cycle of
    // phases is repeated for as long as the test runs.
    let duration = Duration::from_secs(seconds);
    let phase_len = Duration::from_secs_f64((seconds as f64 / 12.0).clamp(1.0, 30.0));
    let cycle_len = phase_len * PHASES.len() as u32;
    let mut phase = 0;
    let mut checkpoints = 0;
    while monitor.started.elapsed() < duration {
        assert!(
            !clients.iter().any(thread::JoinHandle::is_finished),
            "a client failed (see above)"
        );
        monitor.sample(&shared);
        let due = (monitor.started.elapsed().as_nanos() / phase_len.as_nanos().max(1)) as usize;
        if due != phase {
            monitor.checkpoint(&shared, &received, &clients);
            checkpoints += 1;
            phase = due;
            shared.phase.store(phase % PHASES.len(), Ordering::SeqCst);
        }
        thread::sleep(Duration::from_millis(50));
    }

    // The end: the clients read every key back, a last checkpoint compares
    // the totals, and then everything is deleted.
    shared.last_checkpoint.store(
        shared.checkpoint.load(Ordering::SeqCst) + 1,
        Ordering::SeqCst,
    );
    shared.stop.store(true, Ordering::SeqCst);
    monitor.checkpoint(&shared, &received, &clients);
    checkpoints += 1;
    let mut failed = false;
    for client in clients {
        failed |= client.join().is_err();
    }
    assert!(!failed, "a client failed (see above)");
    assert_eq!(dbsize(&mut monitor.stream), 0);
    let deadline = Instant::now() + Duration::from_secs(60);
    let end = loop {
        let info = monitor.sample(&shared);
        // An empty log holds one spare segment per shard and nothing else.
        if info.get("log_segments") <= threads {
            break info;
        }
        assert!(
            Instant::now() < deadline,
            "{} segments are held after every key was deleted",
            info.get("log_segments")
        );
        thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(end.get("log_live_bytes"), 0);
    assert_eq!(end.get("log_dead_bytes"), 0);

    // Resident memory, by cycle of the phases: the median of the samples
    // of every complete cycle. The first cycle is the warm-up.
    let seen = &monitor.seen;
    let cycles = (duration.as_secs_f64() / cycle_len.as_secs_f64()) as usize;
    let per_cycle: Vec<u64> = (0..cycles)
        .map(|cycle| {
            let from = cycle_len.as_secs_f64() * cycle as f64;
            let samples: Vec<u64> = seen
                .rss
                .iter()
                .filter(|&&(at, _)| at >= from && at < from + cycle_len.as_secs_f64())
                .map(|&(_, rss)| rss)
                .collect();
            median(&samples)
        })
        .collect();

    let commands: Vec<String> = KINDS
        .iter()
        .zip(&shared.commands)
        .map(|(kind, count)| format!("{kind} {}", count.load(Ordering::Relaxed)))
        .collect();
    eprintln!(
        "soak: {seconds} s, {threads} threads, {client_count} connections, seed {seed}, limit \
         {} MiB\n\
         soak: commands: {}\n\
         soak: refused for lack of memory: {}\n\
         soak: {checkpoints} checkpoints, {} INFO samples; most bytes alive at a checkpoint: {} \
         ({:.1}% of the limit)\n\
         soak: highest reclaimable dead share of the log once the cleaner ran, by phase \
         {PHASES:?}: {:.1?}%; highest total dead share: {:.1}%; highest reclaimable share at \
         rest: {:.1}%\n\
         soak: most segments: {}; highest used_memory: {}\n\
         soak: cleaner: {} segments cleaned, {} items and {} bytes copied, {} expired keys \
         dropped\n\
         soak: resident memory, median per cycle of {} s, MiB: {:?}",
        max_memory / MIB,
        commands.join(", "),
        shared.refused.load(Ordering::Relaxed),
        seen.samples,
        seen.max_live_bytes,
        seen.max_live_bytes as f64 * 100.0 / max_memory as f64,
        seen.max_dead_share.map(|share| share * 100.0),
        seen.max_total_dead_share * 100.0,
        seen.max_dead_share_at_rest * 100.0,
        seen.max_segments,
        seen.max_used_memory,
        seen.cleaner[0],
        seen.cleaner[1],
        seen.cleaner[2],
        seen.cleaner[3],
        cycle_len.as_secs(),
        per_cycle.iter().map(|rss| rss / MIB).collect::<Vec<_>>(),
    );
    assert!(
        seen.cleaner[0] > 0,
        "the cleaner never cleaned a segment: the test did not do its job"
    );
    let bound = max_memory + threads * RSS_OVER_LIMIT_PER_THREAD;
    for (cycle, &rss) in per_cycle.iter().enumerate() {
        assert!(
            rss <= bound,
            "resident memory was {rss} bytes in cycle {cycle} of the phases (the median), more \
             than the memory limit and {RSS_OVER_LIMIT_PER_THREAD} bytes per thread"
        );
    }
    // A short run is all warm-up and has nothing to compare.
    if per_cycle.len() >= RSS_CYCLES {
        let middle = per_cycle[per_cycle.len() / 2];
        let last = per_cycle[per_cycle.len() - 1];
        assert!(
            last <= middle + threads * RSS_GROWTH_PER_THREAD,
            "resident memory grew from {middle} to {last} bytes (medians of the middle and the \
             last cycle of the phases)"
        );
    }
}
