//! Multi-key commands across shards against a sequential execution, under
//! every order in which the messages between threads could arrive, without
//! threads.
//!
//! Several dispatchers are wired together with queues standing in for the
//! rings, as in `simulation.rs`. Clients on different threads run random
//! commands on a handful of keys that all of them share: `MSET`, `MGET`,
//! `DEL`, `EXISTS` and `MSETNX` on several keys, and `SET`, `GET` and `DEL`
//! on one. A seeded scheduler decides which client sends its next command
//! (a client pipelines a few), which thread hands over the batch it has
//! filled, and which batch is processed next; batches between two threads
//! stay in order, as in a ring.
//!
//! What every client saw is then checked against a sequential execution:
//! there must be one order of all the commands in which each returns the
//! reply it returned, which keeps the commands a client sent for one key in
//! the order it sent them (what a connection is promised for the commands
//! it pipelines; those on keys of different shards have no order), and in
//! which a command whose reply had been received before another was sent
//! comes first (strict serializability). The search
//! is that of Wing and Gong ("Testing and verifying concurrent objects",
//! 1993) with the memory of Lowe ("Testing for linearizability", 2017).
//!
//! One of the mixes of commands makes it rough: a shard that has room for
//! two keys only, so that it refuses reservations and writes for want of
//! memory; clients that go away with commands under way; and `BGSAVE`, with
//! what each shard holds at the moment its snapshot starts read as one
//! `GET` per key, which must fit into the same order (a snapshot asked for
//! after a reply contains that write).
//!
//! When every command has been answered, nothing of an ordered command may
//! be left on any thread: no reservation, no held key, no byte set aside.
//! Over all seeds, each of the cases the design names must have occurred:
//! a command that gave way, one that was asked to after it was decided,
//! commands that waited for a held key or for their turn, a reservation
//! refused, a snapshot that waited for a write.
//!
//! A failure names its seed, and replays exactly.

mod common;

use std::collections::{HashSet, VecDeque};

use common::script::{Rng, request};
use shardcoredb::dispatch::{
    Batch, Dispatcher, MultiKey, OrderedStats, ServerStore, ShardOutcome, shard_of,
};
use shardcoredb::hot::HotConfig;
use shardcoredb::info::ServerState;
use shardcoredb::replies::ReplyQueue;
use shardcoredb_resp::{Parsed, Parser};
use shardcoredb_storage::{
    Engine, KeyExpiry, SetExpiry, SetOptions, SetOutcome, ShardStore, StoreError, Sweep,
};
use std::sync::Arc;

/// Keys all clients share.
const KEYS: usize = 6;
/// Commands per client.
const STEPS: usize = 10;

/// Commands per client; `SHARDCOREDB_ORDERING_STEPS` overrides it, to look
/// for a short history that fails.
fn steps() -> usize {
    std::env::var("SHARDCOREDB_ORDERING_STEPS")
        .ok()
        .and_then(|steps| steps.parse().ok())
        .unwrap_or(STEPS)
}

/// The value of each key: the number of the write that stored it.
type State = [Option<u32>; KEYS];

#[derive(Debug, Clone, PartialEq, Eq)]
enum Command {
    Set(usize, u32),
    Get(usize),
    Del(Vec<usize>),
    Exists(Vec<usize>),
    Mset(Vec<usize>, u32),
    Mget(Vec<usize>),
    Msetnx(Vec<usize>, u32),
    Bgsave,
}

impl Command {
    fn keys(&self) -> &[usize] {
        match self {
            Command::Set(key, _) | Command::Get(key) => std::slice::from_ref(key),
            Command::Del(keys)
            | Command::Exists(keys)
            | Command::Mset(keys, _)
            | Command::Mget(keys)
            | Command::Msetnx(keys, _) => keys,
            Command::Bgsave => &[],
        }
    }

    fn shares_a_key(&self, other: &Command) -> bool {
        self.keys().iter().any(|key| other.keys().contains(key))
    }
}

/// The store of a shard: an engine that can be given room for a number of
/// keys only, and that keeps what it held whenever a snapshot started.
struct Watched {
    inner: Engine,
    /// Keys the shard has room for.
    capacity: usize,
    names: Vec<Vec<u8>>,
    /// The generation of each snapshot and the value of every key then.
    images: Vec<(u64, State)>,
}

impl ShardStore for Watched {
    fn get(&mut self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        self.inner.get(key, now_ms)
    }

    fn set(
        &mut self,
        key: &[u8],
        value: &[u8],
        options: SetOptions,
        now_ms: u64,
    ) -> Result<SetOutcome, StoreError> {
        if self.inner.len() >= self.capacity
            && self.inner.peek_expiry(key, now_ms) == KeyExpiry::Missing
        {
            return Err(StoreError::OutOfMemory);
        }
        self.inner.set(key, value, options, now_ms)
    }

    fn del(&mut self, key: &[u8], now_ms: u64) -> bool {
        self.inner.del(key, now_ms)
    }

    fn expiry(&mut self, key: &[u8], now_ms: u64) -> KeyExpiry {
        self.inner.expiry(key, now_ms)
    }

    fn set_expiry(
        &mut self,
        key: &[u8],
        expiry: SetExpiry,
        now_ms: u64,
    ) -> Result<bool, StoreError> {
        self.inner.set_expiry(key, expiry, now_ms)
    }

    fn sweep(&mut self, budget: usize, now_ms: u64) -> Sweep {
        self.inner.sweep(budget, now_ms)
    }

    fn expiring(&self) -> usize {
        self.inner.expiring()
    }

    fn len(&self) -> usize {
        self.inner.len()
    }
}

impl ServerStore for Watched {
    fn peek(&self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        self.inner.peek(key, now_ms)
    }

    fn peek_expiry(&self, key: &[u8], now_ms: u64) -> KeyExpiry {
        self.inner.peek_expiry(key, now_ms)
    }

    /// One "byte" per key the shard still has room for.
    fn free_bytes(&self) -> usize {
        self.capacity.saturating_sub(self.inner.len())
    }

    fn set_need(&self, _key_len: usize, _value_len: usize, _expiry: SetExpiry) -> usize {
        usize::from(self.capacity != usize::MAX)
    }

    fn begin_snapshot(&mut self, generation: u64, now_ms: u64) {
        let mut image: State = [None; KEYS];
        for (key, name) in self.names.iter().enumerate() {
            let value = self.inner.peek(name, now_ms);
            image[key] = value.map(|value| std::str::from_utf8(value).unwrap().parse().unwrap());
        }
        self.images.push((generation, image));
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Reply {
    Ok,
    Integer(i64),
    Value(Option<u32>),
    Values(Vec<Option<u32>>),
    Other(String),
}

impl Command {
    /// What a single thread executing the commands one by one replies.
    fn apply(&self, state: &mut State) -> Reply {
        match self {
            Command::Set(key, value) => {
                state[*key] = Some(*value);
                Reply::Ok
            }
            Command::Get(key) => Reply::Value(state[*key]),
            Command::Del(keys) => {
                let removed = keys
                    .iter()
                    .filter(|&&key| state[key].take().is_some())
                    .count();
                Reply::Integer(removed as i64)
            }
            Command::Exists(keys) => {
                let found = keys.iter().filter(|&&key| state[key].is_some()).count();
                Reply::Integer(found as i64)
            }
            Command::Mset(keys, value) => {
                for &key in keys {
                    state[key] = Some(*value);
                }
                Reply::Ok
            }
            Command::Mget(keys) => Reply::Values(keys.iter().map(|&key| state[key]).collect()),
            Command::Msetnx(keys, value) => {
                if keys.iter().any(|&key| state[key].is_some()) {
                    return Reply::Integer(0);
                }
                for &key in keys {
                    state[key] = Some(*value);
                }
                Reply::Integer(1)
            }
            Command::Bgsave => Reply::Ok,
        }
    }

    /// The state after the command if `reply` is what it replies in
    /// `state`; `None` if it is not.
    fn explains(&self, state: &State, reply: &Reply) -> Option<State> {
        match (self, reply) {
            // Refused for want of memory: nothing was stored.
            (Command::Set(..) | Command::Mset(..) | Command::Msetnx(..), Reply::Other(error))
                if error.starts_with("-OOM") =>
            {
                Some(*state)
            }
            // Started, or refused because one is under way.
            (Command::Bgsave, Reply::Other(_)) => Some(*state),
            _ => {
                let mut after = *state;
                (self.apply(&mut after) == *reply).then_some(after)
            }
        }
    }

    fn encode(&self, names: &[Vec<u8>]) -> Vec<u8> {
        let value = |value: &u32| value.to_string().into_bytes();
        let listed = |name: &[u8], keys: &[usize]| {
            let mut args: Vec<&[u8]> = vec![name];
            args.extend(keys.iter().map(|&key| &names[key][..]));
            request(&args)
        };
        let pairs = |name: &[u8], keys: &[usize], value: &[u8]| {
            let mut args: Vec<&[u8]> = vec![name];
            for &key in keys {
                args.push(&names[key]);
                args.push(value);
            }
            request(&args)
        };
        match self {
            Command::Set(key, v) => request(&[b"SET", &names[*key], &value(v)]),
            Command::Get(key) => request(&[b"GET", &names[*key]]),
            Command::Del(keys) => listed(b"DEL", keys),
            Command::Exists(keys) => listed(b"EXISTS", keys),
            Command::Mget(keys) => listed(b"MGET", keys),
            Command::Mset(keys, v) => pairs(b"MSET", keys, &value(v)),
            Command::Msetnx(keys, v) => pairs(b"MSETNX", keys, &value(v)),
            Command::Bgsave => request(&[b"BGSAVE"]),
        }
    }
}

/// Takes the complete replies off the front of `stream`.
fn parse_replies(stream: &mut Vec<u8>) -> Vec<Reply> {
    fn line(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
        let end = bytes.windows(2).position(|pair| pair == b"\r\n")?;
        Some((&bytes[..end], &bytes[end + 2..]))
    }
    fn number(bytes: &[u8]) -> i64 {
        std::str::from_utf8(bytes).unwrap().parse().unwrap()
    }
    fn bulk(bytes: &[u8]) -> Option<(Option<u32>, &[u8])> {
        let (head, rest) = line(bytes)?;
        assert_eq!(head[0], b'$', "not a bulk string");
        let len = number(&head[1..]);
        if len < 0 {
            return Some((None, rest));
        }
        let (value, rest) = (rest.get(..len as usize)?, rest.get(len as usize + 2..)?);
        Some((Some(number(value) as u32), rest))
    }
    fn one(bytes: &[u8]) -> Option<(Reply, &[u8])> {
        let (head, rest) = line(bytes)?;
        Some(match head.first()? {
            b'+' if head == b"+OK" => (Reply::Ok, rest),
            b':' => (Reply::Integer(number(&head[1..])), rest),
            b'$' => {
                let (value, rest) = bulk(bytes)?;
                (Reply::Value(value), rest)
            }
            b'*' => {
                let mut rest = rest;
                let mut values = Vec::new();
                for _ in 0..number(&head[1..]) {
                    let (value, after) = bulk(rest)?;
                    values.push(value);
                    rest = after;
                }
                (Reply::Values(values), rest)
            }
            _ => (
                Reply::Other(String::from_utf8_lossy(head).into_owned()),
                rest,
            ),
        })
    }
    let mut replies = Vec::new();
    let mut rest = &stream[..];
    while let Some((reply, after)) = one(rest) {
        replies.push(reply);
        rest = after;
    }
    let used = stream.len() - rest.len();
    stream.drain(..used);
    replies
}

struct Client {
    thread: usize,
    /// How many commands it sends before it has the replies.
    depth: usize,
    queue: ReplyQueue,
    stream: Vec<u8>,
    /// Its commands, as indices into the history.
    sent: Vec<usize>,
    answered: usize,
    /// The command sent last, if the dispatcher has asked for it again when
    /// the replies to those before it are in.
    again: Option<usize>,
    /// It has gone away: it sends nothing more and reads nothing.
    gone: bool,
}

struct Event {
    client: usize,
    command: Command,
    sent_at: u64,
    answered_at: u64,
    reply: Option<Reply>,
}

/// What is run: which commands the clients send.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mix {
    /// `MSET`, `MGET`, `DEL` and `EXISTS` on several keys, and commands on
    /// one key.
    Plain,
    /// With `MSETNX` on several keys as well.
    Msetnx,
    /// Threads keep copies of the keys that are read, and every write is to
    /// keys of at least two shards.
    Hot,
    /// Every command, a shard that is short of memory, clients that go
    /// away, and snapshots.
    Rough,
}

fn random_command(
    rng: &mut Rng,
    mix: Mix,
    next_value: &mut u32,
    names: &[Vec<u8>],
    threads: usize,
) -> Command {
    let some_keys = |rng: &mut Rng| -> Vec<usize> {
        loop {
            let keys: Vec<usize> = (0..rng.between(2, 4)).map(|_| rng.below(KEYS)).collect();
            let spread = keys
                .iter()
                .any(|&key| shard_of(&names[key], threads) != shard_of(&names[keys[0]], threads));
            // A write to keys of one shard is a single-shard command, with
            // the limits a single-shard command has: its reply waits for
            // the copies of hot keys, and a shard short of memory stores
            // the pairs before the one it has no room for.
            if !matches!(mix, Mix::Hot | Mix::Rough) || spread {
                return keys;
            }
        }
    };
    let mut value = || {
        *next_value += 1;
        *next_value
    };
    let kinds = match mix {
        Mix::Plain => 7,
        Mix::Msetnx => 8,
        Mix::Hot => 5,
        Mix::Rough => 9,
    };
    match rng.below(kinds) {
        0 => Command::Mset(some_keys(rng), value()),
        1 => Command::Mget(some_keys(rng)),
        2 => Command::Del(some_keys(rng)),
        3 => Command::Exists(some_keys(rng)),
        4 => Command::Get(rng.below(KEYS)),
        5 => Command::Set(rng.below(KEYS), value()),
        6 => Command::Del(vec![rng.below(KEYS)]),
        7 => Command::Msetnx(some_keys(rng), value()),
        _ if rng.below(3) == 0 => Command::Bgsave,
        _ => Command::Mset(some_keys(rng), value()),
    }
    .hot_or(mix, rng, &mut value, some_keys)
}

impl Command {
    /// With copies of hot keys, more of the commands are `GET` and
    /// `MSETNX` takes the place of a few.
    fn hot_or(
        self,
        mix: Mix,
        rng: &mut Rng,
        value: &mut impl FnMut() -> u32,
        some_keys: impl Fn(&mut Rng) -> Vec<usize>,
    ) -> Command {
        if mix != Mix::Hot {
            return self;
        }
        match rng.below(8) {
            0..=3 => Command::Get(rng.below(KEYS)),
            4 => Command::Msetnx(some_keys(rng), value()),
            _ => self,
        }
    }
}

fn add(total: &mut OrderedStats, stats: OrderedStats) {
    total.commands += stats.commands;
    total.followers += stats.followers;
    total.gave_way += stats.gave_way;
    total.kept += stats.kept;
    total.refused += stats.refused;
    total.waited += stats.waited;
    total.inherited += stats.inherited;
    total.queued += stats.queued;
    total.snapshots_postponed += stats.snapshots_postponed;
    total.counts_postponed += stats.counts_postponed;
}

/// Runs one interleaving and returns what the clients saw, with what each
/// shard held when a snapshot of it started as a `GET` per key. Adds what
/// the ordered commands did to `total`.
fn run(seed: u64, mix: Mix, total: &mut OrderedStats) -> Vec<Event> {
    run_as(seed, mix, MultiKey::Atomic, total)
}

/// [`run`] on a server that does `multi_key` with commands on keys of
/// several shards.
fn run_as(seed: u64, mix: Mix, multi_key: MultiKey, total: &mut OrderedStats) -> Vec<Event> {
    let mut rng = Rng::new(seed);
    let threads = rng.between(2, 8);
    // The keys are on two shards at least: the first set of names for
    // which that holds.
    let names: Vec<Vec<u8>> = (0..)
        .map(|salt| {
            (0..KEYS)
                .map(|key| format!("key:{seed}:{salt}:{key}").into_bytes())
                .collect::<Vec<_>>()
        })
        .find(|names: &Vec<Vec<u8>>| {
            names
                .iter()
                .any(|name| shard_of(name, threads) != shard_of(&names[0], threads))
        })
        .unwrap();
    let state = Arc::new(ServerState::new(0, true, None));
    // Which shard is short of memory.
    let short = rng.below(threads);
    let mut dispatchers: Vec<Dispatcher<Watched>> = (0..threads)
        .map(|id| {
            let store = Watched {
                inner: Engine::new(),
                capacity: if mix == Mix::Rough && id == short {
                    2
                } else {
                    usize::MAX
                },
                names: names.clone(),
                images: Vec::new(),
            };
            let mut dispatcher = Dispatcher::with_state(id, threads, store, Arc::clone(&state));
            dispatcher.set_hot_keys((mix == Mix::Hot).then_some(HotConfig {
                sample: 1,
                window: 64,
                promote: 2,
                keep: 0,
                write_share: 1,
                cooldown: 0,
                ..HotConfig::default()
            }));
            dispatcher.set_multi_key(multi_key);
            dispatcher.set_now_ms(1_000_000);
            dispatcher
        })
        .collect();
    // Batches handed over and not processed yet: `rings[from][to]`.
    let mut rings: Vec<Vec<VecDeque<Batch>>> = (0..threads)
        .map(|_| (0..threads).map(|_| VecDeque::new()).collect())
        .collect();
    let mut clients: Vec<Client> = (0..rng.between(2, 5))
        .map(|_| Client {
            thread: rng.below(threads),
            depth: rng.between(1, 4),
            queue: ReplyQueue::new(),
            stream: Vec::new(),
            sent: Vec::new(),
            answered: 0,
            again: None,
            gone: false,
        })
        .collect();
    // When each snapshot that started was asked for, and the generations
    // seen, both in the order of the snapshots.
    let mut asked_at: Vec<u64> = Vec::new();
    let mut generations: Vec<u64> = Vec::new();
    let mut images_seen = vec![0; threads];
    let mut saving = false;
    let mut history: Vec<Event> = Vec::new();
    let mut next_value = 0;
    let mut parser = Parser::new();
    let mut time = 0u64;

    // Gives client `c` the replies that are ready for it.
    fn collect(clients: &mut [Client], c: usize, history: &mut [Event], time: u64) {
        let client = &mut clients[c];
        let ready = std::mem::take(client.queue.ready_mut());
        client.stream.extend_from_slice(&ready);
        for reply in parse_replies(&mut client.stream) {
            let event = &mut history[client.sent[client.answered]];
            event.reply = Some(reply);
            event.answered_at = time;
            client.answered += 1;
        }
    }

    loop {
        time += 2;
        assert!(
            time < 1_000_000,
            "seed {seed}: the threads still exchange messages after {time} steps"
        );
        let senders: Vec<usize> = (0..clients.len())
            .filter(|&c| {
                let client = &clients[c];
                !client.gone
                    && !client.queue.waits_for_replies()
                    && (client.again.is_some()
                        || client.sent.len() < steps()
                            && client.sent.len() - client.answered < client.depth)
            })
            .collect();
        let mut full = Vec::new();
        let mut waiting = Vec::new();
        for (from, rings) in rings.iter().enumerate() {
            for (to, ring) in rings.iter().enumerate() {
                if from != to && !dispatchers[from].outgoing_mut(to).is_empty() {
                    full.push((from, to));
                }
                if !ring.is_empty() {
                    waiting.push((from, to));
                }
            }
        }
        let choices = senders.len() + full.len() + waiting.len();
        if choices == 0 {
            break;
        }
        let choice = rng.below(choices);
        if let Some(&c) = senders.get(choice) {
            let client = &mut clients[c];
            let event = client.again.take().unwrap_or_else(|| {
                let command = random_command(&mut rng, mix, &mut next_value, &names, threads);
                client.sent.push(history.len());
                history.push(Event {
                    client: c,
                    command,
                    sent_at: time,
                    answered_at: u64::MAX,
                    reply: None,
                });
                history.len() - 1
            });
            let raw = history[event].command.encode(&names);
            let Ok(Parsed::Request(parsed)) = parser.parse(&raw) else {
                panic!("an incomplete request");
            };
            dispatchers[client.thread].dispatch(c as u32, &mut client.queue, parsed, &raw);
            if client.queue.take_again() {
                client.again = Some(event);
            } else if history[event].command == Command::Bgsave && !saving {
                // A snapshot starts unless one is under way.
                saving = true;
                asked_at.push(time);
            }
            collect(&mut clients, c, &mut history, time + 1);
            // Now and then a client goes away with commands under way.
            if mix == Mix::Rough && rng.below(40) == 0 {
                clients[c].gone = true;
                clients[c].queue.abandon();
            }
        } else if let Some(&(from, to)) = full.get(choice - senders.len()) {
            let batch = std::mem::take(dispatchers[from].outgoing_mut(to));
            rings[from][to].push_back(batch);
        } else {
            let (from, to) = waiting[choice - senders.len() - full.len()];
            let mut batch = rings[from][to].pop_front().unwrap();
            dispatchers[to].receive(from, &mut batch, |ticket, body| {
                let client = &mut clients[ticket.conn as usize];
                assert_eq!(
                    client.thread, to,
                    "seed {seed}: a result for another thread"
                );
                client.queue.complete(ticket.slot, body);
            });
            for c in 0..clients.len() {
                if clients[c].thread == to {
                    collect(&mut clients, c, &mut history, time + 1);
                }
            }
        }
        // A snapshot that started on a shard: what the shard held then is
        // what a `GET` of each of its keys returned, some time after the
        // snapshot was asked for.
        for (shard, dispatcher) in dispatchers.iter_mut().enumerate() {
            while images_seen[shard] < dispatcher.store().images.len() {
                let (generation, image) = dispatcher.store().images[images_seen[shard]];
                images_seen[shard] += 1;
                if !generations.contains(&generation) {
                    generations.push(generation);
                }
                let nth = generations
                    .iter()
                    .position(|&seen| seen == generation)
                    .unwrap();
                for key in 0..KEYS {
                    if shard_of(&names[key], threads) == shard {
                        history.push(Event {
                            client: 1000 + history.len(),
                            command: Command::Get(key),
                            sent_at: asked_at[nth],
                            answered_at: time + 1,
                            reply: Some(Reply::Value(image[key])),
                        });
                    }
                }
                dispatcher.shard_saved(ShardOutcome {
                    generation,
                    file: None,
                });
            }
            if dispatcher.take_finished_save().is_some() {
                dispatcher.save_committed(None);
                saving = false;
            }
        }
    }
    for (id, dispatcher) in dispatchers.iter().enumerate() {
        assert!(
            dispatcher.ordered_idle(),
            "seed {seed}: thread {id} is left with a reservation, a held key, a waiting \
             command or bytes set aside"
        );
        assert_eq!(dispatcher.awaiting(), 0, "seed {seed}: thread {id}");
        add(total, dispatcher.ordered_stats());
    }
    for (c, client) in clients.iter().enumerate() {
        if client.gone {
            assert!(client.queue.is_settled(), "seed {seed}: client {c}");
            continue;
        }
        assert!(
            client.sent.len() == steps() && client.answered == steps() && client.queue.is_settled(),
            "seed {seed}: client {c} sent {} commands and has {} replies when nothing is left \
             to do",
            client.sent.len(),
            client.answered,
        );
    }
    history
}

/// `true` if the commands can be put in one order that explains every
/// reply; see the head of the file.
fn explained(history: &[Event]) -> bool {
    assert!(history.len() <= 128);
    // A command that was never answered (its client went away) took
    // effect at some point after it was sent, or not at all.
    let all = (0..history.len())
        .filter(|&i| history[i].reply.is_some())
        .fold(0u128, |mask, i| mask | 1 << i);
    // The commands of each client before each command that name one of
    // its keys.
    let earlier: Vec<u128> = (0..history.len())
        .map(|i| {
            (0..i)
                .filter(|&j| {
                    history[j].client == history[i].client
                        && history[j].reply.is_some()
                        && history[j].command.shares_a_key(&history[i].command)
                })
                .fold(0, |mask, j| mask | 1 << j)
        })
        .collect();
    let mut dead: HashSet<(u128, State)> = HashSet::new();
    // The commands placed so far, and the state after each.
    let mut stack: Vec<(usize, State, bool)> = Vec::new();
    let mut done = 0u128;
    let mut state: State = [None; KEYS];
    let mut next = 0;
    loop {
        if done & all == all {
            return true;
        }
        // The first command that was answered among those not placed: a
        // command sent after that cannot come before it.
        let limit = (0..history.len())
            .filter(|&i| done >> i & 1 == 0)
            .map(|i| history[i].answered_at)
            .min()
            .unwrap_or(u64::MAX);
        let can_be_next =
            |i: usize| done >> i & 1 == 0 && history[i].sent_at < limit && earlier[i] & !done == 0;
        // An answered command that changes nothing (a read, a refusal, a
        // `DEL` that found no key) and fits here can be placed here without
        // a look at the other choices: any order that has it later is still
        // one with it moved to this place. Without this the search takes
        // for ever on a history with many reads at the same time.
        let changes_nothing = (next == 0)
            .then(|| {
                (0..history.len()).find(|&i| {
                    history[i].reply.is_some()
                        && can_be_next(i)
                        && after(&history[i], &state) == Some(state)
                })
            })
            .flatten();
        let candidate = changes_nothing.or_else(|| {
            (next..history.len()).find(|&i| {
                can_be_next(i)
                    && after(&history[i], &state)
                        .is_some_and(|after| !dead.contains(&(done | 1 << i, after)))
            })
        });
        match candidate {
            Some(i) => {
                stack.push((i, state, changes_nothing.is_some()));
                state = after(&history[i], &state).unwrap();
                done |= 1 << i;
                next = 0;
            }
            None => {
                dead.insert((done, state));
                let Some((i, before, only_choice)) = stack.pop() else {
                    return false;
                };
                done &= !(1 << i);
                state = before;
                next = if only_choice { history.len() } else { i + 1 };
            }
        }
    }
}

/// The state after `event` if it can come next in `state`.
fn after(event: &Event, state: &State) -> Option<State> {
    match &event.reply {
        Some(reply) => event.command.explains(state, reply),
        None => {
            let mut after = *state;
            event.command.apply(&mut after);
            Some(after)
        }
    }
}

fn describe(history: &[Event]) -> String {
    let mut out = String::new();
    for event in history {
        out.push_str(&format!(
            "  client {} at {:>4}..{:<4} {:?} -> {:?}\n",
            event.client, event.sent_at, event.answered_at, event.command, event.reply
        ));
    }
    out
}

/// Number of seeds; `SHARDCOREDB_ORDERING_SEEDS` overrides it.
fn seeds() -> u64 {
    std::env::var("SHARDCOREDB_ORDERING_SEEDS")
        .ok()
        .and_then(|seeds| seeds.parse().ok())
        .unwrap_or(2000)
}

fn check(mix: Mix, first: u64) -> OrderedStats {
    let mut total = OrderedStats::default();
    // `SHARDCOREDB_ORDERING_SEED` replays one seed of a mix.
    let only: Option<u64> = std::env::var("SHARDCOREDB_ORDERING_SEED")
        .ok()
        .and_then(|seed| seed.parse().ok());
    let range = match only {
        Some(seed) if (first..first + 1_000_000).contains(&seed) => seed..seed + 1,
        Some(_) => 0..0,
        None => first..first + seeds(),
    };
    for seed in range {
        // A sign of life in a long run (with `--nocapture`).
        if seed > first && (seed - first).is_multiple_of(10_000) {
            eprintln!("{mix:?}: {} interleavings explained", seed - first);
        }
        let history = run(seed, mix, &mut total);
        assert!(
            explained(&history),
            "seed {seed}: no sequential execution gives these replies:\n{}",
            describe(&history)
        );
    }
    total
}

#[test]
fn multi_key_commands_across_shards_are_explained_by_a_sequential_execution() {
    check(Mix::Plain, 0);
}

/// The check has teeth: a server that splits these commands by shard, as
/// every server did before they were ordered, is found out within a few
/// interleavings.
#[test]
fn a_server_that_splits_is_not_explained() {
    let mut total = OrderedStats::default();
    let found = (0..200).find(|&seed| {
        let history = run_as(seed, Mix::Plain, MultiKey::Split, &mut total);
        !explained(&history)
    });
    assert!(
        found.is_some(),
        "200 interleavings of split commands all have a sequential execution"
    );
    assert_eq!(total, OrderedStats::default(), "nothing is ordered");
}

#[test]
fn msetnx_across_shards_is_explained_by_a_sequential_execution() {
    check(Mix::Msetnx, 1_000_000);
}

#[test]
fn writes_across_shards_are_explained_with_copies_of_hot_keys() {
    check(Mix::Hot, 2_000_000);
}

#[test]
fn lost_clients_refusals_and_snapshots_leave_one_order_and_nothing_behind() {
    let did = check(Mix::Rough, 3_000_000);
    if std::env::var_os("SHARDCOREDB_ORDERING_SEED").is_some() {
        return;
    }
    // The cases the design names have all occurred.
    assert!(did.commands > 0 && did.followers > 0, "{did:?}");
    assert!(did.gave_way > 0, "no command gave way: {did:?}");
    assert!(
        did.kept > 0,
        "no request to give way crossed a run: {did:?}"
    );
    assert!(did.waited > 0 && did.queued > 0, "nothing waited: {did:?}");
    assert!(did.refused > 0, "no reservation was refused: {did:?}");
    assert!(did.inherited > 0, "no command inherited an age: {did:?}");
    assert!(did.snapshots_postponed > 0, "no snapshot waited: {did:?}");
}

/// The check itself: it accepts what one thread would have replied and
/// refuses a reply that mixes two writes.
#[test]
fn the_check_tells_a_mixed_reply_from_a_whole_one() {
    let event = |client, command, sent_at, answered_at, reply| Event {
        client,
        command,
        sent_at,
        answered_at,
        reply: Some(reply),
    };
    let whole = [
        event(0, Command::Mset(vec![0, 1], 1), 0, 10, Reply::Ok),
        event(1, Command::Mset(vec![0, 1], 2), 0, 10, Reply::Ok),
        event(
            2,
            Command::Mget(vec![0, 1]),
            2,
            8,
            Reply::Values(vec![Some(2), Some(2)]),
        ),
        event(
            2,
            Command::Mget(vec![0, 1]),
            12,
            14,
            Reply::Values(vec![Some(1), Some(1)]),
        ),
    ];
    assert!(explained(&whole));
    let mixed = [
        event(0, Command::Mset(vec![0, 1], 1), 0, 10, Reply::Ok),
        event(1, Command::Mset(vec![0, 1], 2), 0, 10, Reply::Ok),
        event(
            2,
            Command::Mget(vec![0, 1]),
            2,
            8,
            Reply::Values(vec![Some(1), Some(2)]),
        ),
    ];
    assert!(!explained(&mixed));
    // A read that returns what was there before a write it was sent after.
    let stale = [
        event(0, Command::Mset(vec![0, 1], 1), 0, 4, Reply::Ok),
        event(1, Command::Get(0), 6, 8, Reply::Value(None)),
    ];
    assert!(!explained(&stale));
    // The commands of one client stay in the order it sent them, even
    // though it did not wait for the first reply.
    let reordered = [
        event(0, Command::Set(0, 1), 0, 10, Reply::Ok),
        event(0, Command::Set(0, 2), 2, 10, Reply::Ok),
        event(1, Command::Get(0), 12, 14, Reply::Value(Some(1))),
    ];
    assert!(!explained(&reordered));
}

/// The shard of the coordinator itself has no memory for its part, and the
/// other shard, where the key is held, has nothing to say about a command
/// that is withdrawn while it waits: the client is answered at once.
#[test]
fn a_refusal_by_the_own_shard_needs_no_message_from_another_thread() {
    let names: Vec<Vec<u8>> = (0..)
        .map(|n| format!("key:{n}").into_bytes())
        .scan([0; 2], |found, name| {
            let shard = shard_of(&name, 2);
            found[shard] += 1;
            Some((shard, found[shard], name))
        })
        .filter(|(shard, nth, _)| *nth == shard + 1)
        .map(|(_, _, name)| name)
        .take(2)
        .collect();
    let of = |shard| {
        names
            .iter()
            .find(|name| shard_of(name, 2) == shard)
            .unwrap()
    };
    let (near, far) = (of(0), of(1));
    let state = Arc::new(ServerState::new(0, false, None));
    let mut d: Vec<Dispatcher<Watched>> = (0..2)
        .map(|id| {
            let store = Watched {
                inner: Engine::new(),
                capacity: if id == 0 { 0 } else { usize::MAX },
                names: Vec::new(),
                images: Vec::new(),
            };
            Dispatcher::with_state(id, 2, store, Arc::clone(&state))
        })
        .collect();
    let mut queues = [ReplyQueue::new(), ReplyQueue::new()];
    let mut parser = Parser::new();
    let mut send = |d: &mut Dispatcher<Watched>, queue: &mut ReplyQueue, args: &[&[u8]]| {
        let raw = request(args);
        let Ok(Parsed::Request(parsed)) = parser.parse(&raw) else {
            panic!("an incomplete request");
        };
        d.dispatch(d.id() as u32, queue, parsed, &raw);
    };
    // Thread 1 holds the key of its shard for a command that waits for the
    // answer of thread 0.
    send(&mut d[1], &mut queues[1], &[b"MGET", far, near]);
    send(&mut d[0], &mut queues[0], &[b"MSET", near, b"1", far, b"1"]);
    let reply = String::from_utf8(std::mem::take(queues[0].ready_mut())).unwrap();
    assert!(reply.starts_with("-OOM "), "{reply:?}");
    assert!(queues[0].is_settled());

    let mut moved = true;
    while moved {
        moved = false;
        for (from, to) in [(0, 1), (1, 0)] {
            let mut batch = std::mem::take(d[from].outgoing_mut(to));
            moved |= !batch.is_empty();
            d[to].receive(from, &mut batch, |ticket, body| {
                queues[ticket.conn as usize].complete(ticket.slot, body);
            });
        }
    }
    let reply = String::from_utf8(std::mem::take(queues[1].ready_mut())).unwrap();
    assert_eq!(reply, "*2\r\n$-1\r\n$-1\r\n");
    assert!(d.iter().all(Dispatcher::ordered_idle));
}
