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
//! One of the mixes has transactions as well: a `MULTI`, up to five of these
//! commands and an `EXEC`, sent in one go. A transaction is one command of
//! the history, and its reply the replies of all of its commands. In some of
//! them the clients `WATCH` keys at times: then the sequential execution has
//! to carry a transaction out if none of the keys its client watches has
//! changed by then, and must not if one has, which is what the replies have
//! to say as well.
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
//! after a reply contains that write). Another does all that with copies of
//! hot keys and with limits on what a connection may have under way. A
//! third has the remaining commands that write one key, commands with many
//! keys, `DBSIZE`, and time limits with clocks that move: each thread's at
//! its own moments, as in the event loop. A time limit that runs out is an
//! event of its own in the order, which falls between the moment when the
//! clock of some thread has reached it and the moment when all have.
//!
//! In a third of the runs one thread has coordinated many commands before,
//! so that the ages the threads give out start far apart. How often a
//! command is overtaken is checked in every run: by no more commands of
//! another thread than its clients can have under way at a time.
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
use shardcoredb::replies::{OutputLimits, ReplyQueue};
use shardcoredb_resp::{Parsed, Parser};
use shardcoredb_storage::{
    Engine, KeyExpiry, SetExpiry, SetOptions, SetOutcome, ShardStore, StoreError, Sweep,
};
use std::sync::Arc;

/// Keys all clients share.
const KEYS: usize = 6;
/// Commands per client.
const STEPS: usize = 10;
/// The time at which every clock starts.
const START_MS: u64 = 1_000_000;
/// Most keys a command names beside those the clients share.
const FILL: usize = 40;

/// Commands per client; `SHARDCOREDB_ORDERING_STEPS` overrides it, to look
/// for a short history that fails.
fn steps() -> usize {
    std::env::var("SHARDCOREDB_ORDERING_STEPS")
        .ok()
        .and_then(|steps| steps.parse().ok())
        .unwrap_or(STEPS)
}

/// What a key has: a number, and the time at which it goes (0: never). No
/// two time limits of a run are the same.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
struct Item {
    value: Option<u32>,
    deadline: u64,
    /// The value and time limit of a key that has run out and has not been
    /// written since.
    gone: Option<(u32, u64)>,
}

impl Item {
    fn new(value: u32, deadline: u64) -> Self {
        Self {
            value: Some(value),
            deadline,
            gone: None,
        }
    }

    /// What a command on keys of several shards that was sent at `now_ms`
    /// may find in place of nothing: each shard judges the time limits by
    /// the time the command was sent, and a shard that has answered does not
    /// look again when the key runs out while another keeps the command
    /// waiting.
    fn gone_since(&self, now_ms: u64) -> Option<u32> {
        self.gone
            .filter(|&(_, deadline)| now_ms <= deadline)
            .map(|(value, _)| value)
    }
}

/// The most clients of a run.
const CLIENTS: usize = 5;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
struct State {
    items: [Item; KEYS],
    /// The keys each client watches, one bit for each; none once one of them
    /// has changed.
    watched: [u8; CLIENTS],
    /// One of them has changed.
    changed: [bool; CLIENTS],
}

impl State {
    fn unwatch(&mut self, client: usize) {
        self.watched[client] = 0;
        self.changed[client] = false;
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Command {
    Set(usize, u32),
    Get(usize),
    Del(Vec<usize>),
    Exists(Vec<usize>),
    Mset(Vec<usize>, u32),
    Mget(Vec<usize>),
    Msetnx(Vec<usize>, u32),
    Incr(usize),
    /// `SET` with `NX` (`true`) or `XX`.
    SetIf(usize, u32, bool),
    SetKeepTtl(usize, u32),
    /// `SET` with `PXAT`.
    SetUntil(usize, u32, u64),
    ExpireAt(usize, u64),
    Persist(usize),
    Dbsize,
    Bgsave,
    /// Not a command: the time limit of a key has run out, which the event
    /// with the given index has set.
    Expired(usize, u64, usize),
    /// `MULTI`, the commands, `EXEC`. The keys of all of them and those that
    /// are watched, and the client if it watches any.
    Exec(Vec<Command>, Vec<usize>, Option<usize>),
    /// The same with `DISCARD` at the end.
    Discard(Vec<Command>, usize),
    Watch(Vec<usize>, usize),
    Unwatch(usize),
}

impl Command {
    fn keys(&self) -> &[usize] {
        match self {
            Command::Set(key, _)
            | Command::Get(key)
            | Command::Incr(key)
            | Command::SetIf(key, ..)
            | Command::SetKeepTtl(key, _)
            | Command::SetUntil(key, ..)
            | Command::ExpireAt(key, _)
            | Command::Persist(key)
            | Command::Expired(key, ..) => std::slice::from_ref(key),
            Command::Del(keys)
            | Command::Exists(keys)
            | Command::Mset(keys, _)
            | Command::Mget(keys)
            | Command::Msetnx(keys, _)
            | Command::Exec(_, keys, _)
            | Command::Watch(keys, _) => keys,
            Command::Bgsave | Command::Dbsize | Command::Discard(..) | Command::Unwatch(_) => &[],
        }
    }

    fn only_reads(&self) -> bool {
        matches!(
            self,
            Command::Get(_)
                | Command::Exists(_)
                | Command::Mget(_)
                | Command::Dbsize
                | Command::Watch(..)
        )
    }

    /// `true` for the commands about watched keys: those of one client have
    /// the order in which it sent them, whatever their keys. (Two
    /// transactions without watched keys have one only if they share a key.)
    fn is_about_watched_keys(&self) -> bool {
        matches!(
            self,
            Command::Exec(_, _, Some(_))
                | Command::Discard(..)
                | Command::Watch(..)
                | Command::Unwatch(_)
        )
    }

    /// `true` if a transaction that was answered `reply` changes nothing in
    /// whatever state it is carried out. One that stores a key and removes
    /// it again changes nothing if the key was missing, and removes it
    /// otherwise, with the same replies. (What its client watches is not the
    /// matter: that is settled by the commands of the client, whose order is
    /// known.)
    fn never_changes(&self, reply: &Reply) -> bool {
        let (Command::Exec(commands, ..), Reply::Each(replies)) = (self, reply) else {
            return true;
        };
        commands.iter().zip(replies).all(|(command, reply)| {
            command.only_reads() || matches!(reply, Reply::Value(None) | Reply::Integer(0))
        })
    }

    /// The time limit the command sets.
    fn deadline(&self) -> Option<u64> {
        match self {
            Command::SetUntil(_, _, deadline) | Command::ExpireAt(_, deadline) => Some(*deadline),
            _ => None,
        }
    }

    fn shares_a_key(&self, other: &Command) -> bool {
        self.keys().iter().any(|key| other.keys().contains(key))
    }

    fn writes(&self, key: usize) -> bool {
        match self {
            Command::Exec(commands, ..) => commands.iter().any(|command| command.writes(key)),
            _ => !self.only_reads() && self.keys().contains(&key),
        }
    }

    /// `true` if one of them writes a key that the other names: only then
    /// does one wait for the other.
    fn conflicts_with(&self, other: &Command) -> bool {
        let both = self.keys().iter().filter(|key| other.keys().contains(key));
        both.copied()
            .any(|key| self.writes(key) || other.writes(key))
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
    images: Vec<(u64, [Option<u32>; KEYS])>,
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

common::collections::collections_of_field!(Watched, inner);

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

    fn watch(&mut self, key: &[u8]) {
        self.inner.watch(key);
    }

    fn unwatch(&mut self, key: &[u8]) {
        self.inner.unwatch(key);
    }

    fn watched_number(&mut self, key: &[u8], now_ms: u64) -> u64 {
        self.inner.watched_number(key, now_ms)
    }

    fn begin_snapshot(&mut self, generation: u64, now_ms: u64) {
        let mut image = [None; KEYS];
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
    /// The replies of the commands of a transaction.
    Each(Vec<Reply>),
    /// The null array: a watched key has changed.
    NotDone,
    Other(String),
}

impl Command {
    /// What a single thread executing the commands one by one replies.
    fn apply(&self, state: &mut State) -> Reply {
        match self {
            Command::Watch(keys, client) => {
                if !state.changed[*client] {
                    for key in keys {
                        state.watched[*client] |= 1 << key;
                    }
                }
                Reply::Ok
            }
            Command::Unwatch(client) | Command::Discard(_, client) => {
                state.unwatch(*client);
                Reply::Ok
            }
            Command::Exec(commands, _, client) => {
                if let Some(client) = *client {
                    let changed = state.changed[client];
                    state.unwatch(client);
                    if changed {
                        return Reply::NotDone;
                    }
                }
                Reply::Each(
                    commands
                        .iter()
                        .map(|command| command.apply(state))
                        .collect(),
                )
            }
            command => {
                let before = state.items;
                let reply = command.apply_to_items(&mut state.items);
                // No command stores what is there already.
                for (key, before) in before.iter().enumerate() {
                    let item = &state.items[key];
                    if (item.value, item.deadline) != (before.value, before.deadline) {
                        for client in 0..CLIENTS {
                            if state.watched[client] >> key & 1 != 0 {
                                state.watched[client] = 0;
                                state.changed[client] = true;
                            }
                        }
                    }
                }
                reply
            }
        }
    }

    fn apply_to_items(&self, state: &mut [Item; KEYS]) -> Reply {
        match self {
            Command::Set(key, value) => {
                state[*key] = Item::new(*value, 0);
                Reply::Ok
            }
            Command::Get(key) => Reply::Value(state[*key].value),
            Command::Del(keys) => {
                let removed = keys
                    .iter()
                    .filter(|&&key| std::mem::take(&mut state[key]).value.is_some())
                    .count();
                Reply::Integer(removed as i64)
            }
            Command::Exists(keys) => {
                let found = keys.iter().filter(|&&key| state[key].value.is_some());
                Reply::Integer(found.count() as i64)
            }
            Command::Mset(keys, value) => {
                for &key in keys {
                    state[key] = Item::new(*value, 0);
                }
                Reply::Ok
            }
            Command::Mget(keys) => {
                Reply::Values(keys.iter().map(|&key| state[key].value).collect())
            }
            Command::Msetnx(keys, value) => {
                if keys.iter().any(|&key| state[key].value.is_some()) {
                    return Reply::Integer(0);
                }
                for &key in keys {
                    state[key] = Item::new(*value, 0);
                }
                Reply::Integer(1)
            }
            Command::Incr(key) => {
                let value = state[*key].value.unwrap_or(0) + 1;
                state[*key] = Item::new(value, state[*key].deadline);
                Reply::Integer(i64::from(value))
            }
            Command::SetIf(key, value, if_absent) => {
                if state[*key].value.is_none() != *if_absent {
                    return Reply::Value(None);
                }
                state[*key] = Item::new(*value, 0);
                Reply::Ok
            }
            Command::SetKeepTtl(key, value) => {
                state[*key] = Item::new(*value, state[*key].deadline);
                Reply::Ok
            }
            Command::SetUntil(key, value, deadline) => {
                state[*key] = Item::new(*value, *deadline);
                Reply::Ok
            }
            Command::ExpireAt(key, deadline) => {
                let found = state[*key].value.is_some();
                if found {
                    state[*key].deadline = *deadline;
                }
                Reply::Integer(i64::from(found))
            }
            Command::Persist(key) => {
                let had = std::mem::take(&mut state[*key].deadline) != 0;
                Reply::Integer(i64::from(had))
            }
            Command::Expired(key, deadline, _) => {
                let item = state[*key];
                if item.deadline == *deadline {
                    state[*key] = Item {
                        gone: item.value.map(|value| (value, *deadline)),
                        ..Item::default()
                    };
                }
                Reply::Ok
            }
            // See `explains`.
            Command::Dbsize => Reply::Integer(0),
            Command::Bgsave => Reply::Ok,
            Command::Exec(..) | Command::Discard(..) | Command::Watch(..) | Command::Unwatch(_) => {
                unreachable!("not about the items")
            }
        }
    }

    /// The state after the command, which was sent at `now_ms`, if `reply`
    /// is what it replies in `state`; `None` if it is not.
    fn explains(&self, state: &State, reply: &Reply, now_ms: u64) -> Option<State> {
        let items = &state.items;
        let gone = |key: &usize| items[*key].gone_since(now_ms);
        // Keys that may count although they have run out.
        let more = match self {
            Command::Exists(keys) => keys.iter().filter(|key| gone(key).is_some()).count(),
            Command::Del(keys) => (0..KEYS)
                .filter(|key| keys.contains(key) && gone(key).is_some())
                .count(),
            _ => 0,
        };
        match (self, reply) {
            (Command::Mget(keys), Reply::Values(values)) => {
                let fits = |(key, value): (&usize, &Option<u32>)| {
                    *value == items[*key].value || value.is_some() && *value == gone(key)
                };
                (keys.len() == values.len() && keys.iter().zip(values).all(fits)).then_some(*state)
            }
            (Command::Msetnx(keys, _), Reply::Integer(0)) => keys
                .iter()
                .any(|key| items[*key].value.is_some() || gone(key).is_some())
                .then_some(*state),
            (Command::Exists(_) | Command::Del(_), Reply::Integer(found)) => {
                let mut after = *state;
                let Reply::Integer(least) = self.apply(&mut after) else {
                    unreachable!()
                };
                (least..=least + more as i64)
                    .contains(found)
                    .then_some(after)
            }
            // Refused for want of memory: nothing was stored.
            (Command::Set(..) | Command::Mset(..) | Command::Msetnx(..), Reply::Other(error))
                if error.starts_with("-OOM") =>
            {
                Some(*state)
            }
            (Command::Exec(_, _, client), Reply::Other(error))
                if error.starts_with("-EXECABORT") && error.contains("OOM") =>
            {
                let mut after = *state;
                if let Some(client) = *client {
                    after.unwatch(client);
                }
                Some(after)
            }
            // Started, or refused because one is under way.
            (Command::Bgsave, Reply::Other(_)) => Some(*state),
            // The shards are counted at different moments.
            (Command::Dbsize, Reply::Integer(_)) => Some(*state),
            _ => {
                let mut after = *state;
                (self.apply(&mut after) == *reply).then_some(after)
            }
        }
    }

    /// The requests the client sends for the command.
    fn requests(&self, names: &[Vec<u8>], fill: usize) -> Vec<Vec<u8>> {
        match self {
            Command::Exec(commands, ..) | Command::Discard(commands, _) => {
                let mut requests = vec![request(&[b"MULTI"])];
                requests.extend(commands.iter().map(|command| command.encode(names, fill)));
                requests.push(match self {
                    Command::Exec(..) => request(&[b"EXEC"]),
                    _ => request(&[b"DISCARD"]),
                });
                requests
            }
            command => vec![command.encode(names, fill)],
        }
    }

    /// How many replies come before the one that counts: `+OK` and a
    /// `+QUEUED` for each command of a transaction.
    fn replies_before(&self) -> usize {
        match self {
            Command::Exec(commands, ..) | Command::Discard(commands, _) => 1 + commands.len(),
            _ => 0,
        }
    }

    /// The bytes of the command. `MSET`, `DEL` and `EXISTS` also name
    /// `fill` other keys: an `MSET` keys that no other kind of command
    /// names, the others keys that never exist. They change no reply and
    /// make the commands wait for each other on more shards.
    fn encode(&self, names: &[Vec<u8>], fill: usize) -> Vec<u8> {
        let value = |value: &u32| value.to_string().into_bytes();
        let others = |name: &str| -> Vec<Vec<u8>> {
            (0..fill)
                .map(|n| format!("{name}:{n}").into_bytes())
                .collect()
        };
        let listed = |name: &[u8], keys: &[usize]| {
            let mut args: Vec<&[u8]> = vec![name];
            args.extend(keys.iter().map(|&key| &names[key][..]));
            let absent = others("absent");
            args.extend(absent.iter().map(|name| &name[..]));
            request(&args)
        };
        let pairs = |name: &[u8], keys: &[usize], value: &[u8]| {
            let mut args: Vec<&[u8]> = vec![name];
            for &key in keys {
                args.push(&names[key]);
                args.push(value);
            }
            let stored = match name {
                b"MSET" => others("stored"),
                _ => Vec::new(),
            };
            for name in &stored {
                args.extend([&name[..], value]);
            }
            request(&args)
        };
        match self {
            Command::Set(key, v) => request(&[b"SET", &names[*key], &value(v)]),
            Command::Get(key) => request(&[b"GET", &names[*key]]),
            Command::Del(keys) => listed(b"DEL", keys),
            Command::Exists(keys) => listed(b"EXISTS", keys),
            Command::Mget(keys) | Command::Watch(keys, _) => {
                let name = match self {
                    Command::Mget(_) => &b"MGET"[..],
                    _ => b"WATCH",
                };
                let mut args: Vec<&[u8]> = vec![name];
                args.extend(keys.iter().map(|&key| &names[key][..]));
                request(&args)
            }
            Command::Mset(keys, v) => pairs(b"MSET", keys, &value(v)),
            Command::Msetnx(keys, v) => pairs(b"MSETNX", keys, &value(v)),
            Command::Incr(key) => request(&[b"INCR", &names[*key]]),
            Command::SetIf(key, v, if_absent) => {
                let option: &[u8] = if *if_absent { b"NX" } else { b"XX" };
                request(&[b"SET", &names[*key], &value(v), option])
            }
            Command::SetKeepTtl(key, v) => request(&[b"SET", &names[*key], &value(v), b"KEEPTTL"]),
            Command::SetUntil(key, v, deadline) => {
                let deadline = deadline.to_string().into_bytes();
                request(&[b"SET", &names[*key], &value(v), b"PXAT", &deadline])
            }
            Command::ExpireAt(key, deadline) => {
                let deadline = deadline.to_string().into_bytes();
                request(&[b"PEXPIREAT", &names[*key], &deadline])
            }
            Command::Persist(key) => request(&[b"PERSIST", &names[*key]]),
            Command::Dbsize => request(&[b"DBSIZE"]),
            Command::Bgsave => request(&[b"BGSAVE"]),
            Command::Unwatch(_) => request(&[b"UNWATCH"]),
            Command::Expired(..) => unreachable!("no client sends it"),
            Command::Exec(..) | Command::Discard(..) => {
                unreachable!("transactions are not nested")
            }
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
            b'*' if head == b"*-1" => (Reply::NotDone, rest),
            b'*' => {
                let mut rest = rest;
                let mut each = Vec::new();
                for _ in 0..number(&head[1..]) {
                    let (reply, after) = one(rest)?;
                    each.push(reply);
                    rest = after;
                }
                let values: Option<Vec<Option<u32>>> = each
                    .iter()
                    .map(|reply| match reply {
                        Reply::Value(value) => Some(*value),
                        _ => None,
                    })
                    .collect();
                (values.map_or(Reply::Each(each), Reply::Values), rest)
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
    /// Replies that have come for the next command to be answered and are
    /// not the one that counts ([`Command::replies_before`]).
    before: usize,
    /// The keys it watches.
    watches: Vec<usize>,
    /// The command sent last, if the dispatcher has asked for it again when
    /// the replies to those before it are in.
    again: Option<usize>,
    /// It has gone away: it sends nothing more and reads nothing.
    gone: bool,
}

struct Event {
    client: usize,
    command: Command,
    /// Keys it names beside those of `command`; see [`Command::encode`].
    fill: usize,
    /// What the clock of the client's thread said when it was sent.
    now_ms: u64,
    sent_at: u64,
    answered_at: u64,
    reply: Option<Reply>,
}

impl Event {
    /// Refused for want of memory, a command or a transaction.
    fn is_refused(&self) -> bool {
        matches!(&self.reply, Some(Reply::Other(error)) if error.contains("OOM"))
    }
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
    /// `Hot` and `Rough` at once, on connections that are paused for what
    /// they have under way.
    Both,
    /// Every command that writes one key, `DBSIZE`, commands with many keys,
    /// and time limits that run out.
    Clock,
    /// Transactions of several commands, and the other commands.
    Transactions,
    /// The same as `Hot` and as `Rough`, with transactions on keys of at
    /// least two shards.
    HotTransactions,
    RoughTransactions,
    /// The same three with watched keys.
    Watches,
    HotWatches,
    RoughWatches,
}

impl Mix {
    /// The mix of the commands that are not transactions.
    fn base(self) -> Mix {
        match self {
            Mix::Transactions | Mix::Watches => Mix::Msetnx,
            Mix::HotTransactions | Mix::HotWatches => Mix::Hot,
            Mix::RoughTransactions | Mix::RoughWatches => Mix::Rough,
            mix => mix,
        }
    }

    fn has_watches(self) -> bool {
        matches!(self, Mix::Watches | Mix::HotWatches | Mix::RoughWatches)
    }
}

/// What a client, given by its number and the keys it watches, sends next.
fn random_command_of(
    (client, watches): (usize, &mut Vec<usize>),
    rng: &mut Rng,
    mix: Mix,
    next_value: &mut u32,
    names: &[Vec<u8>],
    threads: usize,
    limits: &mut TimeLimits,
) -> Command {
    if mix.has_watches() {
        match rng.below(24) {
            0..=5 => {
                let keys: Vec<usize> = (0..rng.between(1, 3)).map(|_| rng.below(KEYS)).collect();
                watches.extend(&keys);
                return Command::Watch(keys, client);
            }
            6 => {
                watches.clear();
                return Command::Unwatch(client);
            }
            _ => {}
        }
    }
    let command = random_command(rng, mix, next_value, names, threads, limits, watches);
    let Command::Exec(commands, keys, _) = command else {
        return command;
    };
    let watching = !watches.is_empty();
    watches.clear();
    if mix.has_watches() && rng.below(12) == 0 {
        return Command::Discard(commands, client);
    }
    Command::Exec(commands, keys, watching.then_some(client))
}

/// A transaction of one to five commands.
fn random_transaction(
    rng: &mut Rng,
    mix: Mix,
    next_value: &mut u32,
    names: &[Vec<u8>],
    threads: usize,
    watches: &[usize],
) -> Command {
    loop {
        let commands: Vec<Command> = (0..rng.between(1, 5))
            .map(|_| {
                let keys: Vec<usize> = (0..rng.between(1, 3)).map(|_| rng.below(KEYS)).collect();
                let key = keys[0];
                let mut value = || {
                    *next_value += 1000;
                    *next_value
                };
                match rng.below(10) {
                    8 => Command::Incr(key),
                    9 => Command::SetIf(key, value(), keys.len() > 1),
                    0 => Command::Set(key, value()),
                    1 => Command::Get(key),
                    2 => Command::Del(keys),
                    3 => Command::Exists(keys),
                    4 | 5 => Command::Mset(keys, value()),
                    6 if keys.len() > 1 => Command::Mget(keys),
                    6 => Command::Get(key),
                    _ => Command::Msetnx(vec![key], value()),
                }
            })
            .collect();
        let mut keys: Vec<usize> = commands.iter().flat_map(Command::keys).copied().collect();
        keys.extend(watches);
        keys.sort_unstable();
        keys.dedup();
        let shard = |key: usize| shard_of(&names[key], threads);
        // On one shard it has the limits of a single-shard command; see
        // `random_command`.
        if mix == Mix::Msetnx || keys.iter().any(|&key| shard(key) != shard(keys[0])) {
            return Command::Exec(commands, keys, None);
        }
    }
}

impl Mix {
    fn has_copies(self) -> bool {
        matches!(self, Mix::Hot | Mix::Both)
    }

    fn is_rough(self) -> bool {
        matches!(self, Mix::Rough | Mix::Both)
    }
}

/// Gives out time limits, each another one and a little after now.
struct TimeLimits {
    now_ms: u64,
    last: u64,
}

impl TimeLimits {
    fn next(&mut self, rng: &mut Rng) -> u64 {
        self.last = (self.last + 1).max(self.now_ms + rng.between(1, 20) as u64);
        self.last
    }
}

fn random_command(
    rng: &mut Rng,
    mix: Mix,
    next_value: &mut u32,
    names: &[Vec<u8>],
    threads: usize,
    limits: &mut TimeLimits,
    watches: &[usize],
) -> Command {
    let transactions = mix != mix.base();
    let mix = mix.base();
    if transactions && rng.below(3) == 0 {
        return random_transaction(rng, mix, next_value, names, threads, watches);
    }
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
            if !(mix.has_copies() || mix.is_rough()) || spread {
                return keys;
            }
        }
    };
    let mut value = || {
        // Far enough apart that no `INCR` arrives at a value that is stored:
        // a write that stores what is there would look like one without an
        // effect (see `explained`).
        *next_value += 1000;
        *next_value
    };
    let kinds = match mix {
        Mix::Plain => 7,
        Mix::Msetnx => 8,
        Mix::Hot | Mix::Both => 5,
        Mix::Rough => 9,
        Mix::Clock => {
            let key = rng.below(KEYS);
            match rng.below(20) {
                0 | 1 => return Command::Incr(key),
                2 | 3 => return Command::SetIf(key, value(), rng.below(2) == 0),
                4 => return Command::SetKeepTtl(key, value()),
                5..=7 => return Command::SetUntil(key, value(), limits.next(rng)),
                8 | 9 => return Command::ExpireAt(key, limits.next(rng)),
                10 => return Command::Persist(key),
                11 => return Command::Dbsize,
                _ => 8,
            }
        }
        _ => unreachable!("not a base mix"),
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
        if !mix.has_copies() {
            return self;
        }
        if mix == Mix::Both && rng.below(12) == 0 {
            return Command::Bgsave;
        }
        match rng.below(8) {
            0..=3 => Command::Get(rng.below(KEYS)),
            4 => Command::Msetnx(some_keys(rng), value()),
            _ => self,
        }
    }
}

/// What happened in some runs.
#[derive(Debug, Default, PartialEq, Eq)]
struct Did {
    ordered: OrderedStats,
    /// Reads answered from a copy.
    hits: u64,
    /// Time limits that ran out.
    expired: u64,
    /// The most commands of one thread that overtook a command; see
    /// [`most_overtaken`].
    overtaken: usize,
    /// Transactions with watched keys that were carried out, and those that
    /// were not because one had changed.
    unchanged: u64,
    changed: u64,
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

/// A command across shards, from when it is sent, to see what overtakes it.
struct Watch {
    event: usize,
    /// For each other thread that is sent something with it, the number of
    /// the batch.
    batches: Vec<(usize, u64)>,
    /// When the last of these batches had arrived.
    arrived_at: Option<u64>,
    /// Its age, while it is not decided.
    age: Option<u64>,
    /// When it was decided. An `EXEC` is answered a round trip later: what
    /// is sent and answered in between has not overtaken it.
    decided_at: u64,
}

/// Lets thread `from` coordinate `n` commands on keys of two shards that
/// nothing else names, before anything else happens.
fn give_out_ages(
    dispatchers: &mut [Dispatcher<Watched>],
    from: usize,
    shards: [usize; 2],
    n: usize,
) {
    let threads = dispatchers.len();
    let on = |shard: usize| {
        (0..)
            .map(|n| format!("before:{n}").into_bytes())
            .find(|name| shard_of(name, threads) == shard)
            .unwrap()
    };
    let raw = request(&[b"MGET", &on(shards[0]), &on(shards[1])]);
    let mut queue = ReplyQueue::new();
    let mut parser = Parser::new();
    for _ in 0..n {
        let Ok(Parsed::Request(parsed)) = parser.parse(&raw) else {
            panic!("an incomplete request");
        };
        dispatchers[from].dispatch(0, &mut queue, parsed, &raw);
    }
    let mut moved = true;
    while moved {
        moved = false;
        for from in 0..threads {
            for to in (0..threads).filter(|&to| to != from) {
                let mut batch = std::mem::take(dispatchers[from].outgoing_mut(to));
                moved |= !batch.is_empty();
                dispatchers[to].receive(from, &mut batch, |ticket, body| {
                    queue.complete(ticket.slot, body);
                });
            }
        }
    }
    assert!(queue.is_settled());
}

/// Runs one interleaving and returns what the clients saw, with what each
/// shard held when a snapshot of it started as a `GET` per key. Adds what
/// the ordered commands did to `total`.
fn run(seed: u64, mix: Mix, total: &mut Did) -> Vec<Event> {
    run_as(seed, mix, MultiKey::Atomic, total)
}

/// [`run`] on a server that does `multi_key` with commands on keys of
/// several shards.
fn run_as(seed: u64, mix: Mix, multi_key: MultiKey, total: &mut Did) -> Vec<Event> {
    let (full_mix, mix) = (mix, mix.base());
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
                capacity: if mix.is_rough() && id == short {
                    2
                } else {
                    usize::MAX
                },
                names: names.clone(),
                images: Vec::new(),
            };
            let mut dispatcher = Dispatcher::with_state(id, threads, store, Arc::clone(&state));
            dispatcher.set_hot_keys(mix.has_copies().then_some(HotConfig {
                sample: 1,
                window: 64,
                promote: 2,
                keep: 0,
                write_share: 1,
                cooldown: 0,
                ..HotConfig::default()
            }));
            dispatcher.set_multi_key(multi_key);
            dispatcher.set_now_ms(START_MS);
            dispatcher
        })
        .collect();
    if rng.below(3) == 0 {
        let (from, n) = (rng.below(threads), rng.between(1, 200));
        let shard = rng.below(threads);
        let other = (shard + rng.between(1, threads - 1)) % threads;
        give_out_ages(&mut dispatchers, from, [shard, other], n);
    }
    // The clock, and what each thread has last read of it.
    let mut limits = TimeLimits {
        now_ms: START_MS,
        last: 0,
    };
    let mut clocks = vec![START_MS; threads];
    // The events that set a time limit that has not run out on all threads,
    // and those that stand for the end of one.
    let mut limits_set: Vec<usize> = Vec::new();
    let mut running_out: Vec<usize> = Vec::new();
    // Batches handed over and not processed yet: `rings[from][to]`.
    let mut rings: Vec<Vec<VecDeque<Batch>>> = (0..threads)
        .map(|_| (0..threads).map(|_| VecDeque::new()).collect())
        .collect();
    // How many were handed over and how many have been processed.
    let mut handed = vec![vec![0u64; threads]; threads];
    let mut processed = handed.clone();
    let mut watched: Vec<Watch> = Vec::new();
    let output = OutputLimits {
        max_outstanding: 12,
        ..OutputLimits::new(600, 0)
    };
    let mut clients: Vec<Client> = (0..rng.between(2, 5))
        .map(|_| Client {
            thread: rng.below(threads),
            depth: rng.between(1, 4),
            queue: ReplyQueue::new(),
            stream: Vec::new(),
            sent: Vec::new(),
            answered: 0,
            before: 0,
            watches: Vec::new(),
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
            if client.before < event.command.replies_before() {
                let expected = if client.before == 0 {
                    Reply::Ok
                } else {
                    Reply::Other("+QUEUED".into())
                };
                assert_eq!(reply, expected, "{:?}", event.command);
                client.before += 1;
                continue;
            }
            client.before = 0;
            // An array of bulk strings looks like the reply to an `MGET`.
            event.reply = Some(match (&event.command, reply) {
                (Command::Exec(..), Reply::Values(values)) => {
                    Reply::Each(values.into_iter().map(Reply::Value).collect())
                }
                (_, reply) => reply,
            });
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
        if mix == Mix::Clock && rng.below(4) == 0 {
            limits.now_ms += rng.below(6) as u64;
            let now_ms = limits.now_ms;
            let thread = rng.below(threads);
            clocks[thread] = now_ms;
            dispatchers[thread].set_now_ms(now_ms);
            if rng.below(4) == 0 {
                dispatchers[thread].sweep(64);
            }
            // The first thread has reached the limit.
            limits_set.retain(|&setter| {
                let command = &history[setter].command;
                let (key, deadline) = (command.keys()[0], command.deadline().unwrap());
                // It is there up to and including that moment, unless the
                // limit is set at that moment: then it is gone at once.
                if now_ms < deadline {
                    return true;
                }
                running_out.push(history.len());
                history.push(Event {
                    client: 2000 + setter,
                    command: Command::Expired(key, deadline, setter),
                    fill: 0,
                    now_ms,
                    sent_at: time,
                    answered_at: u64::MAX,
                    reply: Some(Reply::Ok),
                });
                false
            });
        }
        // The last one has, and the command that set it has been answered.
        let slowest = *clocks.iter().min().unwrap();
        running_out.retain(|&event| {
            let Command::Expired(_, deadline, setter) = history[event].command else {
                unreachable!()
            };
            if slowest <= deadline || history[setter].reply.is_none() {
                return true;
            }
            history[event].answered_at = time;
            total.expired += 1;
            false
        });
        let senders: Vec<usize> = (0..clients.len())
            .filter(|&c| {
                let client = &clients[c];
                !client.gone
                    && !client.queue.waits_for_replies()
                    && !(mix == Mix::Both && output.is_over(&client.queue, 0))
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
            let again = client.again.take();
            let event = again.unwrap_or_else(|| {
                let command = random_command_of(
                    (c, &mut client.watches),
                    &mut rng,
                    full_mix,
                    &mut next_value,
                    &names,
                    threads,
                    &mut limits,
                );
                client.sent.push(history.len());
                if command.deadline().is_some() {
                    limits_set.push(history.len());
                }
                let many = mix == Mix::Clock && rng.below(4) == 0;
                history.push(Event {
                    client: c,
                    command,
                    fill: if many { rng.below(FILL) } else { 0 },
                    now_ms: clocks[client.thread],
                    sent_at: time,
                    answered_at: u64::MAX,
                    reply: None,
                });
                history.len() - 1
            });
            let mut requests = history[event].command.requests(&names, history[event].fill);
            if again.is_some() {
                // Of a transaction only the `EXEC` was not taken.
                requests.drain(..requests.len() - 1);
            }
            for raw in requests {
                let Ok(Parsed::Request(parsed)) = parser.parse(&raw) else {
                    panic!("an incomplete request");
                };
                dispatchers[client.thread].dispatch(c as u32, &mut client.queue, parsed, &raw);
            }
            if client.queue.take_again() {
                client.again = Some(event);
            } else if history[event].command == Command::Bgsave && !saving {
                // A snapshot starts unless one is under way.
                saving = true;
                asked_at.push(time);
            }
            // What is answered after the ones before it says nothing about
            // when it was decided.
            if client.sent.len() == client.answered + 1 {
                let batches = (0..threads)
                    .filter(|&to| !dispatchers[client.thread].outgoing_mut(to).is_empty())
                    .map(|to| (to, handed[client.thread][to]))
                    .collect();
                watched.push(Watch {
                    event,
                    batches,
                    arrived_at: None,
                    age: dispatchers[client.thread].first_undecided(c as u32),
                    decided_at: time + 1,
                });
            }
            collect(&mut clients, c, &mut history, time + 1);
            // Now and then a client goes away with commands under way.
            if mix.is_rough() && rng.below(40) == 0 {
                clients[c].gone = true;
                clients[c].queue.abandon();
                dispatchers[clients[c].thread].unwatch_all(&mut clients[c].queue);
            }
        } else if let Some(&(from, to)) = full.get(choice - senders.len()) {
            let batch = std::mem::take(dispatchers[from].outgoing_mut(to));
            rings[from][to].push_back(batch);
            handed[from][to] += 1;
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
            processed[from][to] += 1;
            for watch in watched.iter_mut().filter(|one| one.arrived_at.is_none()) {
                let from = clients[history[watch.event].client].thread;
                let mut batches = watch.batches.iter();
                if batches.all(|&(to, nth)| processed[from][to] > nth) {
                    watch.arrived_at = Some(time);
                }
            }
            for c in 0..clients.len() {
                if clients[c].thread == to {
                    collect(&mut clients, c, &mut history, time + 1);
                }
            }
        }
        for watch in watched.iter_mut().filter(|one| one.age.is_some()) {
            let c = history[watch.event].client;
            if dispatchers[clients[c].thread].first_undecided(c as u32) != watch.age {
                (watch.age, watch.decided_at) = (None, time + 1);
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
                            fill: 0,
                            now_ms: START_MS,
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
    // The clients go, with the keys they still watch.
    for client in &mut clients {
        dispatchers[client.thread].unwatch_all(&mut client.queue);
    }
    for from in 0..threads {
        for to in (0..threads).filter(|&to| to != from) {
            let mut batch = std::mem::take(dispatchers[from].outgoing_mut(to));
            dispatchers[to].receive(from, &mut batch, |_, _| panic!("seed {seed}: a result"));
        }
    }
    for event in &history {
        if let Command::Exec(_, _, Some(_)) = event.command {
            total.unchanged += u64::from(matches!(event.reply, Some(Reply::Each(_))));
            total.changed += u64::from(event.reply == Some(Reply::NotDone));
        }
    }
    for (id, dispatcher) in dispatchers.iter().enumerate() {
        assert_eq!(
            dispatcher.store().inner.watched_keys(),
            0,
            "seed {seed}: thread {id} is left with watched keys"
        );
        assert!(
            dispatcher.ordered_idle(),
            "seed {seed}: thread {id} is left with a reservation, a held key, a waiting \
             command or bytes set aside"
        );
        assert_eq!(dispatcher.awaiting(), 0, "seed {seed}: thread {id}");
        add(&mut total.ordered, dispatcher.ordered_stats());
        total.hits += dispatcher.hot_stats().hits;
    }
    for (c, client) in clients.iter().enumerate() {
        assert_eq!(
            client.queue.pending_output(),
            0,
            "seed {seed}: client {c} is still charged for something"
        );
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
    if multi_key == MultiKey::Atomic {
        let of = |c: usize| (clients[c].thread, clients[c].depth);
        let most = most_overtaken(&history, &watched, &names, threads, clients.len(), of);
        for (watch, by, number, allowed) in most {
            assert!(
                number <= allowed,
                "seed {seed}: {number} commands of thread {by} overtook the command sent at \
                 {}, and its clients have at most {allowed} under way:\n{}",
                history[watch.event].sent_at,
                describe(&history)
            );
            total.overtaken = total.overtaken.max(number);
        }
    }
    if full_mix.has_watches() {
        return watch_by_shard(history, &names, threads);
    }
    history
}

/// Makes an event of its own of what each shard does for a `WATCH`. That is
/// what is promised: each enters its keys at a moment before the reply, and
/// not all do so at the same one. A client that does not wait for the reply
/// could tell, by a command on a key of one of them. What no transaction
/// that was answered looked at is left out.
fn watch_by_shard(history: Vec<Event>, names: &[Vec<u8>], threads: usize) -> Vec<Event> {
    let matters: Vec<bool> = (0..history.len())
        .map(|i| {
            let ends = history[i + 1..].iter().find(|other| {
                other.client == history[i].client
                    && other.command.is_about_watched_keys()
                    && !matches!(other.command, Command::Watch(..))
            });
            ends.is_some_and(|end| {
                matches!(end.command, Command::Exec(..))
                    && matches!(end.reply, Some(Reply::Each(_) | Reply::NotDone))
            })
        })
        .collect();
    let mut all = Vec::new();
    for (event, matters) in history.into_iter().zip(matters) {
        if matches!(event.command, Command::Watch(..)) && !matters {
            continue;
        }
        let Command::Watch(keys, client) = &event.command else {
            all.push(event);
            continue;
        };
        for shard in 0..threads {
            let keys = keys.iter().copied();
            let keys: Vec<usize> = keys
                .filter(|&key| shard_of(&names[key], threads) == shard)
                .collect();
            if !keys.is_empty() {
                all.push(Event {
                    command: Command::Watch(keys, *client),
                    reply: event.reply.clone(),
                    ..event
                });
            }
        }
    }
    all
}

/// For each of `watched` that is a command across shards and was carried
/// out, and each other thread: how many commands across shards of clients of that thread were
/// sent after it had arrived on all of its shards, conflict with it and were
/// carried out before it, and how many commands these clients can have under
/// way at a time. `of` is the thread of a client and how many commands it
/// pipelines.
fn most_overtaken<'w>(
    history: &[Event],
    watched: &'w [Watch],
    names: &[Vec<u8>],
    threads: usize,
    clients: usize,
    of: impl Fn(usize) -> (usize, usize),
) -> Vec<(&'w Watch, usize, usize, usize)> {
    let is_ordered = |event: &Event| {
        let keys = event.command.keys();
        event.client < clients
            && !matches!(event.command, Command::Watch(..))
            && event.reply != Some(Reply::NotDone)
            && keys
                .iter()
                .any(|&key| shard_of(&names[key], threads) != shard_of(&names[keys[0]], threads))
    };
    let mut found = Vec::new();
    for watch in watched {
        let one = &history[watch.event];
        let Some(arrived_at) = watch
            .arrived_at
            .filter(|_| one.reply.is_some() && !one.is_refused() && is_ordered(one))
        else {
            continue;
        };
        for thread in (0..threads).filter(|&thread| thread != of(one.client).0) {
            let number = history
                .iter()
                .filter(|other| {
                    is_ordered(other)
                        && of(other.client).0 == thread
                        && other.sent_at > arrived_at
                        && other.answered_at < watch.decided_at
                        && !other.is_refused()
                        && one.command.conflicts_with(&other.command)
                })
                .count();
            let allowed = (0..clients)
                .map(&of)
                .filter(|client| client.0 == thread)
                .map(|client| client.1)
                .sum();
            found.push((watch, thread, number, allowed));
        }
    }
    found
}

/// `true` if the commands can be put in one order that explains every
/// reply; see the head of the file.
fn explained(history: &[Event]) -> bool {
    assert!(history.len() <= 128);
    // The end of a time limit comes after the command that set it.
    let set_by = |i: usize| match history[i].command {
        Command::Expired(_, _, setter) => 1u128 << setter,
        _ => 0,
    };
    // A command that was never answered (its client went away) took
    // effect at some point after it was sent, or not at all.
    let all = (0..history.len())
        .filter(|&i| history[i].reply.is_some())
        .fold(0u128, |mask, i| mask | 1 << i);
    // The commands of each client before each command that name one of
    // its keys. One that was refused for want of memory has no place among
    // them: it may be refused at once while those before it still wait for
    // their turn. A transaction that fails because a watched key has changed
    // has one.
    // The parts of a `WATCH` have no order, those of two neither.
    let in_order = |one: &Command, other: &Command| {
        let both = [one, other];
        both.iter().all(|command| command.is_about_watched_keys())
            && !both.iter().all(|it| matches!(it, Command::Watch(..)))
    };
    let earlier: Vec<u128> = (0..history.len())
        .map(|i| {
            (0..i)
                .filter(|&j| {
                    history[j].client == history[i].client
                        && history[j].reply.is_some()
                        && (history[j].command.shares_a_key(&history[i].command)
                            && !history[j].is_refused()
                            || in_order(&history[j].command, &history[i].command))
                })
                .fold(set_by(i), |mask, j| mask | 1 << j)
        })
        .collect();
    // A watched key has changed and the next transaction of the client was
    // carried out: what follows need not be looked at.
    let hopeless = |state: &State, done: u128| {
        (0..CLIENTS).any(|client| {
            state.changed[client]
                && (0..history.len())
                    .filter(|&i| done >> i & 1 == 0 && history[i].client == client)
                    .find(|&i| {
                        let command = &history[i].command;
                        command.is_about_watched_keys() && !matches!(command, Command::Watch(..))
                    })
                    .is_some_and(|i| matches!(history[i].reply, Some(Reply::Each(_))))
        })
    };
    let mut dead: HashSet<(u128, State)> = HashSet::new();
    // The commands placed so far, and the state after each.
    let mut stack: Vec<(usize, State, bool)> = Vec::new();
    let mut done = 0u128;
    let mut state = State::default();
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
                    let (command, reply) = (&history[i].command, &history[i].reply);
                    reply
                        .as_ref()
                        .is_some_and(|reply| command.never_changes(reply))
                        && can_be_next(i)
                        && after(&history[i], &state) == Some(state)
                })
            })
            .flatten();
        let candidate = changes_nothing.or_else(|| {
            (next..history.len()).find(|&i| {
                can_be_next(i)
                    && after(&history[i], &state).is_some_and(|after| {
                        let done = done | 1 << i;
                        !dead.contains(&(done, after)) && !hopeless(&after, done)
                    })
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
        Some(reply) => event.command.explains(state, reply, event.now_ms),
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

fn check(mix: Mix, first: u64) -> Did {
    let mut total = Did::default();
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
    // Shown with `--nocapture`.
    eprintln!("{mix:?}: {total:?}");
    total
}

/// `true` if only one seed is run, which need not show every case.
fn is_replay() -> bool {
    std::env::var_os("SHARDCOREDB_ORDERING_SEED").is_some()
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
    let mut total = Did::default();
    let found = (0..200).find(|&seed| {
        let history = run_as(seed, Mix::Plain, MultiKey::Split, &mut total);
        !explained(&history)
    });
    assert!(
        found.is_some(),
        "200 interleavings of split commands all have a sequential execution"
    );
    assert_eq!(total, Did::default(), "nothing is ordered");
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
    let did = check(Mix::Rough, 3_000_000).ordered;
    if is_replay() {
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

#[test]
fn copies_lost_clients_and_a_full_shard_at_once_leave_one_order_and_nothing_behind() {
    let did = check(Mix::Both, 4_000_000);
    if is_replay() {
        return;
    }
    assert!(did.hits > 0, "no copy was read: {did:?}");
    let did = did.ordered;
    assert!(did.refused > 0 && did.gave_way > 0, "{did:?}");
    assert!(did.snapshots_postponed > 0, "no snapshot waited: {did:?}");
}

#[test]
fn time_limits_many_keys_and_every_write_of_one_key_are_explained() {
    let did = check(Mix::Clock, 5_000_000);
    if is_replay() {
        return;
    }
    assert!(did.expired > 0, "no time limit ran out: {did:?}");
    let did = did.ordered;
    assert!(did.waited > 0 && did.inherited > 0, "{did:?}");
    assert!(did.counts_postponed > 0, "no count waited: {did:?}");
}

/// Threads 0 and 3 write the same two keys, of threads 1 and 2, with one
/// client and with four. However many commands one of the two has
/// coordinated before, a command is overtaken by what the other has under
/// way and no more.
#[test]
fn a_command_is_not_overtaken_by_more_than_is_under_way() {
    let key_on = |shard| {
        (0..)
            .map(|n| format!("key:{n}").into_bytes())
            .find(|name| shard_of(name, 4) == shard)
            .unwrap()
    };
    let raw = request(&[b"MSET", &key_on(1), b"1", &key_on(2), b"1"]);
    let state = Arc::new(ServerState::new(0, false, None));
    for (before, ahead) in [(0, 0), (10, 0), (1000, 0), (20_000, 0), (20_000, 3)] {
        let mut d: Vec<Dispatcher<Watched>> = (0..4)
            .map(|id| {
                let store = Watched {
                    inner: Engine::new(),
                    capacity: usize::MAX,
                    names: Vec::new(),
                    images: Vec::new(),
                };
                Dispatcher::with_state(id, 4, store, Arc::clone(&state))
            })
            .collect();
        give_out_ages(&mut d, ahead, [1, 2], before);
        // Client 0 is on thread 0, the others on thread 3.
        let mut queues: Vec<ReplyQueue> = (0..5).map(|_| ReplyQueue::new()).collect();
        let mut parser = Parser::new();
        let mut send = |d: &mut [Dispatcher<Watched>], queue: &mut ReplyQueue, client: usize| {
            let Ok(Parsed::Request(parsed)) = parser.parse(&raw) else {
                panic!("an incomplete request");
            };
            let thread = if client == 0 { 0 } else { 3 };
            d[thread].dispatch(client as u32, queue, parsed, &raw);
        };
        // Every batch that is there at the start of a round is handed over.
        let round = |d: &mut [Dispatcher<Watched>], queues: &mut [ReplyQueue]| {
            let mut batches = Vec::new();
            for (from, thread) in d.iter_mut().enumerate() {
                for to in (0..4).filter(|&to| to != from) {
                    batches.push((from, to, std::mem::take(thread.outgoing_mut(to))));
                }
            }
            for (from, to, mut batch) in batches {
                d[to].receive(from, &mut batch, |ticket, body| {
                    queues[ticket.conn as usize].complete(ticket.slot, body);
                });
            }
        };
        for (client, queue) in queues.iter_mut().enumerate().skip(1) {
            send(&mut d, queue, client);
        }
        round(&mut d, &mut queues);
        for _ in 0..20 {
            send(&mut d, &mut queues[0], 0);
            let mut overtaken = 0;
            while queues[0].ready_mut().is_empty() {
                round(&mut d, &mut queues);
                for (client, queue) in queues.iter_mut().enumerate().skip(1) {
                    if !queue.ready_mut().is_empty() {
                        queue.ready_mut().clear();
                        overtaken += 1;
                        send(&mut d, queue, client);
                    }
                }
                // Four that were there before it, and four under way.
                assert!(
                    overtaken <= 8,
                    "thread {ahead} has coordinated {before} commands before, and {overtaken} \
                     commands are answered before one of thread 0"
                );
            }
            queues[0].ready_mut().clear();
        }
    }
}

/// Thread 0, far behind with its ages, sends one command after another that
/// its own full shard refuses at once. Each of them is older than that of
/// thread 3 and is reserved and withdrawn on shard 1 in one batch, so shard
/// 1 never accepts any; the command of thread 3 is not made to give way for
/// ever all the same.
#[test]
fn refused_commands_do_not_keep_a_younger_one_waiting() {
    let key_on = |shard| {
        (0..)
            .map(|n| format!("key:{n}").into_bytes())
            .find(|name| shard_of(name, 4) == shard)
            .unwrap()
    };
    let state = Arc::new(ServerState::new(0, false, None));
    let mut d: Vec<Dispatcher<Watched>> = (0..4)
        .map(|id| {
            let store = Watched {
                inner: Engine::new(),
                capacity: if id == 0 { 0 } else { usize::MAX },
                names: Vec::new(),
                images: Vec::new(),
            };
            Dispatcher::with_state(id, 4, store, Arc::clone(&state))
        })
        .collect();
    give_out_ages(&mut d, 3, [1, 2], 5000);
    let refused = request(&[b"MSET", &key_on(0), b"1", &key_on(1), b"1"]);
    let wanted = request(&[b"MSET", &key_on(1), b"2", &key_on(2), b"2"]);
    let mut queues = [ReplyQueue::new(), ReplyQueue::new()];
    let mut parser = Parser::new();
    let mut send = |d: &mut Dispatcher<Watched>, queue: &mut ReplyQueue, conn, raw: &[u8]| {
        let Ok(Parsed::Request(parsed)) = parser.parse(raw) else {
            panic!("an incomplete request");
        };
        d.dispatch(conn, queue, parsed, raw);
    };
    send(&mut d[3], &mut queues[1], 1, &wanted);
    let mut rounds = 0;
    while queues[1].ready_mut().is_empty() {
        rounds += 1;
        assert!(rounds < 20, "the command of thread 3 is not decided");
        // What was there when the round began is handed over, that of
        // thread 3 first.
        send(&mut d[0], &mut queues[0], 0, &refused);
        assert!(queues[0].ready_mut().starts_with(b"-OOM "));
        queues[0].ready_mut().clear();
        let mut batches = Vec::new();
        for (from, thread) in d.iter_mut().enumerate().rev() {
            for to in (0..4).filter(|&to| to != from) {
                batches.push((from, to, std::mem::take(thread.outgoing_mut(to))));
            }
        }
        // The answers of shard 1, with the request to give way, arrive
        // before that of shard 2.
        batches.sort_by_key(|&(from, _, _)| (from != 3, from));
        for (from, to, mut batch) in batches {
            d[to].receive(from, &mut batch, |ticket, body| {
                queues[ticket.conn as usize].complete(ticket.slot, body);
            });
        }
    }
    assert_eq!(*queues[1].ready_mut(), b"+OK\r\n");
}

#[test]
fn transactions_are_explained_by_a_sequential_execution() {
    check(Mix::Transactions, 6_000_000);
}

#[test]
fn transactions_are_explained_with_copies_of_hot_keys() {
    check(Mix::HotTransactions, 7_000_000);
}

#[test]
fn transactions_are_carried_out_whole_or_not_at_all_when_things_go_wrong() {
    let did = check(Mix::RoughTransactions, 8_000_000);
    if is_replay() {
        return;
    }
    assert!(
        did.ordered.refused > 0,
        "no reservation was refused: {did:?}"
    );
}

#[test]
fn watched_keys_are_explained_by_a_sequential_execution() {
    let did = check(Mix::Watches, 9_000_000);
    if !is_replay() {
        assert!(did.changed > 1000 && did.unchanged > 1000, "{did:?}");
    }
}

#[test]
fn watched_keys_are_explained_with_copies_of_hot_keys() {
    let did = check(Mix::HotWatches, 10_000_000);
    if !is_replay() {
        assert!(did.changed > 1000 && did.unchanged > 1000, "{did:?}");
        assert!(did.hits > 0, "no copy was read: {did:?}");
    }
}

#[test]
fn watched_keys_are_explained_and_given_up_when_things_go_wrong() {
    let did = check(Mix::RoughWatches, 11_000_000);
    if !is_replay() {
        assert!(did.changed > 500 && did.unchanged > 500, "{did:?}");
        assert!(did.ordered.refused > 0, "{did:?}");
    }
}

/// The check itself: it accepts what one thread would have replied and
/// refuses a reply that mixes two writes.
#[test]
fn the_check_tells_a_mixed_reply_from_a_whole_one() {
    let event = |client, command, sent_at, answered_at, reply| Event {
        client,
        command,
        fill: 0,
        now_ms: START_MS,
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
    // A time limit that has run out on every thread: the key is gone for
    // whatever is sent later, and may be for what is sent before.
    let expired = |reply| {
        [
            event(0, Command::SetUntil(0, 1, 50), 0, 2, Reply::Ok),
            event(2000, Command::Expired(0, 50, 0), 10, 20, Reply::Ok),
            event(1, Command::Get(0), 22, 24, Reply::Value(reply)),
        ]
    };
    assert!(explained(&expired(None)));
    assert!(!explained(&expired(Some(1))));
    // A command on several keys that was sent before may still return the
    // value, next to one that was written after the key was gone.
    let late = |now_ms, value| {
        let mut events = vec![
            event(0, Command::SetUntil(0, 1, 50), 0, 2, Reply::Ok),
            event(2000, Command::Expired(0, 50, 0), 10, 20, Reply::Ok),
            event(1, Command::Set(1, 2), 22, 24, Reply::Ok),
        ];
        let values = Reply::Values(vec![Some(value), Some(2)]);
        events.push(event(2, Command::Mget(vec![0, 1]), 8, 26, values));
        events[3].now_ms = now_ms;
        explained(&events)
    };
    assert!(late(50, 1) && !late(51, 1) && !late(50, 3));

    // A transaction that sees one of two keys written together.
    let seen = |values: [Option<u32>; 2]| {
        let sets = vec![Command::Set(0, 1), Command::Set(1, 1)];
        let gets = vec![Command::Get(0), Command::Get(1)];
        let done = Reply::Each(vec![Reply::Ok, Reply::Ok]);
        let values = Reply::Each(values.map(Reply::Value).to_vec());
        explained(&[
            event(0, Command::Exec(sets, vec![0, 1], None), 0, 10, done),
            event(1, Command::Exec(gets, vec![0, 1], None), 0, 10, values),
        ])
    };
    assert!(seen([None, None]) && seen([Some(1), Some(1)]));
    assert!(!seen([Some(1), None]) && !seen([None, Some(1)]));
    // One that stores a key and removes it again changes nothing if it is
    // first here, and has to come second.
    let removes = vec![Command::Set(0, 2), Command::Del(vec![0])];
    let replies = Reply::Each(vec![Reply::Ok, Reply::Integer(1)]);
    assert!(explained(&[
        event(0, Command::Set(0, 1), 0, 10, Reply::Ok),
        event(1, Command::Exec(removes, vec![0], None), 0, 10, replies),
        event(2, Command::Get(0), 12, 14, Reply::Value(None)),
    ]));

    // Client 1 watches key 0 and reads key 1 in a transaction, while client
    // 0 sends `between`.
    let watched = |between: Command, sent_at, answered_at, reply| {
        let gets = vec![Command::Get(1)];
        explained(&[
            event(1, Command::Watch(vec![0], 1), 10, 12, Reply::Ok),
            event(0, between, sent_at, answered_at, Reply::Ok),
            event(1, Command::Exec(gets, vec![0, 1], Some(1)), 30, 32, reply),
        ])
    };
    let done = || Reply::Each(vec![Reply::Value(None)]);
    let set = || Command::Set(0, 1);
    // Before, after, in between, and at the same time as either.
    assert!(watched(set(), 0, 2, done()) && !watched(set(), 0, 2, Reply::NotDone));
    assert!(watched(set(), 40, 42, done()) && !watched(set(), 40, 42, Reply::NotDone));
    assert!(!watched(set(), 14, 16, done()) && watched(set(), 14, 16, Reply::NotDone));
    for (sent_at, answered_at) in [(8, 20), (20, 31)] {
        assert!(watched(set(), sent_at, answered_at, done()));
        assert!(watched(set(), sent_at, answered_at, Reply::NotDone));
    }
    // Another key does not matter, and neither does a key after `UNWATCH`.
    assert!(watched(Command::Set(2, 1), 14, 16, done()));
    assert!(!watched(Command::Set(2, 1), 14, 16, Reply::NotDone));
    let unwatched = |reply| {
        explained(&[
            event(1, Command::Watch(vec![0], 1), 10, 30, Reply::Ok),
            event(0, Command::Set(0, 1), 32, 34, Reply::Ok),
            event(1, Command::Unwatch(1), 36, 50, Reply::Ok),
            event(
                1,
                Command::Exec(Vec::new(), Vec::new(), Some(1)),
                37,
                50,
                reply,
            ),
        ])
    };
    assert!(unwatched(Reply::Each(Vec::new())) && !unwatched(Reply::NotDone));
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
