//! `MULTI`, `EXEC`, `DISCARD`, `WATCH` and `UNWATCH`.
//!
//! Between `MULTI` and `EXEC` the commands of a connection are checked and
//! queued ([`Dispatcher::queue_command`]); no shard knows of them. `EXEC`
//! ([`Dispatcher::exec`]) gives each to the shard of its key. What falls to
//! a shard is its [`Share`]: a list of commands, or parts of commands on
//! several keys, in the order of the queue, which the shard carries out
//! without a break and answers with one message
//! ([`Body::Share`](crate::replies::Body::Share)).
//!
//! - All keys on one shard: the share is one plain operation
//!   ([`Step::Share`]), which waits for a held key like any other.
//! - Keys on several shards: the shares are the parts of one ordered command
//!   ([`What::Share`]); see the sibling module `ordered`. It is decided when
//!   every shard holds the keys of its share, and only then do the shards
//!   carry the shares out, all by the time at which it was decided. The
//!   client is answered when their results are in, since what a command
//!   answers depends on those before it.
//!
//! `DBSIZE`, `INFO` and `BGSAVE` look at every shard and name no key. They
//! are carried out after the shares, as if they had been sent right behind
//! the transaction ([`After`]).
//!
//! `WATCH` ([`Dispatcher::watch`]) has every shard enter its keys in a table
//! and answer with a number for each, which is another one after every
//! change. The connection keeps them ([`Watching`]), and `EXEC` sends them
//! along as entries of the shares ([`What::Watched`]), held like keys that
//! are read. A shard compares them before it carries its share out or
//! accepts it, and answers with a null array if one is not the same. Of an
//! accepted share it says when the first of its watched keys expires, since
//! that is a change too and can come before the decision.

use std::collections::{HashMap, HashSet};

use shardcoredb_resp::{Parsed, Parser, Request, encode};

use super::ordered::{Look, Part, RESERVE_HEAD, Step, Undecided, What, keys_of, parse_whole};
use super::{
    CROSS_SHARD, Dispatcher, KeyList, Multi, NO_MEMBERS, OpKind, Outcome, Reply, SAVE_STARTED,
    ServerCommand, ServerStore, Ticket, key_hash, shard_of, shard_of_hashed,
};
use crate::collections::CollectionCommand;
use crate::command::{self, Command, Engine, Routing};
use crate::hot::{ByHash, Held, HeldBody, HotKeys};
use crate::info::StatsReply;
use crate::replies::{Elements, ReplyQueue, ResultKind, Results};
use crate::transaction::{MAX_BYTES, MAX_ENTRIES, Queued, Watching, push_number};

const NESTED: &str = "ERR MULTI calls can not be nested";
const NOT_INSIDE: &str = "ERR Command not allowed inside a transaction";
const WATCH_INSIDE: &str = "ERR WATCH inside MULTI is not allowed";
const SPOILED: &str = "EXECABORT Transaction discarded because of previous errors.";
const EXEC_ARITY: &str = "EXECABORT Transaction discarded because of: wrong number of arguments \
     for 'exec' command";
const OUT_OF_MEMORY: &str = "EXECABORT Transaction discarded because of: OOM command not allowed \
     when used memory > 'maxmemory'.";

/// To every command in a transaction on a replicated server, and to its
/// `EXEC`.
#[cfg(feature = "replication")]
const REPLICATED: &str = "ERR transactions are not available with --peers, nothing was done";
#[cfg(feature = "replication")]
const REPLICATED_EXEC: &str = "EXECABORT Transaction discarded because of: transactions are not \
     available with --peers, nothing was done";

/// The reply to an `EXEC` for which a shard has not got the memory.
pub(super) fn out_of_memory(out: &mut Vec<u8>) {
    encode::error(out, OUT_OF_MEMORY);
}

/// The commands that open and end a transaction, and those on watched keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Control {
    Multi,
    Exec,
    Discard,
    Watch,
    Unwatch,
}

impl Control {
    pub(super) fn parse(name: &[u8]) -> Option<Self> {
        let is = |command: &str| name.eq_ignore_ascii_case(command.as_bytes());
        Some(if is("MULTI") {
            Self::Multi
        } else if is("EXEC") {
            Self::Exec
        } else if is("DISCARD") {
            Self::Discard
        } else if is("WATCH") {
            Self::Watch
        } else if is("UNWATCH") {
            Self::Unwatch
        } else {
            return None;
        })
    }

    fn name(self) -> &'static str {
        match self {
            Self::Multi => "multi",
            Self::Exec => "exec",
            Self::Discard => "discard",
            Self::Watch => "watch",
            Self::Unwatch => "unwatch",
        }
    }

    /// `true` if it can have `args` arguments, its name included.
    fn arity_ok(self, args: usize) -> bool {
        match self {
            Self::Watch => args > 1,
            _ => args == 1,
        }
    }
}

/// What a shard carries out of a transaction: entries one after another,
/// each the slot of its command in the reply queue of the transaction
/// (4 bytes), its [`What`] (1 byte), the length of its bytes (4 bytes) and
/// the bytes: the request for [`What::Whole`], the number (8 bytes) and the
/// key for [`What::Watched`], else a [`KeyList`] of the keys that the shard
/// owns. The watched keys come first. Numbers are little-endian.
#[derive(Debug, Clone, Copy)]
pub(super) struct Share<'a> {
    rest: &'a [u8],
}

impl<'a> Share<'a> {
    pub(super) fn new(bytes: &'a [u8]) -> Self {
        Self { rest: bytes }
    }

    /// Starts an entry; the caller appends its bytes to `out` and then
    /// calls [`end`](Self::end) with the value returned here.
    fn begin(out: &mut Vec<u8>, slot: u32, what: What) -> usize {
        out.extend_from_slice(&slot.to_le_bytes());
        out.push(what as u8);
        out.extend_from_slice(&[0; 4]);
        out.len()
    }

    fn end(out: &mut [u8], start: usize) {
        let len = u32::try_from(out.len() - start).expect("an entry of 4 GiB or more");
        out[start - 4..start].copy_from_slice(&len.to_le_bytes());
    }

    /// Every key the share names, as often as it does, and whether it is
    /// written.
    pub(super) fn keys(self) -> Vec<(&'a [u8], bool)> {
        let mut all = Vec::new();
        for (_, what, bytes) in self {
            match what {
                What::Whole => {
                    if let Some((command, keys)) = parse_whole(bytes) {
                        let write = !command.is_read();
                        all.extend(keys.into_iter().map(|key| (key, write)));
                    }
                }
                What::Watched => all.push((bytes.get(8..).unwrap_or_default(), false)),
                what => {
                    let multi = what.list();
                    let write = matches!(multi, Multi::Del | Multi::Mset);
                    all.extend(KeyList::keys(multi, bytes).map(|key| (key, write)));
                }
            }
        }
        all
    }

    /// The watched keys and their numbers.
    pub(super) fn watched(self) -> impl Iterator<Item = (&'a [u8], u64)> {
        self.take_while(|entry| entry.1 == What::Watched)
            .filter_map(|(_, _, bytes)| {
                let (number, key) = bytes.split_first_chunk::<8>()?;
                Some((key, u64::from_le_bytes(*number)))
            })
    }

    /// For how many outstanding results of its slot the share stands.
    fn results(self) -> u32 {
        // That the watched keys have been compared is one, for all of them.
        let compared = u32::from(self.watched().next().is_some());
        let commands = self.map(|(_, what, bytes)| match what {
            What::Whole => 1,
            What::Watched => 0,
            what => KeyList::keys(what.list(), bytes).count() as u32,
        });
        compared + commands.sum::<u32>()
    }
}

impl<'a> Iterator for Share<'a> {
    type Item = (u32, What, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        let (head, rest) = self.rest.split_first_chunk::<9>()?;
        let slot = u32::from_le_bytes([head[0], head[1], head[2], head[3]]);
        let len = u32::from_le_bytes([head[5], head[6], head[7], head[8]]) as usize;
        debug_assert!(len <= rest.len(), "an entry runs past its share");
        let (bytes, rest) = rest.split_at(len.min(rest.len()));
        self.rest = rest;
        Some((slot, What::from_byte(head[4]), bytes))
    }
}

/// The commands of a transaction that are carried out after its shares.
#[derive(Debug, Default)]
pub(super) struct After {
    /// The figures of every shard are wanted, for `DBSIZE` or `INFO`.
    stats: bool,
    /// The slots of its `BGSAVE` commands.
    saves: Vec<u32>,
}

/// What the commands of a share store in the hashes, as pairs of field and
/// value, in the sets, as members, or in the lists, as elements with the end
/// they are added at, or in the sorted sets, as members with their scores.
struct Stored<'a, T>(HashMap<&'a [u8], (Vec<T>, usize)>);

impl<'a, T> Stored<'a, T> {
    /// Counts a command that stores `elements` under `key`, if there are
    /// any.
    fn add(&mut self, key: &'a [u8], elements: impl Iterator<Item = T>) -> bool {
        let mut elements = elements.peekable();
        if elements.peek().is_none() {
            return false;
        }
        let (all, commands) = self.0.entry(key).or_default();
        all.extend(elements);
        *commands += 1;
        true
    }

    /// How many of the commands were counted for `key`.
    fn commands(&self, key: &[u8]) -> usize {
        self.0.get(key).map_or(0, |stored| stored.1)
    }
}

/// The shares of a transaction while `EXEC` puts them together.
struct Shares {
    /// For each shard its index in `parts`, if it has one.
    of_shard: Vec<Option<usize>>,
    parts: Vec<Part>,
    /// The [`key_hash`] of every key.
    hashes: Vec<u64>,
}

impl Shares {
    fn new(shards: usize) -> Self {
        Self {
            of_shard: vec![None; shards],
            parts: Vec::new(),
            hashes: Vec::new(),
        }
    }

    fn part(&mut self, shard: usize) -> &mut Vec<u8> {
        let index = *self.of_shard[shard].get_or_insert_with(|| {
            self.parts.push(Part::new(shard, What::Share));
            self.parts.len() - 1
        });
        &mut self.parts[index].message
    }

    /// Adds a watched key. Before all commands.
    fn watched(&mut self, shard: usize, key: &[u8], number: u64) {
        self.hashes.push(key_hash(key));
        let message = self.part(shard);
        let start = Share::begin(message, Results::NO_SLOT, What::Watched);
        message.extend_from_slice(&number.to_le_bytes());
        message.extend_from_slice(key);
        Share::end(message, start);
    }

    /// Adds a command on keys of one shard.
    fn whole(&mut self, slot: u32, command: Command, request: Request<'_, '_>, raw: &[u8]) {
        let routing = command.routing(request.len());
        let mut owner = None;
        for key in keys_of(command, routing, &request) {
            let hash = key_hash(key);
            self.hashes.push(hash);
            owner.get_or_insert_with(|| shard_of_hashed(key, hash, self.of_shard.len()));
        }
        let message = self.part(owner.unwrap_or_default());
        let start = Share::begin(message, slot, What::Whole);
        message.extend_from_slice(raw);
        Share::end(message, start);
    }

    /// Adds a command on several keys, split by shard.
    fn split(&mut self, slot: u32, multi: Multi, request: Request<'_, '_>) {
        // Where the entry of each shard begins. Every shard has a message of
        // its own, so the entries can all be open at the same time.
        let mut open: Vec<(usize, usize)> = Vec::new();
        let mut position = 0u32;
        let mut args = request.args().skip(1);
        while let Some(key) = args.next() {
            let hash = key_hash(key);
            self.hashes.push(hash);
            let shard = shard_of_hashed(key, hash, self.of_shard.len());
            let message = self.part(shard);
            if !open.iter().any(|entry| entry.0 == shard) {
                open.push((shard, Share::begin(message, slot, What::of(multi))));
            }
            if multi == Multi::Mget {
                message.extend_from_slice(&position.to_le_bytes());
            }
            KeyList::push(message, key);
            if multi == Multi::Mset {
                KeyList::push(message, args.next().unwrap_or_default());
            }
            position += 1;
        }
        for (shard, start) in open {
            Share::end(self.part(shard), start);
        }
    }
}

impl<S: ServerStore> Dispatcher<S> {
    /// One of the commands of this module on a connection that is not in a
    /// transaction.
    pub(super) fn control(
        &mut self,
        control: Control,
        conn: u32,
        queue: &mut ReplyQueue,
        request: Request<'_, '_>,
    ) {
        if !control.arity_ok(request.len()) {
            // As in Redis, where the number of its arguments is looked at
            // before there has to be a `MULTI`.
            if control == Control::Exec {
                self.unwatch_all(queue);
                return encode::error(queue.local(), EXEC_ARITY);
            }
            return command::wrong_arity(queue.local(), control.name());
        }
        match control {
            Control::Multi => {
                let queued = Queued::after(queue.watching().as_deref());
                *queue.queued() = Some(Box::new(queued));
                encode::simple_string(queue.local(), "OK");
            }
            Control::Watch => self.watch(conn, queue, request),
            Control::Unwatch => {
                self.unwatch_all(queue);
                encode::simple_string(queue.local(), "OK");
            }
            Control::Exec => encode::error(queue.local(), "ERR EXEC without MULTI"),
            Control::Discard => encode::error(queue.local(), "ERR DISCARD without MULTI"),
        }
    }

    /// [`dispatch_replicated`](Self::dispatch_replicated), with transactions
    /// refused. A transaction would have to be one entry in the log of its
    /// shard, and across shards an agreement between replication groups,
    /// and there is neither.
    ///
    /// `MULTI` itself is answered `+OK`, and what follows is refused up to
    /// the `EXEC` or `DISCARD`: a client that sends all of it in one go would
    /// otherwise have its commands carried out one by one. Nothing of it
    /// reaches a log, and the replies take their places behind those to the
    /// commands before.
    #[cfg(feature = "replication")]
    pub fn dispatch_on_node(
        &mut self,
        conn: u32,
        queue: &mut ReplyQueue,
        request: Request<'_, '_>,
        raw: &[u8],
    ) {
        let control = request.name().and_then(Control::parse);
        if queue.queued().is_none() {
            return match control {
                Some(Control::Watch) if request.len() > 1 => {
                    encode::error(queue.local(), REPLICATED);
                }
                Some(control) => self.control(control, conn, queue, request),
                None => self.dispatch_replicated(conn, queue, request, raw),
            };
        }
        match (control, request.len() == 1) {
            (Some(Control::Exec), alone) => {
                *queue.queued() = None;
                let error = if alone { REPLICATED_EXEC } else { EXEC_ARITY };
                encode::error(queue.local(), error);
            }
            (Some(Control::Discard), true) => {
                *queue.queued() = None;
                encode::simple_string(queue.local(), "OK");
            }
            _ => encode::error(queue.local(), REPLICATED),
        }
    }

    /// A request `name` of a connection that is in a transaction: queues it
    /// or refuses it, or ends the transaction. A command that is refused
    /// makes `EXEC` refuse the transaction as a whole.
    pub(super) fn queue_command(
        &mut self,
        conn: u32,
        queue: &mut ReplyQueue,
        name: &[u8],
        request: Request<'_, '_>,
        raw: &[u8],
    ) {
        match Control::parse(name) {
            Some(Control::Exec) if request.len() == 1 => return self.exec(conn, queue),
            Some(Control::Exec) => {
                *queue.queued() = None;
                self.unwatch_all(queue);
                return encode::error(queue.local(), EXEC_ARITY);
            }
            Some(control) if !control.arity_ok(request.len()) => {
                command::wrong_arity(queue.local(), control.name());
                return Self::spoil(queue);
            }
            Some(Control::Discard) => {
                *queue.queued() = None;
                self.unwatch_all(queue);
                return encode::simple_string(queue.local(), "OK");
            }
            // The transaction goes on.
            Some(Control::Multi) => return encode::error(queue.local(), NESTED),
            Some(Control::Watch) => return encode::error(queue.local(), WATCH_INSIDE),
            // Queued: `EXEC` looks at the watched keys all the same.
            Some(Control::Unwatch) | None => {}
        }
        let Some(mut queued) = queue.queued().take() else {
            return;
        };
        match self.check(&mut queued, name, request) {
            Err(refuse) => {
                refuse(self, request, queue.local());
                queued.spoil();
            }
            Ok(entries) if queued.push(raw, entries) => {
                encode::simple_string(queue.local(), "QUEUED");
            }
            Ok(_) => {
                let error = format!(
                    "ERR transaction too large: it can hold {MAX_ENTRIES} commands, each key of \
                     a command on several keys and each watched key counting as one, and \
                     {MAX_BYTES} bytes"
                );
                encode::error(queue.local(), &error);
                queued.spoil();
            }
        }
        *queue.queued() = Some(queued);
    }

    fn spoil(queue: &mut ReplyQueue) {
        if let Some(queued) = queue.queued() {
            queued.spoil();
        }
    }

    /// What is checked when a command is queued: that it exists and has a
    /// number of arguments it can have, and that it can be part of a
    /// transaction at all. Returns for how many entries it counts, or what
    /// writes the error.
    #[allow(clippy::type_complexity)]
    fn check(
        &self,
        queued: &mut Queued,
        name: &[u8],
        request: Request<'_, '_>,
    ) -> Result<usize, fn(&mut Self, Request<'_, '_>, &mut Vec<u8>)> {
        let args = request.len();
        let Some(command) = Command::parse(name) else {
            if Control::parse(name) == Some(Control::Unwatch) {
                return Ok(1);
            }
            return match ServerCommand::parse(name) {
                // These answer with the error themselves.
                Some(ServerCommand::Dbsize) if args != 1 => {
                    Err(|_, _, out| command::wrong_arity(out, "dbsize"))
                }
                Some(ServerCommand::Lastsave) if args != 1 => {
                    Err(|_, _, out| command::wrong_arity(out, "lastsave"))
                }
                Some(ServerCommand::Save) if args != 1 => {
                    Err(|_, _, out| command::wrong_arity(out, "save"))
                }
                Some(ServerCommand::Debug) if args < 2 => {
                    Err(|_, _, out| command::wrong_arity(out, "debug"))
                }
                Some(ServerCommand::Save) => Err(|_, _, out| encode::error(out, NOT_INSIDE)),
                Some(ServerCommand::Dbsize | ServerCommand::Info | ServerCommand::Bgsave) => {
                    queued.looks = true;
                    Ok(1)
                }
                Some(ServerCommand::Debug | ServerCommand::Lastsave | ServerCommand::Member) => {
                    Ok(1)
                }
                // Not a command: the engine says so.
                None => Err(|this, request, out| this.engine.execute(request, out)),
            };
        };
        // As in Redis, which knows only the least number of arguments of
        // these here: that a value is missing, or a `PING` has too much,
        // shows when they are carried out, and the others are.
        let enough = match command {
            Command::Mset | Command::Msetnx => args >= 3,
            Command::Collection(CollectionCommand::Hset) => args >= 4,
            Command::Collection(CollectionCommand::Lpop | CollectionCommand::Rpop) => args >= 2,
            Command::Collection(CollectionCommand::Zrank) => args >= 3,
            Command::Ping => true,
            command => command.arity_ok(args),
        };
        if !enough {
            return Err(|_, request, out| {
                let command = request.name().and_then(Command::parse);
                command::wrong_arity(out, command.map_or("", Command::name));
            });
        }
        let mut keys = keys_of(command, command.routing(args), &request);
        let Some(first) = keys.next() else {
            return Ok(1);
        };
        let shard = shard_of(first, self.shards);
        let (mut entries, mut one_shard) = (1, true);
        for key in keys {
            entries += 1;
            one_shard &= shard_of(key, self.shards) == shard;
        }
        // Without an order across shards a transaction has to be on one.
        // With it, `MSETNX` is the one command that cannot be split: what a
        // shard does of it depends on the keys of the others.
        let fits = if self.atomic {
            one_shard || command != Command::Msetnx
        } else {
            one_shard && *queued.shard.get_or_insert(shard) == shard
        };
        if !fits {
            return Err(|_, _, out| encode::error(out, CROSS_SHARD));
        }
        queued.writes |= !command.is_read();
        Ok(entries)
    }

    /// `EXEC`: carries the queued commands out as one step.
    fn exec(&mut self, conn: u32, queue: &mut ReplyQueue) {
        let Some(queued) = queue.queued().take() else {
            return;
        };
        if queued.is_spoiled() {
            self.unwatch_all(queue);
            return encode::error(queue.local(), SPOILED);
        }
        let complete = queue.watching().as_ref().is_none_or(|w| w.is_complete());
        // The numbers of the watched keys are compared, so they have to be
        // here. And commands that look at all shards wait for the replies to
        // those sent before them; see `server_command`.
        if !complete || queued.looks && queue.outstanding() > 0 {
            *queue.queued() = Some(queued);
            return queue.wait_for_replies(true);
        }

        // The replies of the commands come together in a queue of their own.
        let mut inner = ReplyQueue::new();
        let mut shares = Shares::new(self.shards);
        if let Some(watching) = queue.watching().take() {
            for (shard, key, number) in watching.iter() {
                shares.watched(shard, key, number);
            }
        }
        let compared = shares.parts.len();
        let mut after = After::default();
        // The figures of a shard are sent once, for all that want them.
        let mut wanted = 0;
        let mut parser = Parser::new();
        for raw in queued.requests() {
            let Ok(Parsed::Request(request)) = parser.parse(raw) else {
                debug_assert!(false, "a request that was parsed before is malformed");
                encode::error(inner.local(), "ERR internal error: bad request");
                continue;
            };
            let name = request.name().unwrap_or_default();
            let Some(command) = Command::parse(name) else {
                match ServerCommand::parse(name) {
                    Some(ServerCommand::Dbsize) => {
                        inner.stats(self.shards, StatsReply::Dbsize);
                        wanted += 1;
                    }
                    Some(ServerCommand::Info) => {
                        let now_ms = self.engine.now_ms();
                        let sections = request.args().skip(1);
                        let reply = StatsReply::info(&self.state, self.shards, now_ms, sections);
                        inner.stats(self.shards, reply);
                        wanted += 1;
                    }
                    Some(ServerCommand::Bgsave) if request.len() > 2 => {
                        command::wrong_arity(inner.local(), "bgsave");
                    }
                    Some(ServerCommand::Bgsave) => match request.get(1) {
                        Some(option) if !option.eq_ignore_ascii_case(b"SCHEDULE") => {
                            encode::error(inner.local(), "ERR syntax error");
                        }
                        _ => after.saves.push(inner.pending() as u32),
                    },
                    Some(ServerCommand::Debug) => self.debug(inner.local(), request),
                    Some(ServerCommand::Lastsave) => {
                        encode::integer(inner.local(), self.state.last_save_s() as i64);
                    }
                    Some(ServerCommand::Member) => encode::error(inner.local(), NO_MEMBERS),
                    None if Control::parse(name) == Some(Control::Unwatch) => {
                        encode::simple_string(inner.local(), "OK");
                    }
                    Some(ServerCommand::Save) | None => {
                        debug_assert!(false, "queued although it is refused");
                        encode::error(inner.local(), NOT_INSIDE);
                    }
                }
                continue;
            };
            let keys = request.len() - 1;
            match (command.routing(request.len()), Multi::of(command)) {
                (Routing::Anywhere, _) => self.engine.execute(request, inner.local()),
                (Routing::EachKey, Some(multi)) => {
                    let slot = match multi {
                        Multi::Mget => inner.mget(keys),
                        Multi::Del | Multi::Exists => inner.count(keys),
                        Multi::Mset => inner.status(keys / 2),
                    };
                    shares.split(slot as u32, multi, request);
                }
                _ => shares.whole(inner.pending() as u32, command, request, raw),
            }
        }

        after.stats = wanted > 0;
        // The queue counts one result per shard for each of them, and none
        // for the watched keys.
        let results = compared + inner.outstanding() - wanted * self.shards
            + if after.stats { self.shards } else { 0 };
        if results == 0 {
            let out = queue.local();
            encode::array_header(out, queued.len());
            out.append(inner.ready_mut());
            return;
        }
        let looks = queued.looks;
        let slot = queue.transaction(queued.len(), results, inner);
        let ticket = Ticket { conn, slot };
        let Shares {
            mut parts,
            mut hashes,
            ..
        } = shares;
        hashes.sort_unstable();
        let follows = self.busy != 0
            && hashes
                .iter()
                .any(|&hash| self.ordered.follows_undecided(conn, hash));
        // What looks at all shards is not carried out if the shares are not,
        // so it waits for the decision, also if there is one shard.
        if parts.len() > 1 || (follows || looks) && !parts.is_empty() {
            let mut command = Undecided::new(ticket, What::Share, parts, hashes, queued.bytes());
            command.keys = results as u32;
            command.after = after;
            self.begin(queue, command);
        } else {
            if let Some(part) = parts.pop() {
                let share = &part.message[RESERVE_HEAD..];
                if part.shard != self.id {
                    self.send(part.shard, OpKind::Ordered(Step::Share), ticket, share);
                } else if self.busy == 0 || !self.receive_share_busy(self.id, ticket, share) {
                    self.run_share(self.id, ticket, share);
                }
            }
            self.look_after(ticket, &after);
            self.release_all(&mut |ticket, body| queue.complete(ticket.slot, body));
        }
        if looks {
            // See `gather`.
            queue.wait_for_replies(false);
        }
    }

    /// Carries out what a transaction does when its shares are on their
    /// way: what is sent from here reaches every shard behind them, and on
    /// a shard it waits for the writes that have been accepted.
    pub(super) fn look_after(&mut self, ticket: Ticket, after: &After) {
        if !after.saves.is_empty() {
            let mut results = Vec::new();
            for &slot in &after.saves {
                let start = Results::begin(&mut results, slot);
                match self.start_save() {
                    Ok(()) => encode::simple_string(&mut results, SAVE_STARTED),
                    Err(error) => encode::error(&mut results, error),
                }
                Results::end(&mut results, start, ResultKind::Bytes);
            }
            let body = HeldBody::Share(results);
            self.released.push(Held::Local { ticket, body });
        }
        if after.stats {
            let from = self.id;
            for shard in (0..self.shards).filter(|&shard| shard != from) {
                self.send(shard, OpKind::Stats, ticket, &[]);
            }
            self.look(Look::Stats { from, ticket });
        }
    }

    /// `WATCH`: has every shard enter its keys.
    fn watch(&mut self, conn: u32, queue: &mut ReplyQueue, request: Request<'_, '_>) {
        // A write this connection has sent before is not a change after the
        // `WATCH`. Once it is answered it has run, or it holds its keys and
        // the shard waits for it.
        if queue.outstanding() > 0 {
            return queue.wait_for_replies(true);
        }
        let none = Watching::default();
        let before = queue.watching().as_deref().unwrap_or(&none);
        let mut shard_of_all = before.shard();
        let (mut entries, mut bytes) = (before.len(), before.bytes());
        let mut fresh = Vec::new();
        let mut named = HashSet::new();
        for key in request.args().skip(1) {
            let hash = key_hash(key);
            let shard = shard_of_hashed(key, hash, self.shards);
            if !self.atomic && *shard_of_all.get_or_insert(shard) != shard {
                return encode::error(queue.local(), CROSS_SHARD);
            }
            // The first number counts.
            if before.contains(hash, key) || !named.insert(key) {
                continue;
            }
            entries += 1;
            bytes += key.len();
            fresh.push((hash, key, shard));
        }
        if entries > MAX_ENTRIES || bytes > MAX_BYTES {
            let error = format!(
                "ERR too many watched keys: a connection can watch {MAX_ENTRIES} keys of \
                 {MAX_BYTES} bytes together, nothing more is watched"
            );
            return encode::error(queue.local(), &error);
        }
        if fresh.is_empty() {
            return encode::simple_string(queue.local(), "OK");
        }
        let watching = queue.watching().get_or_insert_default();
        let mut lists: Vec<(usize, Vec<u8>)> = Vec::new();
        for &(hash, key, shard) in &fresh {
            let index = watching.add(hash, key, shard);
            let list = Self::list_of(&mut lists, shard);
            list.extend_from_slice(&index.to_le_bytes());
            KeyList::push(list, key);
        }
        let slot = queue.status(fresh.len());
        let ticket = Ticket { conn, slot };
        for (shard, list) in lists {
            if shard == self.id {
                self.receive_watch(shard, ticket, &list);
            } else {
                self.send(shard, OpKind::Ordered(Step::Watch), ticket, &list);
            }
        }
        self.release_all(&mut |ticket, body| queue.complete(ticket.slot, body));
    }

    /// The list of `shard` among `lists`, which has one for each shard that
    /// was asked for: few, or as many as there are keys to go through.
    fn list_of(lists: &mut Vec<(usize, Vec<u8>)>, shard: usize) -> &mut Vec<u8> {
        let index = lists.iter().position(|list| list.0 == shard);
        let index = index.unwrap_or_else(|| {
            lists.push((shard, Vec::new()));
            lists.len() - 1
        });
        &mut lists[index].1
    }

    /// The connection of `queue` watches no key any more: for `UNWATCH`, the
    /// end of a transaction that `EXEC` does not get to, and the end of the
    /// connection, which has to call it.
    pub fn unwatch_all(&mut self, queue: &mut ReplyQueue) {
        let Some(watching) = queue.watching().take() else {
            return;
        };
        let mut lists = Vec::new();
        for (shard, key, _) in watching.iter() {
            KeyList::push(Self::list_of(&mut lists, shard), key);
        }
        for (shard, list) in lists {
            if shard == self.id {
                self.unwatch_keys(&list);
            } else {
                // Nothing comes back.
                let ticket = Ticket { conn: 0, slot: 0 };
                self.outgoing[shard].push_op(OpKind::Ordered(Step::Unwatch), ticket, &list);
            }
        }
    }

    // The shard.

    pub(super) fn unwatch_keys(&mut self, list: &[u8]) {
        for key in KeyList::keys(Multi::Del, list) {
            self.engine.store_mut().unwatch(key);
        }
    }

    /// Sends the numbers of the keys of a `WATCH` to thread `from`. They go
    /// where the copies of hot keys go: the thread then has the copy of a
    /// key as of this number, or a later one.
    pub(super) fn answer_watch(&mut self, from: usize, ticket: Ticket, bytes: &[u8]) {
        let now_ms = self.engine.now_ms();
        let store = self.engine.store_mut();
        let mut list = KeyList { rest: bytes };
        let mut numbers = Vec::new();
        while !list.is_empty() {
            let index = list.u32();
            let number = store.watched_number(list.bytes(), now_ms);
            push_number(&mut numbers, index, number);
        }
        let body = HeldBody::Watched(numbers);
        self.released.push(if from == self.id {
            Held::Local { ticket, body }
        } else {
            let to = from;
            Held::Remote { to, ticket, body }
        });
    }

    /// `true` if a watched key of the share has changed.
    pub(super) fn is_changed(engine: &mut Engine<S>, share: &[u8]) -> bool {
        let now_ms = engine.now_ms();
        let store = engine.store_mut();
        Share::new(share)
            .watched()
            .any(|(key, number)| store.watched_number(key, now_ms) != number)
    }

    /// A transaction whose keys are all on this shard, from thread `from`
    /// (this thread: for one of its own connections): carries it out, or
    /// refuses it if a watched key has changed or there may not be the
    /// memory for all of it, not even after evicting other keys.
    pub(super) fn run_share(&mut self, from: usize, ticket: Ticket, share: &[u8]) {
        let changed = Self::is_changed(&mut self.engine, share);
        for (key, _) in Share::new(share).watched() {
            self.engine.store_mut().unwatch(key);
        }
        if changed {
            let mut reply = Vec::new();
            encode::null_array(&mut reply);
            return self.refuse_share(from, ticket, share, reply);
        }
        // What one of its commands has read or written is still there for
        // the next. Also if what it needs is free: the free bytes are not
        // all in one place, and a write can evict to get at them.
        let mut held = Vec::new();
        if self.engine.store().evicts() {
            held = Share::new(share).keys();
            if !held.iter().any(|&(_, write)| write) {
                held.clear();
            }
        }
        for (key, _) in &held {
            self.engine.store_mut().hold(key);
        }
        let need = self.share_need(share);
        if need == 0 || self.make_free(need) {
            self.answer_share(from, ticket, share);
        } else {
            let mut error = Vec::new();
            out_of_memory(&mut error);
            self.refuse_share(from, ticket, share, error);
        }
        for (key, _) in &held {
            self.engine.store_mut().unhold(key);
        }
    }

    /// Answers a share that is not carried out with `error`, the reply of its
    /// transaction.
    fn refuse_share(&mut self, from: usize, ticket: Ticket, share: &[u8], error: Vec<u8>) {
        let keys = Share::new(share).results();
        if from == self.id {
            let body = HeldBody::Failed { error, keys };
            self.released.push(Held::Local { ticket, body });
            return;
        }
        let back = &mut self.outgoing[from];
        let start = back.data.len();
        back.data.extend_from_slice(&error);
        let error = start..back.data.len();
        let outcome = Outcome::Failed { error, keys };
        back.replies.push(Reply { ticket, outcome });
    }

    /// Carries out a share and sends its results to thread `from`. If it
    /// writes keys that are copied out, the results are held until every
    /// copy has the new state.
    pub(super) fn answer_share(&mut self, from: usize, ticket: Ticket, share: &[u8]) {
        let mut copied = Vec::new();
        if self.hot.as_ref().is_some_and(HotKeys::has_replicated) {
            let keys = Share::new(share).keys().into_iter();
            copied = self.copied_among(keys.filter(|key| key.1).map(|key| key.0));
            copied.sort_unstable();
            copied.dedup();
        }
        if copied.is_empty() && from != self.id {
            // Written where they are sent from.
            let mut data = std::mem::take(&mut self.outgoing[from].data);
            let start = data.len();
            self.execute_share(share, &mut data);
            let bytes = start..data.len();
            let back = &mut self.outgoing[from];
            back.data = data;
            back.ops.push(super::Op {
                ticket,
                kind: OpKind::Ordered(Step::Results),
                bytes,
            });
            return;
        }
        let mut results = Vec::new();
        self.execute_share(share, &mut results);
        let body = HeldBody::Share(results);
        let held = if from == self.id {
            Held::Local { ticket, body }
        } else {
            Held::Remote {
                to: from,
                ticket,
                body,
            }
        };
        if copied.is_empty() {
            self.released.push(held);
        } else {
            self.update_copies(&copied, held);
        }
    }

    /// Executes the entries of a share in their order and appends their
    /// [`Results`] to `out`. All of them are carried out, but once the
    /// replies are longer than a connection may hold, those that follow are
    /// not kept, and what only reads is left out: the connection will be
    /// closed when the results arrive.
    fn execute_share(&mut self, share: &[u8], out: &mut Vec<u8>) {
        let limit = self.engine.limit();
        // The bytes of the replies, without those of an `MSET`: of its
        // errors only one is kept.
        let mut kept = 0;
        let mut parser = Parser::new();
        if Share::new(share).watched().next().is_some() {
            let start = Results::begin(out, Results::NO_SLOT);
            Results::end(out, start, ResultKind::Bytes);
        }
        for (slot, what, bytes) in Share::new(share) {
            if what == What::Watched {
                continue;
            }
            let start = Results::begin(out, slot);
            let kind = if what == What::Whole {
                match parser.parse(bytes) {
                    Ok(Parsed::Request(request)) if kept > limit => {
                        let command = request.name().and_then(Command::parse);
                        if command.is_some_and(|command| !command.is_read()) {
                            self.engine.execute(request, out);
                            out.truncate(start);
                        }
                    }
                    Ok(Parsed::Request(request)) => self.engine.execute(request, out),
                    _ => debug_assert!(false, "a request that was parsed before is malformed"),
                }
                kept += out.len() - start;
                ResultKind::Bytes
            } else {
                match Self::execute_keys(&mut self.engine, what.list(), bytes, kept, out) {
                    Outcome::Count { found, keys } => ResultKind::Count { found, keys },
                    Outcome::Status { keys, .. } => ResultKind::Status { keys },
                    _ => {
                        kept += Elements::new(&out[start..]).bytes();
                        ResultKind::Elements
                    }
                }
            };
            Results::end(out, start, kind);
        }
    }

    /// What a share takes from the free memory at most. Nothing is taken
    /// off for what it deletes or writes over, but each collection is
    /// counted once, however many of the commands write to it.
    pub(super) fn share_need(&self, share: &[u8]) -> usize {
        let mut parser = Parser::new();
        // The longest value an entry so far stores under a key: one that
        // changes the deadline writes the value anew.
        let mut values: ByHash<usize> = HashMap::default();
        let mut hashes = Stored(HashMap::new());
        let mut sets = Stored(HashMap::new());
        let mut lists = Stored(HashMap::new());
        let mut sorted = Stored(HashMap::new());
        // The keys that are changed in another way.
        let mut changed: ByHash<()> = HashMap::default();
        let mut need = 0usize;
        for (_, what, bytes) in Share::new(share) {
            let more = match what {
                What::Del => {
                    let keys = KeyList::keys(what.list(), bytes);
                    changed.extend(keys.map(|key| (key_hash(key), ())));
                    0
                }
                What::Mset => {
                    let mut list = KeyList { rest: bytes };
                    while !list.is_empty() {
                        let (key, value) = (list.bytes(), list.bytes());
                        let longest = values.entry(key_hash(key)).or_default();
                        *longest = value.len().max(*longest);
                    }
                    self.pairs_need(bytes)
                }
                What::Whole => {
                    let Ok(Parsed::Request(request)) = parser.parse(bytes) else {
                        continue;
                    };
                    let Some(command) = request.name().and_then(Command::parse) else {
                        continue;
                    };
                    if command.is_read() {
                        continue;
                    }
                    let key = request.get(1).unwrap_or_default();
                    if let Command::Collection(command) = command {
                        if !hashes.add(key, command.stored(request))
                            && !sets.add(key, command.added(request))
                            && !lists.add(key, command.pushed(request))
                            && !sorted.add(key, command.scored(request))
                        {
                            changed.insert(key_hash(key), ());
                        }
                        continue;
                    }
                    let routing = command.routing(request.len());
                    let stored = request.args().skip(2).map(<[u8]>::len).max();
                    let stored = stored.unwrap_or(0).max(20);
                    let before = values.get(&key_hash(key)).copied().unwrap_or(0);
                    for key in keys_of(command, routing, &request) {
                        let longest = values.entry(key_hash(key)).or_default();
                        *longest = stored.max(*longest);
                    }
                    self.command_need(command, request, before)
                }
                _ => 0,
            };
            need = need.saturating_add(more);
        }
        let (store, now_ms) = (self.engine.store(), self.engine.now_ms());
        // Whether all there is for a key is one command.
        let alone = |key: &[u8]| {
            let hash = key_hash(key);
            let commands = hashes.commands(key)
                + sets.commands(key)
                + lists.commands(key)
                + sorted.commands(key);
            commands == 1 && !changed.contains_key(&hash) && !values.contains_key(&hash)
        };
        for (key, (members, _)) in &sets.0 {
            let more = if alone(key) {
                store.set_add_need(key, members, now_ms)
            } else {
                store.set_changes_need(key, members, now_ms)
            };
            need = need.saturating_add(more);
        }
        for (key, (members, _)) in &sorted.0 {
            let more = if alone(key) {
                store.sorted_add_need(key, members, now_ms)
            } else {
                store.sorted_changes_need(key, members, now_ms)
            };
            need = need.saturating_add(more);
        }
        for (key, (pushed, _)) in &lists.0 {
            let elements: Vec<&[u8]> = pushed.iter().map(|(_, element)| *element).collect();
            let more = if alone(key) {
                store.list_push_need(key, pushed[0].0, &elements, now_ms)
            } else {
                store.list_changes_need(key, &elements, now_ms)
            };
            need = need.saturating_add(more);
        }
        for (key, (pairs, _)) in &hashes.0 {
            let more = if alone(key) {
                store.hash_set_need(key, pairs, now_ms)
            } else {
                store.hash_changes_need(key, pairs, now_ms)
            };
            need = need.saturating_add(more);
        }
        need
    }
}

#[cfg(test)]
mod watch_tests;

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use shardcoredb_storage::{HashMapStore, ShardStore};

    use super::super::Batch;
    use super::super::tests::{dispatch, hand_around, keys_by_shard, ready, split};
    use super::*;
    use crate::info::ServerState;

    type Threads = Vec<Dispatcher<HashMapStore>>;

    fn threads(n: usize) -> Threads {
        (0..n)
            .map(|id| Dispatcher::new(id, n, HashMapStore::new()))
            .collect()
    }

    /// Sends `commands`, each a line of words, to thread 0 and returns the
    /// replies when no message is left.
    fn send(d: &mut Threads, queue: &mut ReplyQueue, commands: &[&str]) -> String {
        for command in commands {
            let words: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
            dispatch(&mut d[0], queue, &words);
            assert!(!queue.take_again(), "{command}");
        }
        hand_around(d, queue);
        assert!(queue.is_settled());
        ready(queue)
    }

    const QUEUED: &str = "+QUEUED\r\n";

    #[test]
    fn commands_see_those_before_them_wherever_their_keys_are() {
        let keys = keys_by_shard(3);
        for shards in [1, 3] {
            // On thread 0, on another one, and on all of them.
            for (a, b) in [(0, 0), (1, 1), (0, 1), (1, 2)] {
                let (a, b) = (&keys[a][0], &keys[b][1]);
                let mut d = threads(shards);
                let mut queue = ReplyQueue::new();
                let commands = [
                    "MULTI".to_string(),
                    format!("SET {a} 5"),
                    format!("INCR {a}"),
                    format!("GET {a}"),
                    format!("MSET {a} 9 {b} x {a} 10"),
                    format!("MGET {b} {a} {b} none"),
                    format!("INCR {b}"),
                    format!("EXISTS {a} {b} {a}"),
                    "PING".to_string(),
                    format!("DEL {a} {b} {a}"),
                    format!("EXISTS {a} {b}"),
                    "EXEC".to_string(),
                    format!("GET {a}"),
                ];
                let commands: Vec<&str> = commands.iter().map(String::as_str).collect();
                let replies = send(&mut d, &mut queue, &commands);
                let expected = format!(
                    "+OK\r\n{}*10\r\n+OK\r\n:6\r\n$1\r\n6\r\n+OK\r\n\
                     *4\r\n$1\r\nx\r\n$2\r\n10\r\n$1\r\nx\r\n$-1\r\n\
                     -ERR value is not an integer or out of range\r\n\
                     :3\r\n+PONG\r\n:2\r\n:0\r\n$-1\r\n",
                    QUEUED.repeat(10)
                );
                assert_eq!(replies, expected, "{shards} shards, {a} {b}");
                assert!(d.iter().all(Dispatcher::ordered_idle));
                assert!(d.iter().all(|d| d.awaiting() == 0));
            }
        }
    }

    #[test]
    fn nothing_is_carried_out_before_exec_or_after_discard() {
        let keys = keys_by_shard(2);
        let (a, b) = (&keys[0][0], &keys[1][0]);
        let mut d = threads(2);
        let mut queue = ReplyQueue::new();
        let set = format!("MSET {a} 1 {b} 1");
        assert_eq!(
            send(&mut d, &mut queue, &["multi", &set]),
            format!("+OK\r\n{QUEUED}")
        );
        assert!(d.iter().all(|d| d.store().is_empty()));
        assert_eq!(send(&mut d, &mut queue, &["DISCARD"]), "+OK\r\n");
        assert_eq!(
            send(&mut d, &mut queue, &["MULTI", "EXEC"]),
            "+OK\r\n*0\r\n"
        );
        assert!(d.iter().all(|d| d.store().is_empty()));
        assert_eq!(
            send(
                &mut d,
                &mut queue,
                &["EXEC", "DISCARD", "MULTI x", "EXEC x"]
            ),
            "-ERR EXEC without MULTI\r\n-ERR DISCARD without MULTI\r\n\
             -ERR wrong number of arguments for 'multi' command\r\n\
             -EXECABORT Transaction discarded because of: wrong number of arguments for \
             'exec' command\r\n"
        );
    }

    #[test]
    fn a_command_that_is_refused_spoils_the_transaction() {
        let keys = keys_by_shard(2);
        let (a, b) = (&keys[0][0], &keys[1][0]);
        let across = format!("MSETNX {a} 1 {b} 1");
        let set = format!("SET {a} 1");
        for (command, error) in [
            ("NOPE x", "-ERR unknown command 'NOPE'"),
            ("GET", "-ERR wrong number of arguments for 'get' command"),
            (
                "MULTI x",
                "-ERR wrong number of arguments for 'multi' command",
            ),
            (
                "DISCARD x",
                "-ERR wrong number of arguments for 'discard' command",
            ),
            (
                "DBSIZE x",
                "-ERR wrong number of arguments for 'dbsize' command",
            ),
            ("SAVE", "-ERR Command not allowed inside a transaction"),
            (&across, "-CROSSSLOT "),
        ] {
            let mut d = threads(2);
            let mut queue = ReplyQueue::new();
            let first = send(&mut d, &mut queue, &["MULTI", &set]);
            assert_eq!(first, format!("+OK\r\n{QUEUED}"));
            let reply = send(&mut d, &mut queue, &[command]);
            assert!(reply.starts_with(error), "{command}: {reply}");
            assert_eq!(
                send(&mut d, &mut queue, &[&set, "EXEC", &set]),
                format!("{QUEUED}-{SPOILED}\r\n+OK\r\n"),
                "{command}"
            );
        }

        // A nested MULTI is an error and changes nothing; an EXEC with an
        // argument ends the transaction.
        let mut d = threads(2);
        let mut queue = ReplyQueue::new();
        assert_eq!(
            send(&mut d, &mut queue, &["MULTI", "MULTI", &set, "EXEC"]),
            format!("+OK\r\n-{NESTED}\r\n{QUEUED}*1\r\n+OK\r\n")
        );
        assert_eq!(
            send(&mut d, &mut queue, &["MULTI", "EXEC x", "EXEC"]),
            format!("+OK\r\n-{EXEC_ARITY}\r\n-ERR EXEC without MULTI\r\n")
        );
    }

    /// An error that shows when a command is carried out is its reply; the
    /// others are carried out.
    #[test]
    fn a_command_that_fails_is_one_of_the_replies() {
        let keys = keys_by_shard(2);
        let (a, b) = (&keys[0][0], &keys[1][0]);
        let mut d = threads(2);
        let mut queue = ReplyQueue::new();
        let commands = [
            "MULTI",
            &format!("SET {a} x"),
            &format!("MSET {a} 1 {b}"),
            &format!("MSETNX {a} 1 {b}"),
            &format!("HSET {a} f 1 g"),
            "PING 1 2",
            "BGSAVE 1 2",
            &format!("INCR {a}"),
            &format!("SET {b} y"),
            "EXEC",
            &format!("MGET {a} {b}"),
        ];
        let arity = |name| format!("-ERR wrong number of arguments for '{name}' command\r\n");
        assert_eq!(
            send(&mut d, &mut queue, &commands),
            format!(
                "+OK\r\n{}*8\r\n+OK\r\n{}{}{}{}{}\
                 -ERR value is not an integer or out of range\r\n+OK\r\n\
                 *2\r\n$1\r\nx\r\n$1\r\ny\r\n",
                QUEUED.repeat(8),
                arity("mset"),
                arity("msetnx"),
                arity("hset"),
                arity("ping"),
                arity("bgsave"),
            )
        );
    }

    #[test]
    fn a_transaction_that_holds_too_much_is_refused() {
        let mut d = threads(2);
        let mut queue = ReplyQueue::new();
        let keys: Vec<String> = (0..MAX_ENTRIES).map(|i| format!("k{i}")).collect();
        let exists = format!("EXISTS {}", keys.join(" "));
        let replies = send(&mut d, &mut queue, &["MULTI", &exists, "EXEC"]);
        assert_eq!(replies, format!("+OK\r\n{QUEUED}*1\r\n:0\r\n"));

        let replies = send(&mut d, &mut queue, &["MULTI", &exists, "GET a", "EXEC"]);
        assert!(
            replies.starts_with(&format!("+OK\r\n{QUEUED}-ERR transaction too large"))
                && replies.ends_with(&format!("\r\n-{SPOILED}\r\n")),
            "{replies}"
        );
    }

    /// Keys on several shards: the client is answered after the shares have
    /// run, and until then another client sees none of it.
    #[test]
    fn the_shares_run_when_every_shard_has_accepted() {
        let keys = keys_by_shard(2);
        let (a, b) = (&keys[0][0], &keys[1][0]);
        let mut d = threads(2);
        let mut queue = ReplyQueue::new();
        for command in [
            "MULTI",
            &format!("SET {a} 1"),
            &format!("SET {b} 1"),
            "EXEC",
        ] {
            let words: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
            dispatch(&mut d[0], &mut queue, &words);
        }
        ready(&mut queue);
        let pass = |d: &mut Threads, from: usize, to: usize, queue: &mut ReplyQueue| {
            let mut batch: Batch = std::mem::take(d[from].outgoing_mut(to));
            d[to].receive(from, &mut batch, |ticket, body| {
                queue.complete(ticket.slot, body)
            });
        };
        assert!(d[0].store().is_empty(), "reserved, not carried out");
        pass(&mut d, 0, 1, &mut queue);
        assert!(d[1].store().is_empty(), "accepted, not carried out");
        pass(&mut d, 1, 0, &mut queue);
        // Decided: the coordinator's own share has run.
        assert_eq!((d[0].store().len(), d[1].store().len()), (1, 0));
        assert_eq!(ready(&mut queue), "");
        pass(&mut d, 0, 1, &mut queue);
        assert_eq!(d[1].store().len(), 1);
        pass(&mut d, 1, 0, &mut queue);
        assert_eq!(ready(&mut queue), "*2\r\n+OK\r\n+OK\r\n");
        assert!(d.iter().all(Dispatcher::ordered_idle));
    }

    /// Every share is carried out by the time of the decision, whatever the
    /// clock of its shard says.
    #[test]
    fn a_transaction_has_one_time() {
        let keys = keys_by_shard(2);
        let (a, b) = (&keys[0][0], &keys[1][0]);
        let mut d = threads(2);
        d[0].set_now_ms(1000);
        d[1].set_now_ms(1400);
        let mut queue = ReplyQueue::new();
        let replies = send(
            &mut d,
            &mut queue,
            &[
                "MULTI",
                &format!("SET {a} x PX 10"),
                &format!("SET {b} x PX 10"),
                &format!("PTTL {a}"),
                &format!("PTTL {b}"),
                "EXEC",
            ],
        );
        assert!(
            replies.ends_with("*4\r\n+OK\r\n+OK\r\n:10\r\n:10\r\n"),
            "{replies}"
        );
        let deadline = |d: &Dispatcher<HashMapStore>, key: &str| {
            ServerStore::peek_expiry(d.store(), key.as_bytes(), 0)
        };
        assert_eq!(deadline(&d[0], a), deadline(&d[1], b));
        // The shard does not go back to an earlier time.
        assert_eq!(d[1].engine.now_ms(), 1400);
    }

    #[test]
    fn dbsize_counts_what_its_transaction_wrote() {
        let keys = keys_by_shard(3);
        let sets: Vec<String> = keys
            .iter()
            .map(|keys| format!("SET {} 1", keys[0]))
            .collect();
        for one_shard in [true, false] {
            for atomic in [true, false] {
                if !atomic && !one_shard {
                    continue;
                }
                let mut d: Threads = if atomic {
                    threads(3)
                } else {
                    (0..3).map(|id| split(id, 3)).collect()
                };
                let mut queue = ReplyQueue::new();
                // On the shard of another thread.
                let sets = if one_shard { &sets[1..2] } else { &sets[..] };
                let mut commands = vec!["MULTI", "DBSIZE"];
                commands.extend(sets.iter().map(String::as_str));
                commands.extend(["DBSIZE", "BGSAVE", "EXEC"]);
                let n = sets.len();
                let replies = send(&mut d, &mut queue, &commands);
                let expected = format!(
                    "+OK\r\n{}*{}\r\n:{n}\r\n{}:{n}\r\n-ERR snapshots are disabled: the server \
                     was started without --snapshot-dir\r\n",
                    QUEUED.repeat(n + 3),
                    n + 3,
                    "+OK\r\n".repeat(n),
                );
                assert_eq!(
                    replies, expected,
                    "one shard: {one_shard}, atomic: {atomic}"
                );
                assert!(d.iter().all(|d| d.awaiting() == 0));
            }
        }
        // Without any key.
        let mut d = threads(3);
        let mut queue = ReplyQueue::new();
        assert_eq!(
            send(&mut d, &mut queue, &["MULTI", "DBSIZE", "EXEC"]),
            format!("+OK\r\n{QUEUED}*1\r\n:0\r\n")
        );
    }

    #[test]
    fn bgsave_starts_behind_the_transaction() {
        let keys = keys_by_shard(2);
        let state = Arc::new(ServerState::new(0, true, None));
        let mut d: Threads = (0..2)
            .map(|id| Dispatcher::with_state(id, 2, HashMapStore::new(), Arc::clone(&state)))
            .collect();
        let mut queue = ReplyQueue::new();
        let set = format!("MSET {} 1 {} 1", keys[0][0], keys[1][0]);
        let replies = send(
            &mut d,
            &mut queue,
            &["MULTI", "BGSAVE", &set, "BGSAVE", "EXEC"],
        );
        assert!(
            replies.ends_with(
                "*3\r\n+Background saving started\r\n+OK\r\n\
                 -ERR Background save already in progress\r\n"
            ),
            "{replies}"
        );
        assert!(state.saving());
    }

    /// The replies of a transaction that are longer than a connection may
    /// hold: each shard keeps the limit and one reply more, so much that the
    /// connection is closed, and carries out all the same what comes behind.
    #[test]
    fn a_share_keeps_no_more_replies_than_the_limit() {
        const LIMIT: usize = 10_000;
        let keys = keys_by_shard(3);
        let value = "v".repeat(1_000);
        for shards in [1, 3] {
            for (a, b) in [(0, 0), (1, 1), (0, 1), (1, 2)] {
                let (a, b) = (&keys[a][0], &keys[b][1]);
                let mut d = threads(shards);
                d.iter_mut().for_each(|d| d.set_reply_limit(LIMIT));
                let mut queue = ReplyQueue::new();
                let sets = [format!("SET {a} {value}"), format!("SET {b} {value}")];
                let gets = [format!("GET {a}"), format!("GET {b}")];
                let mget = format!("MGET{}", format!(" {a} {b}").repeat(50));
                let mut commands = vec!["MULTI", &sets[0], &sets[1]];
                for _ in 0..50 {
                    commands.extend([&*gets[0], &gets[1]]);
                }
                // The first of these is within the limit for a share, and
                // the sum of both is not.
                commands.push(&mget);
                commands.extend([&*gets[0], &gets[1]]);
                let (incr, end) = (format!("INCR n:{a}"), format!("SET {b} end"));
                commands.extend([&*incr, &mget, &end, "EXEC"]);
                let replies = send(&mut d, &mut queue, &commands);
                let kept = replies.len() - QUEUED.len() * (commands.len() - 2);
                let parts = if shards == 1 || a == b { 1 } else { 2 };
                assert!(kept > LIMIT, "{kept}");
                // A reply is an `MGET` of one of the keys at most, and it
                // stops at the limit as well.
                let most = 2 * (LIMIT + 1_000) + 2_000;
                assert!(kept <= most.max(parts * most), "{kept}");

                let (mut queue, get) = (ReplyQueue::new(), format!("GET {b}"));
                let replies = send(&mut d, &mut queue, &[&format!("INCR n:{a}"), &get]);
                assert_eq!(replies, ":2\r\n$3\r\nend\r\n");
            }
        }
    }

    /// As in Redis, `EXEC` with an argument ends the transaction and the
    /// watch, also if there is no transaction.
    #[test]
    fn exec_with_an_argument_gives_up_the_watched_keys() {
        for multi in [false, true] {
            let mut d = threads(1);
            let mut queue = ReplyQueue::new();
            let mut commands = vec!["WATCH k", "SET k 1", "EXEC x", "MULTI", "GET k", "EXEC"];
            if multi {
                commands.insert(2, "MULTI");
            }
            let begun = if multi { "+OK\r\n" } else { "" };
            assert_eq!(
                send(&mut d, &mut queue, &commands),
                format!("+OK\r\n+OK\r\n{begun}-{EXEC_ARITY}\r\n+OK\r\n{QUEUED}*1\r\n$1\r\n1\r\n")
            );
            assert_eq!(d[0].store().watched_keys(), 0);
        }
    }

    /// Without an order across shards, a transaction has to be on one.
    #[test]
    fn a_server_that_splits_takes_transactions_on_one_shard() {
        let keys = keys_by_shard(2);
        let (b0, b1, a) = (&keys[1][0], &keys[1][1], &keys[0][0]);
        let mut d: Threads = (0..2).map(|id| split(id, 2)).collect();
        let mut queue = ReplyQueue::new();
        let (set, get) = (format!("MSET {b0} 1 {b1} 2"), format!("GET {b1}"));
        assert_eq!(
            send(&mut d, &mut queue, &["MULTI", &set, &get, "EXEC"]),
            format!("+OK\r\n{QUEUED}{QUEUED}*2\r\n+OK\r\n$1\r\n2\r\n")
        );
        for other in [format!("GET {a}"), format!("MGET {b0} {a}")] {
            assert_eq!(
                send(&mut d, &mut queue, &["MULTI", &set, &other, "EXEC"]),
                format!("+OK\r\n{QUEUED}-{CROSS_SHARD}\r\n-{SPOILED}\r\n")
            );
        }
    }

    /// A transaction behind a command of its connection that is not decided
    /// takes effect after it, and a command behind it after the transaction.
    #[test]
    fn a_connection_keeps_its_order_around_a_transaction() {
        let keys = keys_by_shard(3);
        let (a, b, c) = (&keys[0][0], &keys[1][0], &keys[2][0]);
        let mut d = threads(3);
        let mut queue = ReplyQueue::new();
        let replies = send(
            &mut d,
            &mut queue,
            &[
                &format!("MSET {a} 1 {b} 1 {c} 1"),
                "MULTI",
                &format!("INCR {b}"),
                "EXEC",
                &format!("MGET {a} {b}"),
                "MULTI",
                &format!("INCR {b}"),
                &format!("INCR {c}"),
                "EXEC",
                &format!("GET {b}"),
                &format!("GET {c}"),
            ],
        );
        assert_eq!(
            replies,
            format!(
                "+OK\r\n+OK\r\n{QUEUED}*1\r\n:2\r\n*2\r\n$1\r\n1\r\n$1\r\n2\r\n\
                 +OK\r\n{QUEUED}{QUEUED}*2\r\n:3\r\n:2\r\n$1\r\n3\r\n$1\r\n2\r\n"
            )
        );
        assert!(d.iter().all(Dispatcher::ordered_idle));
    }

    /// The value a deadline is added to is written anew, also if the
    /// transaction itself has stored it.
    #[test]
    fn the_memory_of_a_share_counts_every_write() {
        let store = || shardcoredb_storage::Engine::with_memory_limit(8 << 20);
        let d = Dispatcher::new(0, 1, store());
        let value = "x".repeat(10_000);
        let share = |commands: &[&str]| {
            let mut share = Vec::new();
            for command in commands {
                let mut raw = Vec::new();
                let words: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
                encode::command(&mut raw, &words[..]);
                let start = Share::begin(&mut share, 0, What::Whole);
                share.extend_from_slice(&raw);
                Share::end(&mut share, start);
            }
            d.share_need(&share)
        };
        let set = format!("SET k {value}");
        let one = share(&[&set]);
        assert!(one >= 10_000);
        assert!(share(&[&set, &set]) >= 2 * one);
        assert!(share(&[&set, "EXPIRE k 10"]) >= 2 * 10_000);
        assert!(share(&["EXPIRE k 10", &set]) < 2 * 10_000);
        assert_eq!(share(&["GET k", "DEL k", "TTL k"]), 0);

        // A hash is counted once, and not as it was before every write.
        let one = share(&["HSET h f 1"]);
        assert!(one > 0);
        assert_eq!(share(&["HSET h f 1", "HGET h f"]), one);
        assert_eq!(share(&["HSET h f 1", "HSET g f 1"]), 2 * one);
        for more in ["HSET h f 1", "DEL h", "HDEL h g", "SET h 1", "EXPIRE h 9"] {
            assert!(share(&["HSET h f 1", more]) >= 2 * one, "{more}");
        }
        assert_eq!(share(&["HDEL h f", "HGETALL h", "TYPE h"]), 0);
        // So is a set.
        let one = share(&["SADD s m"]);
        assert!(one > 0);
        assert_eq!(share(&["SADD s m", "SMEMBERS s", "SCARD s"]), one);
        assert_eq!(share(&["SADD s m", "SADD t m"]), 2 * one);
        for more in ["SADD s m", "DEL s", "SREM s n", "SET s 1", "HSET s f 1"] {
            assert!(share(&["SADD s m", more]) >= 2 * one, "{more}");
        }
        assert_eq!(share(&["SREM s m", "SISMEMBER s m"]), 0);

        // And a list.
        let one = share(&["RPUSH l e"]);
        assert!(one > 0);
        assert_eq!(share(&["RPUSH l e", "LRANGE l 0 -1", "LLEN l"]), one);
        assert_eq!(share(&["RPUSH l e", "LPUSH m e"]), 2 * one);
        for more in ["RPUSH l e", "LPUSH l e", "DEL l", "LPOP l", "SADD l m"] {
            assert!(share(&["RPUSH l e", more]) >= 2 * one, "{more}");
        }
        assert_eq!(share(&["LPOP l", "RPOP l 3", "LINDEX l 0"]), 0);
        // And a sorted set.
        let one = share(&["ZADD z 1 m"]);
        assert!(one > 0);
        assert_eq!(share(&["ZINCRBY z 1 m"]), one);
        assert_eq!(share(&["ZADD z 1 m", "ZRANGE z 0 -1", "ZCARD z"]), one);
        assert_eq!(share(&["ZADD z 1 m", "ZADD y 1 m"]), 2 * one);
        for more in [
            "ZADD z 1 m",
            "ZINCRBY z 1 m",
            "DEL z",
            "ZREM z n",
            "SADD z m",
        ] {
            assert!(share(&["ZADD z 1 m", more]) >= 2 * one, "{more}");
        }
        assert_eq!(share(&["ZREM z m", "ZSCORE z m", "ZADD z 1"]), 0);

        let counts: Vec<String> = (0..2_000).map(|n| format!("HINCRBY h f{n} 1")).collect();
        let counts: Vec<&str> = counts.iter().map(String::as_str).collect();
        let many = share(&counts);
        assert!((2_000 * 26..2_000 * 200).contains(&many), "{many}");
        let members: Vec<String> = (0..2_000).map(|n| format!("SADD s m{n}")).collect();
        let members: Vec<&str> = members.iter().map(String::as_str).collect();
        let many = share(&members);
        assert!((2_000 * 6..2_000 * 200).contains(&many), "{many}");
        let elements: Vec<String> = (0..2_000).map(|n| format!("LPUSH l e{n}")).collect();
        let elements: Vec<&str> = elements.iter().map(String::as_str).collect();
        let many = share(&elements);
        assert!((2_000 * 6..2_000 * 200).contains(&many), "{many}");
        let members: Vec<String> = (0..2_000).map(|n| format!("ZINCRBY z 1 m{n}")).collect();
        let members: Vec<&str> = members.iter().map(String::as_str).collect();
        let many = share(&members);
        assert!((2_000 * 15..2_000 * 300).contains(&many), "{many}");
    }

    #[test]
    fn hashes_take_part_in_a_transaction() {
        let keys = keys_by_shard(2);
        for (a, b) in [(0, 0), (1, 1), (0, 1)] {
            let (a, b) = (&keys[a][0], &keys[b][1]);
            let mut d = threads(2);
            let mut queue = ReplyQueue::new();
            let commands = [
                "MULTI",
                &format!("HSET {a} f 1 g x"),
                &format!("HINCRBY {a} f 4"),
                &format!("HINCRBY {a} g 1"),
                &format!("HMGET {a} f g h"),
                &format!("SET {b} s"),
                &format!("HGET {b} f"),
                &format!("DEL {b}"),
                &format!("HSETNX {b} f 1"),
                &format!("TYPE {b}"),
                &format!("HDEL {a} f g"),
                &format!("EXISTS {a} {b}"),
                "EXEC",
            ];
            let expected = "*11\r\n:2\r\n:5\r\n-ERR hash value is not an integer\r\n\
                 *3\r\n$1\r\n5\r\n$1\r\nx\r\n$-1\r\n+OK\r\n\
                 -WRONGTYPE Operation against a key holding the wrong kind of value\r\n\
                 :1\r\n:1\r\n+hash\r\n:2\r\n:1\r\n";
            assert_eq!(
                send(&mut d, &mut queue, &commands),
                format!("+OK\r\n{}{expected}", QUEUED.repeat(11))
            );
        }
    }

    #[test]
    fn sets_take_part_in_a_transaction() {
        let keys = keys_by_shard(2);
        for (a, b) in [(0, 0), (1, 1), (0, 1)] {
            let (a, b) = (&keys[a][0], &keys[b][1]);
            let mut d = threads(2);
            let mut queue = ReplyQueue::new();
            let commands = [
                "MULTI",
                &format!("SADD {a} 1 2 1"),
                &format!("SADD {a} 2 3"),
                &format!("SREM {a} 1 9"),
                &format!("SMEMBERS {a}"),
                &format!("SISMEMBER {a} 1"),
                &format!("SET {b} s"),
                &format!("SCARD {b}"),
                &format!("DEL {b}"),
                &format!("SADD {b} x"),
                &format!("TYPE {b}"),
                &format!("HGET {b} x"),
                &format!("SREM {a} 2 3"),
                &format!("EXISTS {a} {b}"),
                "EXEC",
            ];
            let wrong = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
            let expected = format!(
                "*13\r\n:2\r\n:1\r\n:1\r\n*2\r\n$1\r\n2\r\n$1\r\n3\r\n:0\r\n+OK\r\n\
                 {wrong}:1\r\n:1\r\n+set\r\n{wrong}:2\r\n:1\r\n"
            );
            assert_eq!(
                send(&mut d, &mut queue, &commands),
                format!("+OK\r\n{}{expected}", QUEUED.repeat(13))
            );
        }
    }

    #[test]
    fn lists_take_part_in_a_transaction() {
        let keys = keys_by_shard(2);
        for (a, b) in [(0, 0), (1, 1), (0, 1)] {
            let (a, b) = (&keys[a][0], &keys[b][1]);
            let mut d = threads(2);
            let mut queue = ReplyQueue::new();
            let commands = [
                "MULTI",
                &format!("RPUSH {a} 1 2"),
                &format!("LPUSH {a} 0"),
                &format!("LRANGE {a} 0 -1"),
                &format!("LPOP {a}"),
                &format!("LPOP {a} 1 2"),
                &format!("LINDEX {a} -1"),
                &format!("SET {b} s"),
                &format!("LLEN {b}"),
                &format!("DEL {b}"),
                &format!("LPUSH {b} x"),
                &format!("TYPE {b}"),
                &format!("SCARD {b}"),
                &format!("RPOP {a} 5"),
                &format!("EXISTS {a} {b}"),
                "EXEC",
            ];
            let wrong = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
            let expected = format!(
                "*14\r\n:2\r\n:3\r\n*3\r\n$1\r\n0\r\n$1\r\n1\r\n$1\r\n2\r\n\
                 $1\r\n0\r\n-ERR wrong number of arguments for 'lpop' command\r\n\
                 $1\r\n2\r\n+OK\r\n{wrong}:1\r\n:1\r\n+list\r\n{wrong}\
                 *2\r\n$1\r\n2\r\n$1\r\n1\r\n:1\r\n"
            );
            assert_eq!(
                send(&mut d, &mut queue, &commands),
                format!("+OK\r\n{}{expected}", QUEUED.repeat(14))
            );
        }
    }

    #[test]
    fn sorted_sets_take_part_in_a_transaction() {
        let keys = keys_by_shard(2);
        for (a, b) in [(0, 0), (1, 1), (0, 1)] {
            let (a, b) = (&keys[a][0], &keys[b][1]);
            let mut d = threads(2);
            let mut queue = ReplyQueue::new();
            let commands = [
                "MULTI",
                &format!("ZADD {a} 2 x 1 y"),
                &format!("ZINCRBY {a} 2.5 y"),
                &format!("ZRANGE {a} 0 -1"),
                &format!("ZRANK {a} y"),
                &format!("ZRANK {a} y WITHSCORE 1"),
                &format!("ZADD {a} 1"),
                &format!("SET {b} s"),
                &format!("ZCARD {b}"),
                &format!("DEL {b}"),
                &format!("ZADD {b} 1 x"),
                &format!("TYPE {b}"),
                &format!("ZREM {a} x y"),
                &format!("EXISTS {a} {b}"),
                "EXEC",
            ];
            let arity = "-ERR wrong number of arguments for";
            let replies = send(&mut d, &mut queue, &commands);
            let refused = format!("{arity} 'zadd' command\r\n");
            assert!(replies.contains(&refused), "{replies}");
            assert!(replies.ends_with(&format!("-{SPOILED}\r\n")), "{replies}");

            let commands: Vec<&str> = (commands.into_iter())
                .filter(|command| !command.ends_with(" 1") || command.contains("WITH"))
                .collect();
            let wrong = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
            let expected = format!(
                "*12\r\n:2\r\n$3\r\n3.5\r\n*2\r\n$1\r\nx\r\n$1\r\ny\r\n:1\r\n\
                 {arity} 'zrank' command\r\n+OK\r\n{wrong}:1\r\n:1\r\n+zset\r\n:2\r\n:1\r\n"
            );
            assert_eq!(
                send(&mut d, &mut queue, &commands),
                format!("+OK\r\n{}{expected}", QUEUED.repeat(12))
            );
        }
    }

    /// A shard that may not have the memory for all of a transaction makes
    /// it fail as a whole, on one shard and on several.
    #[test]
    fn a_transaction_without_memory_stores_nothing() {
        let keys = keys_by_shard(2);
        let value = "x".repeat(1 << 20);
        for on in [[0, 0], [1, 1], [0, 1]] {
            let mut d: Vec<_> = (0..2)
                .map(|id| {
                    let store = shardcoredb_storage::Engine::with_memory_limit(8 << 20);
                    Dispatcher::new(id, 2, store)
                })
                .collect();
            let mut queue = ReplyQueue::new();
            let big = format!("SET {} {value}", keys[on[1]][1]);
            let small = format!("SET {} 1", keys[on[0]][0]);
            let mut commands = vec!["MULTI", &small];
            commands.extend([&big[..]; 9]);
            commands.push("EXEC");
            for command in commands {
                let words: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
                dispatch(&mut d[0], &mut queue, &words);
            }
            for _ in 0..4 {
                for (from, to) in [(0, 1), (1, 0)] {
                    let mut batch = std::mem::take(d[from].outgoing_mut(to));
                    d[to].receive(from, &mut batch, |ticket, body| {
                        queue.complete(ticket.slot, body);
                    });
                }
            }
            let replies = ready(&mut queue);
            assert_eq!(
                replies,
                format!("+OK\r\n{}-{OUT_OF_MEMORY}\r\n", QUEUED.repeat(10)),
                "{on:?}"
            );
            assert!(queue.is_settled());
            assert!(d.iter().all(|d| d.store().len() == 0));
            assert!(d.iter().all(Dispatcher::ordered_idle));
        }
    }
}
