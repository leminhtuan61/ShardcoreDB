//! Command execution against one shard's store.
//!
//! Supported commands:
//!
//! - strings: `GET`, `MGET`, `SET` (with `NX`/`XX`, `EX`/`PX`/`EXAT`/`PXAT`
//!   and `KEEPTTL`), `SETEX`, `PSETEX`, `MSET`, `MSETNX`, `DEL`, `EXISTS`;
//! - counters: `INCR`, `DECR`, `INCRBY`, `DECRBY`;
//! - expiry: `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT` (with
//!   `NX`/`XX`/`GT`/`LT`), `TTL`, `PTTL`, `PERSIST`;
//! - hashes, sets and lists, and `TYPE`: in the module `collections`;
//! - `PING`, and minimal `HELLO`, `COMMAND` and `CLIENT SETINFO`/`SETNAME` so
//!   that clients can complete their connection handshake.
//!
//! Commands about the server as a whole (`DBSIZE`, `INFO`, `BGSAVE`, `SAVE`,
//! `LASTSAVE`, `DEBUG`) are not executed here but by
//! [`dispatch`](crate::dispatch), which knows about the other shards.
//!
//! Replies, error messages and corner cases follow Redis; the server is
//! checked against a real Redis with random command streams (see
//! `examples/redis_diff.rs`).
//!
//! An [`Engine`] knows one shard only. Deciding which shard a key belongs to,
//! and splitting multi-key commands between shards, is the job of
//! [`dispatch`](crate::dispatch).
//!
//! # Time
//!
//! Every command executed in one event-loop iteration sees the same time
//! ([`Engine::set_now_ms`]). A key with deadline `d` is visible while
//! `now <= d`; a command that finds it later removes it and behaves as if
//! the key had never been there. Keys that expire and are not asked for
//! again are removed by [`Engine::sweep`].
//!
//! # A replicated shard
//!
//! On a shard whose writes go through a replicated log every copy of the
//! shard must end up with the same contents, so what a command does may
//! depend on nothing but the log:
//!
//! * a read removes nothing ([`Engine::read`]): whether an expired key is
//!   still there would otherwise depend on which copy was asked;
//! * a write of a committed entry is stored whatever the memory limit says
//!   (the store sees to that, [`ServerStore::apply_writes`]): the limit is
//!   checked before the write is put into the log, with
//!   [`Engine::write_need`], and never afterwards.

use shardcoredb_resp::{Request, encode};
use shardcoredb_storage::{
    KeyExpiry, SetCondition, SetExpiry, SetOptions, SetOutcome, StoreError, Sweep,
};

use crate::collections::{CollectionCommand, WRONG_TYPE};
use crate::dispatch::ServerStore;

const SYNTAX: &str = "ERR syntax error";

/// The error reply for a write the store refused.
pub(crate) fn store_error(out: &mut Vec<u8>, error: StoreError) {
    match error {
        // The prefix Redis uses when it is out of memory, which clients
        // recognise.
        StoreError::OutOfMemory => encode::error(out, &format!("OOM {error}")),
        _ => encode::error(out, &format!("ERR {error}")),
    }
}
pub(crate) const NOT_AN_INTEGER: &str = "ERR value is not an integer or out of range";

/// The commands the server knows by name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Command {
    Get,
    Set,
    Setex,
    Psetex,
    Del,
    Mget,
    Mset,
    Msetnx,
    Exists,
    Incr,
    Decr,
    Incrby,
    Decrby,
    Expire,
    Pexpire,
    Expireat,
    Pexpireat,
    Ttl,
    Pttl,
    Persist,
    Ping,
    Hello,
    Introspect,
    Client,
    /// A command on a collection, or `TYPE`.
    Collection(CollectionCommand),
}

/// How a request is spread over shards.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Routing {
    /// No key, or not well-formed enough to have one: answered by whichever
    /// thread received it.
    Anywhere,
    /// Executed as a whole by the shard that owns the first argument.
    Key,
    /// Every argument is a key (`MSET`: every other argument, each followed
    /// by its value) and is handled by the shard that owns it.
    EachKey,
    /// Several keys that must all belong to one shard, which executes the
    /// command as a whole (`MSETNX`).
    OneShard,
}

impl Command {
    /// Looks a command up by name, ignoring case.
    pub(crate) fn parse(name: &[u8]) -> Option<Self> {
        let mut upper = [0u8; 9];
        let upper = upper.get_mut(..name.len())?;
        upper.copy_from_slice(name);
        upper.make_ascii_uppercase();
        Some(match &*upper {
            b"GET" => Self::Get,
            b"SET" => Self::Set,
            b"SETEX" => Self::Setex,
            b"PSETEX" => Self::Psetex,
            b"DEL" => Self::Del,
            b"MGET" => Self::Mget,
            b"MSET" => Self::Mset,
            b"MSETNX" => Self::Msetnx,
            b"EXISTS" => Self::Exists,
            b"INCR" => Self::Incr,
            b"DECR" => Self::Decr,
            b"INCRBY" => Self::Incrby,
            b"DECRBY" => Self::Decrby,
            b"EXPIRE" => Self::Expire,
            b"PEXPIRE" => Self::Pexpire,
            b"EXPIREAT" => Self::Expireat,
            b"PEXPIREAT" => Self::Pexpireat,
            b"TTL" => Self::Ttl,
            b"PTTL" => Self::Pttl,
            b"PERSIST" => Self::Persist,
            b"PING" => Self::Ping,
            b"HELLO" => Self::Hello,
            b"COMMAND" => Self::Introspect,
            b"CLIENT" => Self::Client,
            upper => match CollectionCommand::parse(upper) {
                Some(command) => Self::Collection(command),
                _ => return None,
            },
        })
    }

    /// `true` if the command never changes its keys.
    pub(crate) fn is_read(self) -> bool {
        match self {
            Self::Get | Self::Mget | Self::Exists | Self::Ttl | Self::Pttl => true,
            Self::Collection(command) => command.is_read(),
            _ => false,
        }
    }

    /// The name used in error messages.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Get => "get",
            Self::Set => "set",
            Self::Setex => "setex",
            Self::Psetex => "psetex",
            Self::Del => "del",
            Self::Mget => "mget",
            Self::Mset => "mset",
            Self::Msetnx => "msetnx",
            Self::Exists => "exists",
            Self::Incr => "incr",
            Self::Decr => "decr",
            Self::Incrby => "incrby",
            Self::Decrby => "decrby",
            Self::Expire => "expire",
            Self::Pexpire => "pexpire",
            Self::Expireat => "expireat",
            Self::Pexpireat => "pexpireat",
            Self::Ttl => "ttl",
            Self::Pttl => "pttl",
            Self::Persist => "persist",
            Self::Ping => "ping",
            Self::Hello => "hello",
            Self::Introspect => "command",
            Self::Client => "client",
            Self::Collection(command) => command.name(),
        }
    }

    /// `true` if a request of `args` arguments (the name included) has an
    /// acceptable number of them.
    pub(crate) fn arity_ok(self, args: usize) -> bool {
        match self {
            Self::Get | Self::Incr | Self::Decr | Self::Ttl | Self::Pttl | Self::Persist => {
                args == 2
            }
            Self::Incrby | Self::Decrby => args == 3,
            Self::Setex | Self::Psetex => args == 4,
            Self::Set | Self::Expire | Self::Pexpire | Self::Expireat | Self::Pexpireat => {
                args >= 3
            }
            Self::Del | Self::Mget | Self::Exists => args >= 2,
            // Pairs of key and value.
            Self::Mset | Self::Msetnx => args >= 3 && args % 2 == 1,
            Self::Ping => args <= 2,
            Self::Client => args >= 2,
            Self::Hello | Self::Introspect => true,
            Self::Collection(command) => command.arity_ok(args),
        }
    }

    /// Where a request of `args` arguments is executed. Only requests with
    /// an acceptable number of arguments are routed by key, so that arity
    /// errors are answered without a trip to another thread.
    pub(crate) fn routing(self, args: usize) -> Routing {
        if !self.arity_ok(args) {
            return Routing::Anywhere;
        }
        match self {
            Self::Ping | Self::Hello | Self::Introspect | Self::Client => Routing::Anywhere,
            Self::Del | Self::Mget | Self::Exists if args > 2 => Routing::EachKey,
            Self::Mset if args > 3 => Routing::EachKey,
            Self::Msetnx if args > 3 => Routing::OneShard,
            _ => Routing::Key,
        }
    }
}

/// Executes requests against a store.
///
/// The engine never reads a clock: the event loop sets the current time once
/// per iteration with [`set_now_ms`](Self::set_now_ms), and every command
/// executed in that iteration sees the same time.
#[derive(Debug, Default)]
pub struct Engine<S> {
    pub(crate) store: S,
    pub(crate) now_ms: u64,
    /// See [`set_reply_limit`](Self::set_reply_limit).
    pub(crate) reply_limit: usize,
}

/// The keys of an `MSET` or `MSETNX` and the lengths of their values.
pub(crate) fn pair_sizes<'k>(
    request: Request<'_, 'k>,
) -> impl Iterator<Item = (&'k [u8], usize)> + Clone {
    let keys = request.args().skip(1).step_by(2);
    let values = request.args().skip(2).step_by(2);
    keys.zip(values.map(<[u8]>::len))
}

/// The longest value a counter command stores: `i64::MIN` in decimal.
#[cfg(feature = "replication")]
const MAX_INTEGER_LEN: usize = 20;

impl<S: ServerStore> Engine<S> {
    pub fn new(store: S) -> Self {
        Self {
            store,
            now_ms: 0,
            reply_limit: 0,
        }
    }

    /// Executes a read (`GET`, `MGET`, `EXISTS`, `TTL`, `PTTL`) and
    /// appends its reply to `out`, like [`execute`](Self::execute), but
    /// without removing a key that has expired: it reads as missing and
    /// stays where it is. The request has passed the checks of `execute`
    /// for the number of its arguments.
    pub fn read(&self, request: Request<'_, '_>, out: &mut Vec<u8>) {
        let arg = |index| request.get(index).unwrap_or_default();
        match request.name().and_then(Command::parse) {
            Some(Command::Get) => self.peek_element(arg(1), out),
            Some(Command::Mget) => {
                let most = out.len().saturating_add(self.limit());
                encode::array_header(out, request.len() - 1);
                for key in request.args().skip(1) {
                    // Longer than it can be sent: the connection is closed.
                    if out.len() > most {
                        break;
                    }
                    self.peek_element(key, out);
                }
            }
            Some(Command::Exists) => {
                let found = request
                    .args()
                    .skip(1)
                    .filter(|key| self.peek_exists(key))
                    .count();
                encode::integer(out, found as i64);
            }
            Some(Command::Ttl) => self.peek_ttl(arg(1), 1000, out),
            Some(Command::Pttl) => self.peek_ttl(arg(1), 1, out),
            _ => {
                debug_assert!(false, "not a read");
                encode::error(out, "ERR internal error: not a read");
            }
        }
    }

    /// [`mget_element`](Self::mget_element) without removing an expired
    /// key.
    pub fn peek_element(&self, key: &[u8], out: &mut Vec<u8>) {
        match self.store.peek(key, self.now_ms) {
            Some(value) => encode::bulk_string(out, value),
            None => encode::null(out),
        }
    }

    /// [`exists_key`](Self::exists_key) without removing an expired key.
    pub fn peek_exists(&self, key: &[u8]) -> bool {
        self.store.peek_expiry(key, self.now_ms) != KeyExpiry::Missing
    }

    fn peek_ttl(&self, key: &[u8], unit_ms: i64, out: &mut Vec<u8>) {
        let expiry = self.store.peek_expiry(key, self.now_ms);
        encode::integer(out, time_left(expiry, self.now(), unit_ms));
    }

    /// What executing the write `request` can take from the free bytes of
    /// the store ([`ServerStore::free_bytes`]) at most, whenever it is
    /// executed: the size of what it stores, as a new item with a
    /// deadline. A command that stores nothing needs 0.
    ///
    /// `pending` bounds the needs of the writes that were accepted before
    /// this one and are not executed yet, 0 if there is none. Only a
    /// change of a deadline looks at the key as it is now, to tell whether
    /// the item has to be written anew, and by the time it is executed one
    /// of those writes may have put another item there, of a need of
    /// `pending` at most.
    #[cfg(feature = "replication")]
    pub(crate) fn write_need(
        &self,
        command: Command,
        request: Request<'_, '_>,
        pending: usize,
    ) -> usize {
        let arg = |index| request.get(index).unwrap_or_default();
        let item = |key: &[u8], value_len: usize| {
            self.store.set_need(key.len(), value_len, SetExpiry::Keep)
        };
        match command {
            Command::Set => item(arg(1), arg(2).len()),
            Command::Setex | Command::Psetex => item(arg(1), arg(3).len()),
            Command::Mset | Command::Msetnx => {
                let mut args = request.args().skip(1);
                let mut need = 0usize;
                while let (Some(key), Some(value)) = (args.next(), args.next()) {
                    need = need.saturating_add(item(key, value.len()));
                }
                need
            }
            Command::Incr | Command::Decr | Command::Incrby | Command::Decrby => {
                item(arg(1), MAX_INTEGER_LEN)
            }
            Command::Expire | Command::Pexpire | Command::Expireat | Command::Pexpireat => {
                self.expiry_need(arg(1), SetExpiry::At(u64::MAX), pending)
            }
            Command::Persist => self.expiry_need(arg(1), SetExpiry::Never, pending),
            _ => 0,
        }
    }

    /// The need of a pair of an `MSET`; see [`write_need`](Self::write_need).
    #[cfg(feature = "replication")]
    pub(crate) fn pair_need(&self, key: &[u8], value: &[u8]) -> usize {
        self.store.set_need(key.len(), value.len(), SetExpiry::Keep)
    }

    #[cfg(feature = "replication")]
    fn expiry_need(&self, key: &[u8], expiry: SetExpiry, pending: usize) -> usize {
        let whole = || {
            let value = self.store.peek(key, self.now_ms).map_or(0, <[u8]>::len);
            self.store.set_need(key.len(), value, SetExpiry::Keep)
        };
        if pending > 0 {
            // Whatever is there by then: the item of now, or one of a
            // write that is on its way.
            match self.store.peek_expiry(key, self.now_ms) {
                KeyExpiry::Missing => pending,
                _ => pending.max(whole()),
            }
        } else if self.store.set_expiry_need(key, expiry, self.now_ms) > 0 {
            whole()
        } else {
            0
        }
    }

    /// Sets the current time, in milliseconds since the Unix epoch (clients
    /// send absolute expiry times as Unix timestamps).
    pub fn set_now_ms(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    /// The time set with [`set_now_ms`](Self::set_now_ms).
    pub fn now_ms(&self) -> u64 {
        self.now_ms
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    pub fn store_mut(&mut self) -> &mut S {
        &mut self.store
    }

    /// One step of the expiry sweep: looks at about `budget` slots of the
    /// store and removes the expired keys among them (see
    /// [`ShardStore::sweep`]).
    pub fn sweep(&mut self, budget: usize) -> Sweep {
        self.store.sweep(budget, self.now_ms)
    }

    /// The current time as Redis keeps it: signed.
    fn now(&self) -> i64 {
        i64::try_from(self.now_ms).unwrap_or(i64::MAX)
    }

    /// Executes one request and appends its reply to `out`. A request with
    /// no arguments is ignored and gets no reply.
    pub fn execute(&mut self, request: Request<'_, '_>, out: &mut Vec<u8>) {
        let Some(name) = request.name() else {
            return;
        };
        let Some(command) = Command::parse(name) else {
            return unknown_command(request, out);
        };
        if !command.arity_ok(request.len()) {
            return wrong_arity(out, command.name());
        }
        // The arity was checked, so the arguments read below exist.
        let arg = |index| request.get(index).unwrap_or_default();
        match command {
            Command::Get => match self.store.get_string(arg(1), self.now_ms) {
                Ok(Some(value)) => encode::bulk_string(out, value),
                Ok(None) => encode::null(out),
                Err(_) => encode::error(out, WRONG_TYPE),
            },
            Command::Set => self.set(request, out),
            Command::Setex => self.set_with_ttl(command, arg(1), arg(2), arg(3), 1000, out),
            Command::Psetex => self.set_with_ttl(command, arg(1), arg(2), arg(3), 1, out),
            Command::Del => {
                let removed = request
                    .args()
                    .skip(1)
                    .filter(|key| self.del_key(key))
                    .count();
                encode::integer(out, removed as i64);
            }
            Command::Mget => {
                let most = out.len().saturating_add(self.limit());
                encode::array_header(out, request.len() - 1);
                for key in request.args().skip(1) {
                    // Longer than it can be sent: the connection is closed.
                    if out.len() > most {
                        break;
                    }
                    self.mget_element(key, out);
                }
            }
            Command::Mset => match self.mset_pairs(request) {
                Ok(()) => encode::simple_string(out, "OK"),
                Err(error) => store_error(out, error),
            },
            Command::Msetnx => {
                let mut keys = request.args().skip(1).step_by(2);
                if keys.any(|key| self.exists_key(key)) {
                    return encode::integer(out, 0);
                }
                match self.mset_pairs(request) {
                    Ok(()) => encode::integer(out, 1),
                    Err(error) => store_error(out, error),
                }
            }
            Command::Exists => {
                let found = request
                    .args()
                    .skip(1)
                    .filter(|key| self.exists_key(key))
                    .count();
                encode::integer(out, found as i64);
            }
            Command::Incr => self.incr_by(arg(1), 1, out),
            Command::Decr => self.incr_by(arg(1), -1, out),
            Command::Incrby => match parse_i64(arg(2)) {
                Some(delta) => self.incr_by(arg(1), delta, out),
                None => encode::error(out, NOT_AN_INTEGER),
            },
            Command::Decrby => match parse_i64(arg(2)) {
                // The one decrement that has no increment to turn into.
                Some(i64::MIN) => encode::error(out, "ERR decrement would overflow"),
                Some(delta) => self.incr_by(arg(1), -delta, out),
                None => encode::error(out, NOT_AN_INTEGER),
            },
            Command::Expire => self.expire(command, request, 1000, true, out),
            Command::Pexpire => self.expire(command, request, 1, true, out),
            Command::Expireat => self.expire(command, request, 1000, false, out),
            Command::Pexpireat => self.expire(command, request, 1, false, out),
            Command::Ttl => self.ttl(arg(1), 1000, out),
            Command::Pttl => self.ttl(arg(1), 1, out),
            Command::Persist => {
                if !matches!(self.store.expiry(arg(1), self.now_ms), KeyExpiry::At(_)) {
                    return encode::integer(out, 0);
                }
                match self.store.set_expiry(arg(1), SetExpiry::Never, self.now_ms) {
                    Ok(had_deadline) => encode::integer(out, i64::from(had_deadline)),
                    Err(error) => store_error(out, error),
                }
            }
            Command::Ping => match request.get(1) {
                None => encode::simple_string(out, "PONG"),
                Some(message) => encode::bulk_string(out, message),
            },
            Command::Hello => hello(request, out),
            Command::Introspect => self::command(request, out),
            Command::Client => client(request, out),
            Command::Collection(command) => self.execute_collection(command, request, out),
        }
    }

    fn set(&mut self, request: Request<'_, '_>, out: &mut Vec<u8>) {
        let (key, value) = (
            request.get(1).unwrap_or_default(),
            request.get(2).unwrap_or_default(),
        );
        let options = match self.set_options(request) {
            Ok(options) => options,
            Err(message) => return encode::error(out, message),
        };
        self.store_value(key, value, options, out);
    }

    fn store_value(&mut self, key: &[u8], value: &[u8], options: SetOptions, out: &mut Vec<u8>) {
        match self.store.set(key, value, options, self.now_ms) {
            Ok(SetOutcome::Stored) => encode::simple_string(out, "OK"),
            Ok(SetOutcome::ConditionNotMet) => encode::null(out),
            Err(error) => store_error(out, error),
        }
    }

    /// Parses the options that follow `SET key value`.
    ///
    /// As in Redis, the options are read first and the expiry value is
    /// checked afterwards, so a syntax error anywhere wins over a bad number.
    /// Any option may be repeated (of a repeated expiry option the last
    /// value counts), but `NX` excludes `XX`, and `EX`, `PX`, `EXAT`, `PXAT`
    /// and `KEEPTTL` exclude each other.
    fn set_options(&self, request: Request<'_, '_>) -> Result<SetOptions, &'static str> {
        let mut options = SetOptions::new();
        // The unit (in milliseconds), whether the time is relative, and the
        // value as sent.
        let mut ttl: Option<(i64, bool, &[u8])> = None;
        let mut args = request.args().skip(3);
        while let Some(option) = args.next() {
            let is = |name: &[u8]| option.eq_ignore_ascii_case(name);
            let unit = if is(b"EX") {
                Some((1000, true))
            } else if is(b"PX") {
                Some((1, true))
            } else if is(b"EXAT") {
                Some((1000, false))
            } else if is(b"PXAT") {
                Some((1, false))
            } else {
                None
            };
            if let Some((unit_ms, relative)) = unit {
                // The same option may come again, and then its last value
                // counts; a different one may not.
                let other = ttl.is_some_and(|(unit, rel, _)| (unit, rel) != (unit_ms, relative));
                if other || options.expiry == SetExpiry::Keep {
                    return Err(SYNTAX);
                }
                ttl = Some((unit_ms, relative, args.next().ok_or(SYNTAX)?));
            } else if is(b"NX") && options.condition != SetCondition::IfPresent {
                options.condition = SetCondition::IfAbsent;
            } else if is(b"XX") && options.condition != SetCondition::IfAbsent {
                options.condition = SetCondition::IfPresent;
            } else if is(b"KEEPTTL") && ttl.is_none() {
                options.expiry = SetExpiry::Keep;
            } else {
                // Includes the options that are not implemented: GET, IFEQ
                // and friends.
                return Err(SYNTAX);
            }
        }
        if let Some((unit_ms, relative, amount)) = ttl {
            let deadline = self.deadline(Command::Set, amount, unit_ms, relative)?;
            options = options.expire_at(deadline);
        }
        Ok(options)
    }

    /// Turns the expiry argument of `SET`, `SETEX` or `PSETEX` into an
    /// absolute deadline. The time must be positive and must not overflow.
    fn deadline(
        &self,
        command: Command,
        amount: &[u8],
        unit_ms: i64,
        relative: bool,
    ) -> Result<u64, &'static str> {
        let amount = parse_i64(amount).ok_or(NOT_AN_INTEGER)?;
        Some(amount)
            .filter(|&amount| amount > 0)
            .and_then(|amount| amount.checked_mul(unit_ms))
            .and_then(|ms| ms.checked_add(if relative { self.now() } else { 0 }))
            .and_then(|deadline| u64::try_from(deadline).ok())
            .ok_or_else(|| invalid_expire(command))
    }

    /// `SETEX key seconds value` and `PSETEX key milliseconds value`.
    fn set_with_ttl(
        &mut self,
        command: Command,
        key: &[u8],
        amount: &[u8],
        value: &[u8],
        unit_ms: i64,
        out: &mut Vec<u8>,
    ) {
        match self.deadline(command, amount, unit_ms, true) {
            Ok(deadline) => {
                self.store_value(key, value, SetOptions::new().expire_at(deadline), out);
            }
            Err(message) => encode::error(out, message),
        }
    }

    /// Removes one key; `true` if it existed. This is one key's share of a
    /// `DEL`.
    pub fn del_key(&mut self, key: &[u8]) -> bool {
        self.store.del(key, self.now_ms)
    }

    /// Stores the pairs of an `MSET` or `MSETNX` whose keys are all of this
    /// shard, up to the first that cannot be stored. None of them is
    /// evicted for a later one.
    fn mset_pairs(&mut self, request: Request<'_, '_>) -> Result<(), StoreError> {
        self.store.begin_batch(pair_sizes(request))?;
        let mut stored = Ok(());
        let mut args = request.args().skip(1);
        while let (Ok(()), Some(key), Some(value)) = (stored, args.next(), args.next()) {
            stored = self.mset_pair(key, value);
        }
        self.store.end_batch();
        stored
    }

    /// Stores `value` at `key` without a deadline, whatever was there: one
    /// pair of an `MSET`.
    pub fn mset_pair(&mut self, key: &[u8], value: &[u8]) -> Result<(), StoreError> {
        self.store
            .set(key, value, SetOptions::new(), self.now_ms)
            .map(|_| ())
    }

    /// `true` if `key` exists. This is one key's share of an `EXISTS`.
    pub fn exists_key(&mut self, key: &[u8]) -> bool {
        self.store.expiry(key, self.now_ms) != KeyExpiry::Missing
    }

    /// Appends the value of `key` as a bulk string, or null if it is missing
    /// or holds something else than a string: one element of an `MGET`
    /// reply.
    pub fn mget_element(&mut self, key: &[u8], out: &mut Vec<u8>) {
        match self.store.get(key, self.now_ms) {
            Some(value) => encode::bulk_string(out, value),
            None => encode::null(out),
        }
    }

    /// `INCR`, `DECR`, `INCRBY` and `DECRBY`: adds `delta` to the 64-bit
    /// signed integer stored at `key`, which counts as 0 if it is missing.
    /// The key keeps its deadline.
    fn incr_by(&mut self, key: &[u8], delta: i64, out: &mut Vec<u8>) {
        let current = match self.store.get_string(key, self.now_ms) {
            Ok(None) => 0,
            Ok(Some(value)) => match parse_i64(value) {
                Some(current) => current,
                None => return encode::error(out, NOT_AN_INTEGER),
            },
            Err(_) => return encode::error(out, WRONG_TYPE),
        };
        let Some(sum) = current.checked_add(delta) else {
            return encode::error(out, "ERR increment or decrement would overflow");
        };
        let keep = SetOptions {
            condition: SetCondition::Always,
            expiry: SetExpiry::Keep,
        };
        match self
            .store
            .set(key, sum.to_string().as_bytes(), keep, self.now_ms)
        {
            Ok(_) => encode::integer(out, sum),
            Err(error) => store_error(out, error),
        }
    }

    /// `EXPIRE`, `PEXPIRE`, `EXPIREAT` and `PEXPIREAT key time [NX | XX | GT |
    /// LT]`. Replies 1 if the deadline was set and 0 if the key does not
    /// exist or the condition did not hold.
    ///
    /// Unlike `SET`, these accept a time that has already passed, zero and
    /// negative ones included: the key is deleted and the reply is 1.
    fn expire(
        &mut self,
        command: Command,
        request: Request<'_, '_>,
        unit_ms: i64,
        relative: bool,
        out: &mut Vec<u8>,
    ) {
        let key = request.get(1).unwrap_or_default();
        let (mut nx, mut xx, mut gt, mut lt) = (false, false, false, false);
        for option in request.args().skip(3) {
            if option.eq_ignore_ascii_case(b"NX") {
                nx = true;
            } else if option.eq_ignore_ascii_case(b"XX") {
                xx = true;
            } else if option.eq_ignore_ascii_case(b"GT") {
                gt = true;
            } else if option.eq_ignore_ascii_case(b"LT") {
                lt = true;
            } else {
                let mut message = String::from("ERR Unsupported option ");
                push_sanitised(&mut message, option, &mut { MAX_ECHO });
                return encode::error(out, &message);
            }
        }
        if nx && (xx || gt || lt) {
            return encode::error(
                out,
                "ERR NX and XX, GT or LT options at the same time are not compatible",
            );
        }
        if gt && lt {
            return encode::error(
                out,
                "ERR GT and LT options at the same time are not compatible",
            );
        }
        let Some(amount) = parse_i64(request.get(2).unwrap_or_default()) else {
            return encode::error(out, NOT_AN_INTEGER);
        };
        // The deadline, which may lie in the past and even before the epoch.
        let when = amount
            .checked_mul(unit_ms)
            .and_then(|ms| ms.checked_add(if relative { self.now() } else { 0 }));
        let Some(when) = when else {
            return encode::error(out, invalid_expire(command));
        };

        let current = match self.store.expiry(key, self.now_ms) {
            KeyExpiry::Missing => return encode::integer(out, 0),
            KeyExpiry::Never => None,
            KeyExpiry::At(deadline) => Some(i64::try_from(deadline).unwrap_or(i64::MAX)),
        };
        // A key without a deadline counts as one that expires infinitely
        // late: GT never holds for it, LT always does.
        let refused = match current {
            None => xx || gt,
            Some(current) => nx || (gt && when <= current) || (lt && when >= current),
        };
        if refused {
            return encode::integer(out, 0);
        }
        match u64::try_from(when) {
            Ok(deadline) if when > self.now() => {
                if let Err(error) = self
                    .store
                    .set_expiry(key, SetExpiry::At(deadline), self.now_ms)
                {
                    return store_error(out, error);
                }
            }
            // The time is up already: the key is deleted here and now.
            _ => {
                self.store.del(key, self.now_ms);
            }
        }
        encode::integer(out, 1);
    }

    /// `TTL` (`unit_ms` 1000) and `PTTL` (`unit_ms` 1): the time `key` has
    /// left, -1 if it has no deadline, -2 if it does not exist.
    fn ttl(&mut self, key: &[u8], unit_ms: i64, out: &mut Vec<u8>) {
        let expiry = self.store.expiry(key, self.now_ms);
        encode::integer(out, time_left(expiry, self.now(), unit_ms));
    }
}

/// The reply of `TTL` (`unit_ms` 1000) or `PTTL` (`unit_ms` 1) for a key
/// that expires as `expiry` says, at the time `now`.
fn time_left(expiry: KeyExpiry, now: i64, unit_ms: i64) -> i64 {
    match expiry {
        KeyExpiry::Missing => -2,
        KeyExpiry::Never => -1,
        KeyExpiry::At(deadline) => {
            let left = i64::try_from(deadline)
                .unwrap_or(i64::MAX)
                .saturating_sub(now)
                .max(0);
            if unit_ms == 1 {
                left
            } else {
                // Rounded to the nearest second, as Redis does.
                left.saturating_add(unit_ms / 2) / unit_ms
            }
        }
    }
}

fn invalid_expire(command: Command) -> &'static str {
    match command {
        Command::Set => "ERR invalid expire time in 'set' command",
        Command::Setex => "ERR invalid expire time in 'setex' command",
        Command::Psetex => "ERR invalid expire time in 'psetex' command",
        Command::Expire => "ERR invalid expire time in 'expire' command",
        Command::Pexpire => "ERR invalid expire time in 'pexpire' command",
        Command::Expireat => "ERR invalid expire time in 'expireat' command",
        Command::Pexpireat => "ERR invalid expire time in 'pexpireat' command",
        _ => "ERR invalid expire time",
    }
}

/// `HELLO [protover [SETNAME name]]`: the handshake of clients that can speak
/// RESP3. Only RESP2 is implemented, so asking for another version fails the
/// way it does on a Redis server that cannot switch, and clients fall back.
fn hello(request: Request<'_, '_>, out: &mut Vec<u8>) {
    hello_as(request, out, "master", None);
}

/// `HELLO` of a server whose role is `role`. A node of a cluster
/// (`node`: its id and the id of the leader node, 0 if it knows none) adds
/// the two to the map.
pub(crate) fn hello_as(
    request: Request<'_, '_>,
    out: &mut Vec<u8>,
    role: &str,
    node: Option<(u64, u64)>,
) {
    if let Some(version) = request.get(1) {
        match parse_i64(version) {
            Some(2) => {}
            Some(_) => {
                return encode::error(
                    out,
                    "NOPROTO sorry, this protocol version is not supported.",
                );
            }
            None => {
                return encode::error(
                    out,
                    "ERR Protocol version is not an integer or out of range",
                );
            }
        }
    }
    // The only accepted option is SETNAME, whose value is ignored: there is
    // no authentication and connections have no names.
    let mut options = request.args().skip(2);
    while let Some(option) = options.next() {
        if !option.eq_ignore_ascii_case(b"SETNAME") || options.next().is_none() {
            return encode::error(out, "ERR syntax error in HELLO");
        }
    }

    // A map, which RESP2 represents as a flat array of keys and values.
    encode::array_header(out, if node.is_some() { 18 } else { 14 });
    encode::bulk_string(out, b"server");
    encode::bulk_string(out, b"shardcoredb");
    encode::bulk_string(out, b"version");
    encode::bulk_string(out, env!("CARGO_PKG_VERSION").as_bytes());
    encode::bulk_string(out, b"proto");
    encode::integer(out, 2);
    encode::bulk_string(out, b"id");
    encode::integer(out, 0);
    encode::bulk_string(out, b"mode");
    encode::bulk_string(out, b"standalone");
    encode::bulk_string(out, b"role");
    encode::bulk_string(out, role.as_bytes());
    encode::bulk_string(out, b"modules");
    encode::array_header(out, 0);
    if let Some((id, leader)) = node {
        encode::bulk_string(out, b"node_id");
        encode::integer(out, id as i64);
        encode::bulk_string(out, b"leader_node_id");
        encode::integer(out, leader as i64);
    }
}

/// `COMMAND`, `COMMAND DOCS` and `COMMAND INFO` answer with an empty list:
/// clients ask for command metadata on connect (redis-cli uses it for hints)
/// and work without it.
fn command(request: Request<'_, '_>, out: &mut Vec<u8>) {
    match request.get(1) {
        None => encode::array_header(out, 0),
        Some(sub) if sub.eq_ignore_ascii_case(b"DOCS") || sub.eq_ignore_ascii_case(b"INFO") => {
            encode::array_header(out, 0);
        }
        Some(sub) if sub.eq_ignore_ascii_case(b"COUNT") && request.len() == 2 => {
            encode::integer(out, 0);
        }
        Some(sub) => unknown_subcommand(out, "COMMAND", sub),
    }
}

/// `CLIENT SETINFO` and `CLIENT SETNAME` are accepted and ignored: client
/// libraries send them on connect to identify themselves.
fn client(request: Request<'_, '_>, out: &mut Vec<u8>) {
    match request.get(1) {
        None => wrong_arity(out, "client"),
        Some(sub) if sub.eq_ignore_ascii_case(b"SETINFO") && request.len() == 4 => {
            encode::simple_string(out, "OK");
        }
        Some(sub) if sub.eq_ignore_ascii_case(b"SETNAME") && request.len() == 3 => {
            encode::simple_string(out, "OK");
        }
        Some(sub) => unknown_subcommand(out, "CLIENT", sub),
    }
}

pub(crate) fn wrong_arity(out: &mut Vec<u8>, command: &str) {
    encode::error(
        out,
        &format!("ERR wrong number of arguments for '{command}' command"),
    );
}

pub(crate) fn unknown_subcommand(out: &mut Vec<u8>, command: &str, sub: &[u8]) {
    unknown_subcommand_of(out, sub, &format!("Try {command} HELP."));
}

/// An unknown subcommand of a command that has no `HELP`: `has` names the
/// subcommands there are.
#[cfg_attr(not(feature = "replication"), allow(dead_code))]
pub(crate) fn unknown_subcommand_of(out: &mut Vec<u8>, sub: &[u8], has: &str) {
    let mut message = String::from("ERR unknown subcommand '");
    push_sanitised(&mut message, sub, &mut { MAX_ECHO });
    message.push_str("'. ");
    message.push_str(has);
    encode::error(out, &message);
}

/// Same wording as Redis: the command name and the first arguments, capped in
/// length.
fn unknown_command(request: Request<'_, '_>, out: &mut Vec<u8>) {
    let mut args = request.args();
    let mut message = String::from("ERR unknown command '");
    push_sanitised(&mut message, args.next().unwrap_or_default(), &mut {
        MAX_ECHO
    });
    message.push_str("', with args beginning with: ");
    let mut budget = MAX_ECHO;
    for arg in args {
        if budget == 0 {
            break;
        }
        message.push('\'');
        push_sanitised(&mut message, arg, &mut budget);
        message.push_str("' ");
    }
    encode::error(out, &message);
}

/// Most bytes of client input echoed in one part of an error message.
const MAX_ECHO: usize = 128;

/// Appends up to `budget` bytes of client input to an error message,
/// replacing everything but printable ASCII so the reply stays one clean line.
fn push_sanitised(message: &mut String, bytes: &[u8], budget: &mut usize) {
    let take = bytes.len().min(*budget);
    *budget -= take;
    message.extend(bytes[..take].iter().map(|&b| {
        if b.is_ascii_graphic() || b == b' ' {
            b as char
        } else {
            '?'
        }
    }));
}

/// Parses a decimal integer the way Redis does: the one spelling a number
/// has when printed. An optional `-`, then digits; no `+`, no blanks, no
/// leading zeros and no `-0`.
pub(crate) fn parse_i64(digits: &[u8]) -> Option<i64> {
    if digits == b"0" {
        return Some(0);
    }
    let (negative, digits) = match digits.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, digits),
    };
    if !matches!(digits.first(), Some(b'1'..=b'9')) {
        return None;
    }
    let mut value: i64 = 0;
    for &b in digits {
        if !b.is_ascii_digit() {
            return None;
        }
        // Accumulate negatively so that `i64::MIN` is representable.
        value = value.checked_mul(10)?.checked_sub(i64::from(b - b'0'))?;
    }
    if negative {
        Some(value)
    } else {
        value.checked_neg()
    }
}

#[cfg(test)]
mod tests {
    use shardcoredb_resp::{Parsed, Parser};
    use shardcoredb_storage::{HashMapStore, ShardStore};

    use super::*;

    const NOW: u64 = 1_700_000_000_000;

    fn engine() -> Engine<HashMapStore> {
        let mut engine = Engine::new(HashMapStore::new());
        engine.set_now_ms(NOW);
        engine
    }

    /// Runs one command given as separate arguments; returns the reply.
    fn run(engine: &mut Engine<HashMapStore>, argv: &[&[u8]]) -> String {
        let mut buf = Vec::new();
        encode::command(&mut buf, argv);
        let mut parser = Parser::new();
        let Parsed::Request(request) = parser.parse(&buf).unwrap() else {
            panic!("incomplete request");
        };
        let mut out = Vec::new();
        engine.execute(request, &mut out);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn ping() {
        let mut e = engine();
        assert_eq!(run(&mut e, &[b"PING"]), "+PONG\r\n");
        assert_eq!(run(&mut e, &[b"ping", b"hi"]), "$2\r\nhi\r\n");
        assert_eq!(
            run(&mut e, &[b"PING", b"a", b"b"]),
            "-ERR wrong number of arguments for 'ping' command\r\n"
        );
    }

    #[test]
    fn empty_request_gets_no_reply() {
        assert_eq!(run(&mut engine(), &[]), "");
    }

    #[test]
    fn set_get_del() {
        let mut e = engine();
        assert_eq!(run(&mut e, &[b"GET", b"k"]), "$-1\r\n");
        assert_eq!(run(&mut e, &[b"SET", b"k", b"v"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"get", b"k"]), "$1\r\nv\r\n");
        assert_eq!(run(&mut e, &[b"SeT", b"k", b""]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"GET", b"k"]), "$0\r\n\r\n");
        assert_eq!(run(&mut e, &[b"SET", b"k2", b"x"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"DEL", b"k", b"k2", b"k", b"nope"]), ":2\r\n");
        assert_eq!(run(&mut e, &[b"DEL", b"k"]), ":0\r\n");
        assert!(e.store().is_empty());
    }

    #[test]
    fn mget() {
        let mut e = engine();
        assert_eq!(run(&mut e, &[b"SET", b"a", b"1"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"SET", b"c", b""]), "+OK\r\n");
        assert_eq!(
            run(&mut e, &[b"MGET", b"a", b"b", b"c", b"a"]),
            "*4\r\n$1\r\n1\r\n$-1\r\n$0\r\n\r\n$1\r\n1\r\n"
        );
        assert_eq!(run(&mut e, &[b"mget", b"b"]), "*1\r\n$-1\r\n");
        assert_eq!(
            run(&mut e, &[b"MGET"]),
            "-ERR wrong number of arguments for 'mget' command\r\n"
        );
    }

    #[test]
    fn set_nx_and_xx() {
        let mut e = engine();
        assert_eq!(run(&mut e, &[b"SET", b"k", b"1", b"XX"]), "$-1\r\n");
        assert_eq!(run(&mut e, &[b"SET", b"k", b"1", b"NX"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"SET", b"k", b"2", b"nx"]), "$-1\r\n");
        assert_eq!(run(&mut e, &[b"GET", b"k"]), "$1\r\n1\r\n");
        assert_eq!(run(&mut e, &[b"SET", b"k", b"3", b"xx"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"GET", b"k"]), "$1\r\n3\r\n");
    }

    #[test]
    fn set_with_relative_expiry() {
        let mut e = engine();
        assert_eq!(
            run(&mut e, &[b"SET", b"lock", b"a", b"NX", b"PX", b"250"]),
            "+OK\r\n"
        );
        assert_eq!(
            run(&mut e, &[b"SET", b"lock", b"b", b"PX", b"250", b"NX"]),
            "$-1\r\n"
        );
        assert_eq!(run(&mut e, &[b"SET", b"sec", b"s", b"EX", b"2"]), "+OK\r\n");

        // Live up to and including the deadline.
        e.set_now_ms(NOW + 250);
        assert_eq!(run(&mut e, &[b"GET", b"lock"]), "$1\r\na\r\n");
        e.set_now_ms(NOW + 251);
        assert_eq!(run(&mut e, &[b"GET", b"lock"]), "$-1\r\n");
        assert_eq!(
            run(&mut e, &[b"SET", b"lock", b"b", b"NX", b"PX", b"250"]),
            "+OK\r\n"
        );

        e.set_now_ms(NOW + 2000);
        assert_eq!(run(&mut e, &[b"GET", b"sec"]), "$1\r\ns\r\n");
        e.set_now_ms(NOW + 2001);
        assert_eq!(run(&mut e, &[b"GET", b"sec"]), "$-1\r\n");
        assert_eq!(run(&mut e, &[b"DEL", b"sec"]), ":0\r\n");
    }

    #[test]
    fn set_with_absolute_expiry() {
        let mut e = engine();
        let at_ms = (NOW + 500).to_string();
        let at_s = (NOW / 1000 + 10).to_string();
        assert_eq!(
            run(&mut e, &[b"SET", b"a", b"1", b"PXAT", at_ms.as_bytes()]),
            "+OK\r\n"
        );
        assert_eq!(
            run(&mut e, &[b"SET", b"b", b"1", b"exat", at_s.as_bytes()]),
            "+OK\r\n"
        );
        // A deadline in the past: stored, and gone at once.
        assert_eq!(run(&mut e, &[b"SET", b"c", b"1", b"EXAT", b"1"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"GET", b"c"]), "$-1\r\n");

        e.set_now_ms(NOW + 501);
        assert_eq!(run(&mut e, &[b"GET", b"a"]), "$-1\r\n");
        assert_eq!(run(&mut e, &[b"GET", b"b"]), "$1\r\n1\r\n");
        e.set_now_ms(NOW + 10_001);
        assert_eq!(run(&mut e, &[b"GET", b"b"]), "$-1\r\n");
    }

    #[test]
    fn plain_set_clears_the_expiry() {
        let mut e = engine();
        assert_eq!(run(&mut e, &[b"SET", b"k", b"1", b"PX", b"10"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"SET", b"k", b"2"]), "+OK\r\n");
        e.set_now_ms(NOW + 1_000);
        assert_eq!(run(&mut e, &[b"GET", b"k"]), "$1\r\n2\r\n");
    }

    #[test]
    fn set_option_errors() {
        let mut e = engine();
        let syntax = "-ERR syntax error\r\n";
        let invalid = "-ERR invalid expire time in 'set' command\r\n";
        let not_int = "-ERR value is not an integer or out of range\r\n";
        for (options, expected) in [
            (&[&b"NX"[..], b"XX"][..], syntax),
            (&[b"XX", b"NX"], syntax),
            (&[b"EX"], syntax),
            (&[b"EX", b"1", b"PX", b"1"], syntax),
            (&[b"EX", b"1", b"EX"], syntax),
            (
                &[b"EXAT", b"99999999999", b"PXAT", b"99999999999999"],
                syntax,
            ),
            (&[b"EX", b"10", b"EX", b"abc"], not_int),
            (&[b"EX", b"10", b"EX", b"0"], invalid),
            (&[b"KEEPTTL", b"EX", b"1"], syntax),
            (&[b"PXAT", b"1", b"KEEPTTL"], syntax),
            (&[b"GET"], syntax),
            (&[b"bogus"], syntax),
            // A syntax error anywhere wins over a bad expiry value.
            (&[b"EX", b"abc", b"bogus"], syntax),
            (&[b"EX", b"0", b"NX", b"XX"], syntax),
            (&[b"EX", b"0"], invalid),
            (&[b"PX", b"-5"], invalid),
            (&[b"EX", b"9223372036854775807"], invalid),
            (&[b"PX", b"9223372036854775807"], invalid),
            (&[b"EX", b"9223372036854775"], invalid),
            (&[b"PXAT", b"0"], invalid),
            (&[b"EXAT", b"-1"], invalid),
            (&[b"EX", b"abc"], not_int),
            (&[b"EX", b"1.5"], not_int),
            (&[b"EX", b"+1"], not_int),
            (&[b"EX", b"01"], not_int),
            (&[b"PX", b"99999999999999999999"], not_int),
        ] {
            let mut argv: Vec<&[u8]> = vec![b"SET", b"k", b"v"];
            argv.extend_from_slice(options);
            assert_eq!(run(&mut e, &argv), expected, "{options:?}");
        }
        assert!(e.store().is_empty());
        assert_eq!(
            run(&mut e, &[b"SET", b"a"]),
            "-ERR wrong number of arguments for 'set' command\r\n"
        );
    }

    #[test]
    fn set_options_may_repeat_and_come_in_any_order() {
        let mut e = engine();
        assert_eq!(run(&mut e, &[b"SET", b"k", b"1", b"NX", b"nx"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"SET", b"k", b"2", b"XX", b"XX"]), "+OK\r\n");
        assert_eq!(
            run(&mut e, &[b"SET", b"k", b"3", b"EX", b"10", b"XX"]),
            "+OK\r\n"
        );
        assert_eq!(
            run(&mut e, &[b"SET", b"k", b"4", b"keepttl", b"XX", b"KEEPTTL"]),
            "+OK\r\n"
        );
        assert_eq!(run(&mut e, &[b"TTL", b"k"]), ":10\r\n");
        // Of a repeated expiry option the last value counts; the earlier
        // ones are not even checked.
        assert_eq!(
            run(
                &mut e,
                &[b"SET", b"k", b"4", b"EX", b"abc", b"EX", b"0", b"ex", b"20"]
            ),
            "+OK\r\n"
        );
        assert_eq!(run(&mut e, &[b"TTL", b"k"]), ":20\r\n");
        // The largest deadlines that fit.
        assert_eq!(
            run(
                &mut e,
                &[b"SET", b"k", b"5", b"PXAT", b"9223372036854775807"]
            ),
            "+OK\r\n"
        );
        assert_eq!(
            run(&mut e, &[b"PTTL", b"k"]),
            format!(":{}\r\n", i64::MAX - NOW as i64)
        );
        assert_eq!(
            run(&mut e, &[b"SET", b"k", b"6", b"EXAT", b"9223372036854775"]),
            "+OK\r\n"
        );
    }

    #[test]
    fn set_keepttl() {
        let mut e = engine();
        // On a new key there is nothing to keep.
        assert_eq!(run(&mut e, &[b"SET", b"k", b"1", b"KEEPTTL"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"TTL", b"k"]), ":-1\r\n");

        assert_eq!(run(&mut e, &[b"SET", b"k", b"2", b"PX", b"500"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"SET", b"k", b"3", b"KEEPTTL"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"PTTL", b"k"]), ":500\r\n");
        assert_eq!(
            run(&mut e, &[b"SET", b"k", b"4", b"NX", b"KEEPTTL"]),
            "$-1\r\n"
        );
        e.set_now_ms(NOW + 500);
        assert_eq!(run(&mut e, &[b"GET", b"k"]), "$1\r\n3\r\n");
        e.set_now_ms(NOW + 501);
        assert_eq!(run(&mut e, &[b"GET", b"k"]), "$-1\r\n");
        // The deadline of the expired key is not inherited.
        assert_eq!(run(&mut e, &[b"SET", b"k", b"5", b"KEEPTTL"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"PTTL", b"k"]), ":-1\r\n");
    }

    #[test]
    fn setex_and_psetex() {
        let mut e = engine();
        assert_eq!(run(&mut e, &[b"SETEX", b"s", b"10", b"v"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"psetex", b"p", b"1500", b"w"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"PTTL", b"s"]), ":10000\r\n");
        assert_eq!(run(&mut e, &[b"TTL", b"s"]), ":10\r\n");
        assert_eq!(run(&mut e, &[b"PTTL", b"p"]), ":1500\r\n");
        // TTL rounds to the nearest second.
        assert_eq!(run(&mut e, &[b"TTL", b"p"]), ":2\r\n");
        e.set_now_ms(NOW + 1_001);
        assert_eq!(run(&mut e, &[b"TTL", b"p"]), ":0\r\n");
        assert_eq!(run(&mut e, &[b"PTTL", b"p"]), ":499\r\n");
        // They replace the value and the deadline of an existing key.
        assert_eq!(run(&mut e, &[b"SETEX", b"p", b"100", b"x"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"GET", b"p"]), "$1\r\nx\r\n");
        assert_eq!(run(&mut e, &[b"TTL", b"p"]), ":100\r\n");
        e.set_now_ms(NOW + 10_001);
        assert_eq!(run(&mut e, &[b"GET", b"s"]), "$-1\r\n");

        for (name, lower) in [(&b"SETEX"[..], "setex"), (b"PSETEX", "psetex")] {
            let invalid = format!("-ERR invalid expire time in '{lower}' command\r\n");
            for amount in [&b"0"[..], b"-1", b"9223372036854775807"] {
                assert_eq!(run(&mut e, &[name, b"q", amount, b"v"]), invalid);
            }
            assert_eq!(
                run(&mut e, &[name, b"q", b"1x", b"v"]),
                "-ERR value is not an integer or out of range\r\n"
            );
            for argv in [&[name, b"q", b"1"][..], &[name, b"q", b"1", b"v", b"x"]] {
                assert_eq!(
                    run(&mut e, argv),
                    format!("-ERR wrong number of arguments for '{lower}' command\r\n")
                );
            }
        }
        assert_eq!(run(&mut e, &[b"EXISTS", b"q"]), ":0\r\n");
    }

    #[test]
    fn ttl_and_pttl() {
        let mut e = engine();
        assert_eq!(run(&mut e, &[b"TTL", b"k"]), ":-2\r\n");
        assert_eq!(run(&mut e, &[b"PTTL", b"k"]), ":-2\r\n");
        assert_eq!(run(&mut e, &[b"SET", b"k", b"v"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"TTL", b"k"]), ":-1\r\n");
        assert_eq!(run(&mut e, &[b"pttl", b"k"]), ":-1\r\n");
        assert_eq!(run(&mut e, &[b"PEXPIRE", b"k", b"1499"]), ":1\r\n");
        assert_eq!(run(&mut e, &[b"PTTL", b"k"]), ":1499\r\n");
        assert_eq!(run(&mut e, &[b"TTL", b"k"]), ":1\r\n");
        // The last millisecond of the key's life.
        e.set_now_ms(NOW + 1_499);
        assert_eq!(run(&mut e, &[b"PTTL", b"k"]), ":0\r\n");
        assert_eq!(run(&mut e, &[b"TTL", b"k"]), ":0\r\n");
        e.set_now_ms(NOW + 1_500);
        assert_eq!(run(&mut e, &[b"PTTL", b"k"]), ":-2\r\n");
        for argv in [&[&b"TTL"[..]][..], &[b"TTL", b"a", b"b"]] {
            assert_eq!(
                run(&mut e, argv),
                "-ERR wrong number of arguments for 'ttl' command\r\n"
            );
        }
    }

    #[test]
    fn expire_family() {
        let mut e = engine();
        // A missing key: 0, whatever the time.
        assert_eq!(run(&mut e, &[b"EXPIRE", b"k", b"10"]), ":0\r\n");
        assert_eq!(run(&mut e, &[b"PEXPIREAT", b"k", b"-1"]), ":0\r\n");

        assert_eq!(run(&mut e, &[b"SET", b"k", b"v"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"EXPIRE", b"k", b"10"]), ":1\r\n");
        assert_eq!(run(&mut e, &[b"PTTL", b"k"]), ":10000\r\n");
        assert_eq!(run(&mut e, &[b"pexpire", b"k", b"250"]), ":1\r\n");
        assert_eq!(run(&mut e, &[b"PTTL", b"k"]), ":250\r\n");
        let at_s = (NOW / 1000 + 50).to_string();
        assert_eq!(run(&mut e, &[b"EXPIREAT", b"k", at_s.as_bytes()]), ":1\r\n");
        assert_eq!(run(&mut e, &[b"PTTL", b"k"]), ":50000\r\n");
        let at_ms = (NOW + 77).to_string();
        assert_eq!(
            run(&mut e, &[b"PEXPIREAT", b"k", at_ms.as_bytes()]),
            ":1\r\n"
        );
        assert_eq!(run(&mut e, &[b"PTTL", b"k"]), ":77\r\n");
        assert_eq!(run(&mut e, &[b"GET", b"k"]), "$1\r\nv\r\n");
        e.set_now_ms(NOW + 78);
        assert_eq!(run(&mut e, &[b"GET", b"k"]), "$-1\r\n");
        assert_eq!(run(&mut e, &[b"EXPIRE", b"k", b"10"]), ":0\r\n");
    }

    #[test]
    fn expire_with_a_time_that_has_passed_deletes_the_key() {
        let mut e = engine();
        let now_ms = NOW.to_string();
        let now_s = (NOW / 1000).to_string();
        let cases: [&[&[u8]]; 8] = [
            &[b"EXPIRE", b"k", b"0"],
            &[b"EXPIRE", b"k", b"-1"],
            &[b"PEXPIRE", b"k", b"0"],
            &[b"PEXPIRE", b"k", b"-9223372036854775808"],
            &[b"EXPIREAT", b"k", b"1"],
            &[b"EXPIREAT", b"k", now_s.as_bytes()],
            // The current millisecond counts as passed.
            &[b"PEXPIREAT", b"k", now_ms.as_bytes()],
            &[b"PEXPIREAT", b"k", b"-5"],
        ];
        for argv in cases {
            assert_eq!(run(&mut e, &[b"SET", b"k", b"v"]), "+OK\r\n");
            assert_eq!(run(&mut e, argv), ":1\r\n", "{argv:?}");
            assert_eq!(run(&mut e, &[b"EXISTS", b"k"]), ":0\r\n", "{argv:?}");
            assert!(e.store().is_empty());
            assert_eq!(run(&mut e, argv), ":0\r\n", "{argv:?}");
        }
        // One millisecond from now is in the future.
        let next = (NOW + 1).to_string();
        assert_eq!(run(&mut e, &[b"SET", b"k", b"v"]), "+OK\r\n");
        assert_eq!(
            run(&mut e, &[b"PEXPIREAT", b"k", next.as_bytes()]),
            ":1\r\n"
        );
        assert_eq!(run(&mut e, &[b"PTTL", b"k"]), ":1\r\n");
    }

    #[test]
    fn expire_conditions() {
        let mut e = engine();
        let pttl = |e: &mut Engine<HashMapStore>| run(e, &[b"PTTL", b"k"]);
        assert_eq!(run(&mut e, &[b"SET", b"k", b"v"]), "+OK\r\n");

        // No deadline yet: XX and GT refuse, NX and LT accept.
        assert_eq!(run(&mut e, &[b"PEXPIRE", b"k", b"100", b"XX"]), ":0\r\n");
        assert_eq!(run(&mut e, &[b"PEXPIRE", b"k", b"100", b"GT"]), ":0\r\n");
        assert_eq!(
            run(&mut e, &[b"PEXPIRE", b"k", b"100", b"xx", b"gt"]),
            ":0\r\n"
        );
        assert_eq!(pttl(&mut e), ":-1\r\n");
        assert_eq!(run(&mut e, &[b"PEXPIRE", b"k", b"100", b"LT"]), ":1\r\n");
        assert_eq!(pttl(&mut e), ":100\r\n");
        assert_eq!(run(&mut e, &[b"PERSIST", b"k"]), ":1\r\n");
        assert_eq!(run(&mut e, &[b"PEXPIRE", b"k", b"100", b"nx"]), ":1\r\n");

        // A deadline of 100 ms: NX refuses, XX accepts, GT and LT compare.
        assert_eq!(run(&mut e, &[b"PEXPIRE", b"k", b"500", b"NX"]), ":0\r\n");
        assert_eq!(run(&mut e, &[b"PEXPIRE", b"k", b"100", b"GT"]), ":0\r\n");
        assert_eq!(run(&mut e, &[b"PEXPIRE", b"k", b"99", b"GT"]), ":0\r\n");
        assert_eq!(run(&mut e, &[b"PEXPIRE", b"k", b"100", b"LT"]), ":0\r\n");
        assert_eq!(run(&mut e, &[b"PEXPIRE", b"k", b"101", b"LT"]), ":0\r\n");
        assert_eq!(pttl(&mut e), ":100\r\n");
        assert_eq!(run(&mut e, &[b"PEXPIRE", b"k", b"101", b"GT"]), ":1\r\n");
        assert_eq!(pttl(&mut e), ":101\r\n");
        assert_eq!(
            run(&mut e, &[b"PEXPIRE", b"k", b"90", b"LT", b"XX"]),
            ":1\r\n"
        );
        assert_eq!(pttl(&mut e), ":90\r\n");
        assert_eq!(run(&mut e, &[b"EXPIRE", b"k", b"7", b"XX"]), ":1\r\n");
        assert_eq!(pttl(&mut e), ":7000\r\n");

        // A refused condition does not delete, even with a time in the past;
        // an accepted one does.
        assert_eq!(run(&mut e, &[b"PEXPIRE", b"k", b"-1", b"GT"]), ":0\r\n");
        assert_eq!(run(&mut e, &[b"EXISTS", b"k"]), ":1\r\n");
        assert_eq!(run(&mut e, &[b"PEXPIRE", b"k", b"-1", b"LT"]), ":1\r\n");
        assert_eq!(run(&mut e, &[b"EXISTS", b"k"]), ":0\r\n");
        // On a missing key the reply is 0 before any condition is looked at.
        assert_eq!(run(&mut e, &[b"PEXPIRE", b"k", b"10", b"NX"]), ":0\r\n");
    }

    #[test]
    fn expire_errors() {
        let mut e = engine();
        assert_eq!(run(&mut e, &[b"SET", b"k", b"v"]), "+OK\r\n");
        let incompatible =
            "-ERR NX and XX, GT or LT options at the same time are not compatible\r\n";
        let not_int = "-ERR value is not an integer or out of range\r\n";
        let cases: [(&[&[u8]], &str); 14] = [
            (&[b"EXPIRE", b"k", b"10", b"NX", b"XX"], incompatible),
            (&[b"EXPIRE", b"k", b"10", b"GT", b"nx"], incompatible),
            (&[b"EXPIRE", b"k", b"10", b"LT", b"NX"], incompatible),
            (
                &[b"EXPIRE", b"k", b"10", b"GT", b"LT"],
                "-ERR GT and LT options at the same time are not compatible\r\n",
            ),
            (
                &[b"EXPIRE", b"k", b"10", b"bogus"],
                "-ERR Unsupported option bogus\r\n",
            ),
            // Options are checked before the time.
            (
                &[b"EXPIRE", b"k", b"abc", b"KEEPTTL"],
                "-ERR Unsupported option KEEPTTL\r\n",
            ),
            (&[b"EXPIRE", b"k", b"abc", b"NX", b"XX"], incompatible),
            (&[b"EXPIRE", b"k", b"abc"], not_int),
            (&[b"PEXPIRE", b"k", b"1.0"], not_int),
            (&[b"EXPIREAT", b"k", b""], not_int),
            (
                &[b"EXPIRE", b"k", b"9223372036854776"],
                "-ERR invalid expire time in 'expire' command\r\n",
            ),
            (
                &[b"EXPIRE", b"k", b"-9223372036854776"],
                "-ERR invalid expire time in 'expire' command\r\n",
            ),
            (
                &[b"PEXPIRE", b"k", b"9223372036854775807"],
                "-ERR invalid expire time in 'pexpire' command\r\n",
            ),
            (
                &[b"EXPIREAT", b"k", b"9223372036854776"],
                "-ERR invalid expire time in 'expireat' command\r\n",
            ),
        ];
        for (argv, expected) in cases {
            assert_eq!(run(&mut e, argv), expected, "{argv:?}");
        }
        // Errors are reported for a missing key as well.
        assert_eq!(run(&mut e, &[b"EXPIRE", b"none", b"x"]), not_int);
        assert_eq!(run(&mut e, &[b"PTTL", b"k"]), ":-1\r\n");
        // The largest times that are accepted.
        assert_eq!(
            run(&mut e, &[b"PEXPIREAT", b"k", b"9223372036854775807"]),
            ":1\r\n"
        );
        assert_eq!(
            run(&mut e, &[b"EXPIREAT", b"k", b"9223372036854775"]),
            ":1\r\n"
        );
        assert_eq!(
            run(&mut e, &[b"EXPIRE", b"k"]),
            "-ERR wrong number of arguments for 'expire' command\r\n"
        );
    }

    #[test]
    fn persist() {
        let mut e = engine();
        assert_eq!(run(&mut e, &[b"PERSIST", b"k"]), ":0\r\n");
        assert_eq!(run(&mut e, &[b"SET", b"k", b"v"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"PERSIST", b"k"]), ":0\r\n");
        assert_eq!(run(&mut e, &[b"SET", b"k", b"v", b"PX", b"10"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"persist", b"k"]), ":1\r\n");
        assert_eq!(run(&mut e, &[b"PERSIST", b"k"]), ":0\r\n");
        e.set_now_ms(NOW + 1_000);
        assert_eq!(run(&mut e, &[b"GET", b"k"]), "$1\r\nv\r\n");
        // Too late for an expired key.
        assert_eq!(run(&mut e, &[b"PEXPIRE", b"k", b"10"]), ":1\r\n");
        e.set_now_ms(NOW + 1_011);
        assert_eq!(run(&mut e, &[b"PERSIST", b"k"]), ":0\r\n");
        assert_eq!(run(&mut e, &[b"GET", b"k"]), "$-1\r\n");
    }

    #[test]
    fn exists_counts_every_mention() {
        let mut e = engine();
        assert_eq!(run(&mut e, &[b"SET", b"a", b"1"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"SET", b"b", b"", b"PX", b"5"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"EXISTS", b"a"]), ":1\r\n");
        assert_eq!(run(&mut e, &[b"EXISTS", b"nope"]), ":0\r\n");
        assert_eq!(
            run(&mut e, &[b"exists", b"a", b"b", b"nope", b"a", b"a"]),
            ":4\r\n"
        );
        e.set_now_ms(NOW + 6);
        assert_eq!(run(&mut e, &[b"EXISTS", b"a", b"b", b"b"]), ":1\r\n");
        assert_eq!(
            run(&mut e, &[b"EXISTS"]),
            "-ERR wrong number of arguments for 'exists' command\r\n"
        );
    }

    #[test]
    fn counters() {
        let mut e = engine();
        assert_eq!(run(&mut e, &[b"INCR", b"n"]), ":1\r\n");
        assert_eq!(run(&mut e, &[b"incr", b"n"]), ":2\r\n");
        assert_eq!(run(&mut e, &[b"GET", b"n"]), "$1\r\n2\r\n");
        assert_eq!(run(&mut e, &[b"INCRBY", b"n", b"40"]), ":42\r\n");
        assert_eq!(run(&mut e, &[b"DECR", b"n"]), ":41\r\n");
        assert_eq!(run(&mut e, &[b"DECRBY", b"n", b"50"]), ":-9\r\n");
        assert_eq!(run(&mut e, &[b"INCRBY", b"n", b"-1"]), ":-10\r\n");
        assert_eq!(run(&mut e, &[b"DECRBY", b"n", b"-10"]), ":0\r\n");
        assert_eq!(run(&mut e, &[b"GET", b"n"]), "$1\r\n0\r\n");
        assert_eq!(run(&mut e, &[b"DECR", b"new"]), ":-1\r\n");
        assert_eq!(run(&mut e, &[b"DECRBY", b"new2", b"5"]), ":-5\r\n");
        // A value written by SET counts if it is spelled like a number.
        assert_eq!(run(&mut e, &[b"SET", b"n", b"-123"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"INCR", b"n"]), ":-122\r\n");
    }

    #[test]
    fn counters_keep_the_deadline() {
        let mut e = engine();
        assert_eq!(run(&mut e, &[b"SET", b"n", b"9", b"PX", b"100"]), "+OK\r\n");
        assert_eq!(run(&mut e, &[b"INCR", b"n"]), ":10\r\n");
        assert_eq!(run(&mut e, &[b"INCRBY", b"n", b"1000000"]), ":1000010\r\n");
        assert_eq!(run(&mut e, &[b"DECR", b"n"]), ":1000009\r\n");
        assert_eq!(run(&mut e, &[b"PTTL", b"n"]), ":100\r\n");
        // Once the key has expired, counting starts over, without a deadline.
        e.set_now_ms(NOW + 101);
        assert_eq!(run(&mut e, &[b"INCR", b"n"]), ":1\r\n");
        assert_eq!(run(&mut e, &[b"PTTL", b"n"]), ":-1\r\n");
    }

    #[test]
    fn counter_errors() {
        let mut e = engine();
        let not_int = "-ERR value is not an integer or out of range\r\n";
        let overflow = "-ERR increment or decrement would overflow\r\n";
        for value in [
            &b""[..],
            b"abc",
            b"1.5",
            b" 1",
            b"1 ",
            b"+1",
            b"01",
            b"-0",
            b"-",
            b"0x10",
            b"9223372036854775808",
            b"-9223372036854775809",
            b"123456789012345678901234567890",
        ] {
            assert_eq!(run(&mut e, &[b"SET", b"k", value]), "+OK\r\n");
            for argv in [
                &[&b"INCR"[..], b"k"][..],
                &[b"DECR", b"k"],
                &[b"INCRBY", b"k", b"1"],
                &[b"DECRBY", b"k", b"1"],
            ] {
                assert_eq!(run(&mut e, argv), not_int, "{argv:?} on {value:?}");
            }
            // The value is left as it was.
            assert_eq!(run(&mut e, &[b"GET", b"k"]), bulk(value));
        }
        // A bad increment, on existing and missing keys alike.
        for key in [&b"k"[..], b"none"] {
            assert_eq!(run(&mut e, &[b"INCRBY", key, b"x"]), not_int);
            assert_eq!(run(&mut e, &[b"DECRBY", key, b"1.0"]), not_int);
            assert_eq!(
                run(&mut e, &[b"DECRBY", key, b"-9223372036854775808"]),
                "-ERR decrement would overflow\r\n"
            );
        }

        assert_eq!(
            run(&mut e, &[b"SET", b"k", b"9223372036854775807"]),
            "+OK\r\n"
        );
        assert_eq!(run(&mut e, &[b"INCR", b"k"]), overflow);
        assert_eq!(run(&mut e, &[b"INCRBY", b"k", b"1"]), overflow);
        assert_eq!(run(&mut e, &[b"DECRBY", b"k", b"-1"]), overflow);
        assert_eq!(
            run(&mut e, &[b"INCRBY", b"k", b"-9223372036854775808"]),
            ":-1\r\n"
        );
        assert_eq!(
            run(&mut e, &[b"INCRBY", b"k", b"-9223372036854775807"]),
            ":-9223372036854775808\r\n"
        );
        assert_eq!(run(&mut e, &[b"DECR", b"k"]), overflow);
        assert_eq!(run(&mut e, &[b"DECRBY", b"k", b"1"]), overflow);
        assert_eq!(run(&mut e, &[b"INCRBY", b"k", b"-1"]), overflow);
        assert_eq!(
            run(&mut e, &[b"GET", b"k"]),
            "$20\r\n-9223372036854775808\r\n"
        );
        assert_eq!(
            run(&mut e, &[b"DECRBY", b"k", b"-9223372036854775807"]),
            ":-1\r\n"
        );

        for (argv, name) in [
            (&[&b"INCR"[..]][..], "incr"),
            (&[b"INCR", b"k", b"1"], "incr"),
            (&[b"DECR"], "decr"),
            (&[b"INCRBY", b"k"], "incrby"),
            (&[b"DECRBY", b"k", b"1", b"2"], "decrby"),
        ] {
            assert_eq!(
                run(&mut e, argv),
                format!("-ERR wrong number of arguments for '{name}' command\r\n")
            );
        }
    }

    #[test]
    fn sweep_removes_expired_keys() {
        let mut e = engine();
        for i in 0..100u8 {
            let ttl = if i % 2 == 0 { &b"10"[..] } else { b"1000" };
            assert_eq!(run(&mut e, &[b"SET", &[i], b"v", b"PX", ttl]), "+OK\r\n");
        }
        assert_eq!(e.sweep(1_000_000).removed, 0);
        e.set_now_ms(NOW + 11);
        assert_eq!(e.sweep(1_000_000).removed, 50);
        assert_eq!(e.store().len(), 50);
    }

    fn bulk(value: &[u8]) -> String {
        format!("${}\r\n{}\r\n", value.len(), String::from_utf8_lossy(value))
    }

    #[test]
    fn arity_errors() {
        let mut e = engine();
        for argv in [&[&b"GET"[..]][..], &[b"GET", b"a", b"b"]] {
            assert_eq!(
                run(&mut e, argv),
                "-ERR wrong number of arguments for 'get' command\r\n"
            );
        }
        assert_eq!(
            run(&mut e, &[b"DEL"]),
            "-ERR wrong number of arguments for 'del' command\r\n"
        );
        assert_eq!(
            run(&mut e, &[b"PERSIST", b"a", b"b"]),
            "-ERR wrong number of arguments for 'persist' command\r\n"
        );
    }

    #[test]
    fn commands_are_found_whatever_their_case() {
        assert_eq!(Command::parse(b"pExPiReAt"), Some(Command::Pexpireat));
        assert_eq!(Command::parse(b"get"), Some(Command::Get));
        for name in [&b""[..], b"GE", b"GETS", b"PEXPIREATX", b"G\xc3\x89T"] {
            assert_eq!(Command::parse(name), None);
        }
        assert_eq!(Command::Get.routing(2), Routing::Key);
        assert_eq!(Command::Get.routing(3), Routing::Anywhere);
        assert_eq!(Command::Del.routing(2), Routing::Key);
        assert_eq!(Command::Exists.routing(3), Routing::EachKey);
        assert_eq!(Command::Mget.routing(1), Routing::Anywhere);
        assert_eq!(Command::Ping.routing(2), Routing::Anywhere);
        assert_eq!(Command::parse(b"msetnx"), Some(Command::Msetnx));
        assert_eq!(Command::Mset.routing(3), Routing::Key);
        assert_eq!(Command::Mset.routing(5), Routing::EachKey);
        assert_eq!(Command::Mset.routing(4), Routing::Anywhere);
        assert_eq!(Command::Msetnx.routing(3), Routing::Key);
        assert_eq!(Command::Msetnx.routing(5), Routing::OneShard);
        assert_eq!(Command::Msetnx.routing(2), Routing::Anywhere);
    }

    #[test]
    fn mset_stores_every_pair_and_drops_deadlines() {
        let mut e = engine();
        assert_eq!(
            run(&mut e, &[b"SET", b"a", b"old", b"EX", b"100"]),
            "+OK\r\n"
        );
        assert_eq!(
            run(&mut e, &[b"MSET", b"a", b"1", b"b", b"2", b"a", b"3"]),
            "+OK\r\n"
        );
        // The last value of a repeated key counts; the deadline is gone.
        assert_eq!(
            run(&mut e, &[b"MGET", b"a", b"b"]),
            "*2\r\n$1\r\n3\r\n$1\r\n2\r\n"
        );
        assert_eq!(run(&mut e, &[b"TTL", b"a"]), ":-1\r\n");
        for argv in [
            &[&b"MSET"[..]][..],
            &[b"MSET", b"a"],
            &[b"mset", b"a", b"1", b"b"],
        ] {
            assert_eq!(
                run(&mut e, argv),
                "-ERR wrong number of arguments for 'mset' command\r\n"
            );
        }
    }

    #[test]
    fn msetnx_stores_all_pairs_or_none() {
        let mut e = engine();
        assert_eq!(run(&mut e, &[b"MSETNX", b"a", b"1", b"b", b"2"]), ":1\r\n");
        assert_eq!(run(&mut e, &[b"MSETNX", b"c", b"3", b"b", b"x"]), ":0\r\n");
        assert_eq!(
            run(&mut e, &[b"MGET", b"a", b"b", b"c"]),
            "*3\r\n$1\r\n1\r\n$1\r\n2\r\n$-1\r\n"
        );
        // A key that has run out does not count as present.
        assert_eq!(run(&mut e, &[b"SET", b"t", b"v", b"PX", b"10"]), "+OK\r\n");
        e.set_now_ms(NOW + 11);
        assert_eq!(run(&mut e, &[b"MSETNX", b"t", b"1", b"t", b"2"]), ":1\r\n");
        assert_eq!(run(&mut e, &[b"GET", b"t"]), "$1\r\n2\r\n");
        assert_eq!(
            run(&mut e, &[b"MSETNX", b"t", b"1", b"u"]),
            "-ERR wrong number of arguments for 'msetnx' command\r\n"
        );
    }

    #[test]
    fn hello() {
        let mut e = engine();
        let map = format!(
            "*14\r\n$6\r\nserver\r\n$11\r\nshardcoredb\r\n$7\r\nversion\r\n${}\r\n{}\r\n\
             $5\r\nproto\r\n:2\r\n$2\r\nid\r\n:0\r\n$4\r\nmode\r\n$10\r\nstandalone\r\n\
             $4\r\nrole\r\n$6\r\nmaster\r\n$7\r\nmodules\r\n*0\r\n",
            env!("CARGO_PKG_VERSION").len(),
            env!("CARGO_PKG_VERSION")
        );
        assert_eq!(run(&mut e, &[b"HELLO"]), map);
        assert_eq!(run(&mut e, &[b"hello", b"2"]), map);
        assert_eq!(run(&mut e, &[b"HELLO", b"2", b"SETNAME", b"me"]), map);
        for version in [&b"3"[..], b"1", b"4"] {
            assert_eq!(
                run(&mut e, &[b"HELLO", version]),
                "-NOPROTO sorry, this protocol version is not supported.\r\n"
            );
        }
        assert_eq!(
            run(&mut e, &[b"HELLO", b"x"]),
            "-ERR Protocol version is not an integer or out of range\r\n"
        );
        for argv in [
            &[&b"HELLO"[..], b"2", b"AUTH", b"user", b"pass"][..],
            &[b"HELLO", b"2", b"SETNAME"],
        ] {
            assert_eq!(run(&mut e, argv), "-ERR syntax error in HELLO\r\n");
        }
    }

    #[test]
    fn command_and_client_stubs() {
        let mut e = engine();
        assert_eq!(run(&mut e, &[b"COMMAND"]), "*0\r\n");
        assert_eq!(run(&mut e, &[b"COMMAND", b"DOCS"]), "*0\r\n");
        assert_eq!(run(&mut e, &[b"command", b"docs", b"get"]), "*0\r\n");
        assert_eq!(run(&mut e, &[b"COMMAND", b"INFO", b"get"]), "*0\r\n");
        assert_eq!(run(&mut e, &[b"COMMAND", b"COUNT"]), ":0\r\n");
        assert_eq!(
            run(&mut e, &[b"COMMAND", b"GETKEYS", b"get", b"k"]),
            "-ERR unknown subcommand 'GETKEYS'. Try COMMAND HELP.\r\n"
        );

        assert_eq!(
            run(&mut e, &[b"CLIENT", b"SETINFO", b"LIB-NAME", b"x"]),
            "+OK\r\n"
        );
        assert_eq!(run(&mut e, &[b"client", b"setname", b"me"]), "+OK\r\n");
        assert_eq!(
            run(&mut e, &[b"CLIENT", b"LIST"]),
            "-ERR unknown subcommand 'LIST'. Try CLIENT HELP.\r\n"
        );
        assert_eq!(
            run(&mut e, &[b"CLIENT"]),
            "-ERR wrong number of arguments for 'client' command\r\n"
        );
    }

    #[test]
    fn unknown_command_is_one_sanitised_line() {
        let mut e = engine();
        assert_eq!(
            run(&mut e, &[b"FLUSHALL", b"ASYNC"]),
            "-ERR unknown command 'FLUSHALL', with args beginning with: 'ASYNC' \r\n"
        );
        let reply = run(&mut e, &[b"X\r\n", b"a\r\nb", &[b'z'; 500], b"dropped"]);
        assert!(
            reply.starts_with("-ERR unknown command 'X??', with args beginning with: 'a??b' 'zzz")
        );
        assert!(reply.ends_with("' \r\n"));
        assert!(!reply.contains("dropped"));
        assert_eq!(reply.matches('\r').count(), 1);
        assert!(reply.len() < 256);
    }

    #[test]
    fn integer_parsing() {
        assert_eq!(parse_i64(b"0"), Some(0));
        assert_eq!(parse_i64(b"-12"), Some(-12));
        assert_eq!(parse_i64(b"9223372036854775807"), Some(i64::MAX));
        assert_eq!(parse_i64(b"-9223372036854775808"), Some(i64::MIN));
        assert_eq!(parse_i64(b"9223372036854775808"), None);
        assert_eq!(parse_i64(b"-1"), Some(-1));
        assert_eq!(parse_i64(b"100"), Some(100));
        assert_eq!(parse_i64(b"-9223372036854775809"), None);
        for bad in [
            &b""[..],
            b"-",
            b"+1",
            b"1 ",
            b" 1",
            b"1.0",
            b"0x10",
            b"00",
            b"01",
            b"-0",
            b"-01",
            b"--1",
            b"1-",
        ] {
            assert_eq!(parse_i64(bad), None);
        }
    }
}
