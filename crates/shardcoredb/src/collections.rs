//! The commands on collections, so far hashes (`HSET`, `HSETNX`, `HGET`,
//! `HMGET`, `HGETALL`, `HDEL`, `HEXISTS`, `HLEN`, `HKEYS`, `HVALS`,
//! `HSTRLEN` and `HINCRBY`), sets (`SADD`, `SREM`, `SISMEMBER`, `SCARD`
//! and `SMEMBERS`), lists (`LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`,
//! `LLEN` and `LINDEX`) and sorted sets, which are in [`sorted`]; and `TYPE`.
//!
//! Each of them has one key, so each is executed as a whole by the shard
//! that owns it, like the commands in [`command`](crate::command), from
//! which these are kept apart only to keep both files readable. Replies and
//! errors are those of Redis in RESP2. Where they differ:
//!
//! * `HSET` stores all of its fields or, if there is no memory for all of
//!   them, none; and so do `SADD`, `LPUSH`, `RPUSH` and `ZADD` with what
//!   they add.
//! * A reply that alone exceeds the hard limit of the output buffer is an
//!   error instead ([`Engine::set_reply_limit`]): it would cost the client
//!   its connection, and the server the work and the memory of building it.
//!   `LPOP` and `RPOP` then take nothing.
//!
//! A server that replicates its shards (`--peers`) refuses these commands
//! ([`CollectionCommand::refuse`]).

mod sorted;

use std::ops::ControlFlow;

use shardcoredb_resp::{Request, encode};
use shardcoredb_storage::{CollectionError, Element, ElementBuffer, End, KeyType};

use crate::command::{Engine, NOT_AN_INTEGER, parse_i64, store_error};
use crate::dispatch::ServerStore;

pub(crate) const WRONG_TYPE: &str =
    "WRONGTYPE Operation against a key holding the wrong kind of value";

/// The commands of this module.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CollectionCommand {
    Type,
    Hset,
    Hsetnx,
    Hget,
    Hmget,
    Hgetall,
    Hdel,
    Hexists,
    Hlen,
    Hkeys,
    Hvals,
    Hstrlen,
    Hincrby,
    Sadd,
    Srem,
    Sismember,
    Scard,
    Smembers,
    Lpush,
    Rpush,
    Lpop,
    Rpop,
    Lrange,
    Llen,
    Lindex,
    Zadd,
    Zincrby,
    Zrem,
    Zscore,
    Zrank,
    Zcard,
    Zrange,
}

impl CollectionCommand {
    #[cfg(test)]
    pub(crate) const ALL: [Self; 32] = [
        Self::Type,
        Self::Hset,
        Self::Hsetnx,
        Self::Hget,
        Self::Hmget,
        Self::Hgetall,
        Self::Hdel,
        Self::Hexists,
        Self::Hlen,
        Self::Hkeys,
        Self::Hvals,
        Self::Hstrlen,
        Self::Hincrby,
        Self::Sadd,
        Self::Srem,
        Self::Sismember,
        Self::Scard,
        Self::Smembers,
        Self::Lpush,
        Self::Rpush,
        Self::Lpop,
        Self::Rpop,
        Self::Lrange,
        Self::Llen,
        Self::Lindex,
        Self::Zadd,
        Self::Zincrby,
        Self::Zrem,
        Self::Zscore,
        Self::Zrank,
        Self::Zcard,
        Self::Zrange,
    ];

    /// Looks a command up by its name in upper case.
    pub(crate) fn parse(upper: &[u8]) -> Option<Self> {
        Some(match upper {
            b"TYPE" => Self::Type,
            b"HSET" => Self::Hset,
            b"HSETNX" => Self::Hsetnx,
            b"HGET" => Self::Hget,
            b"HMGET" => Self::Hmget,
            b"HGETALL" => Self::Hgetall,
            b"HDEL" => Self::Hdel,
            b"HEXISTS" => Self::Hexists,
            b"HLEN" => Self::Hlen,
            b"HKEYS" => Self::Hkeys,
            b"HVALS" => Self::Hvals,
            b"HSTRLEN" => Self::Hstrlen,
            b"HINCRBY" => Self::Hincrby,
            b"SADD" => Self::Sadd,
            b"SREM" => Self::Srem,
            b"SISMEMBER" => Self::Sismember,
            b"SCARD" => Self::Scard,
            b"SMEMBERS" => Self::Smembers,
            b"LPUSH" => Self::Lpush,
            b"RPUSH" => Self::Rpush,
            b"LPOP" => Self::Lpop,
            b"RPOP" => Self::Rpop,
            b"LRANGE" => Self::Lrange,
            b"LLEN" => Self::Llen,
            b"LINDEX" => Self::Lindex,
            b"ZADD" => Self::Zadd,
            b"ZINCRBY" => Self::Zincrby,
            b"ZREM" => Self::Zrem,
            b"ZSCORE" => Self::Zscore,
            b"ZRANK" => Self::Zrank,
            b"ZCARD" => Self::Zcard,
            b"ZRANGE" => Self::Zrange,
            _ => return None,
        })
    }

    /// The name used in error messages.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Type => "type",
            Self::Hset => "hset",
            Self::Hsetnx => "hsetnx",
            Self::Hget => "hget",
            Self::Hmget => "hmget",
            Self::Hgetall => "hgetall",
            Self::Hdel => "hdel",
            Self::Hexists => "hexists",
            Self::Hlen => "hlen",
            Self::Hkeys => "hkeys",
            Self::Hvals => "hvals",
            Self::Hstrlen => "hstrlen",
            Self::Hincrby => "hincrby",
            Self::Sadd => "sadd",
            Self::Srem => "srem",
            Self::Sismember => "sismember",
            Self::Scard => "scard",
            Self::Smembers => "smembers",
            Self::Lpush => "lpush",
            Self::Rpush => "rpush",
            Self::Lpop => "lpop",
            Self::Rpop => "rpop",
            Self::Lrange => "lrange",
            Self::Llen => "llen",
            Self::Lindex => "lindex",
            Self::Zadd => "zadd",
            Self::Zincrby => "zincrby",
            Self::Zrem => "zrem",
            Self::Zscore => "zscore",
            Self::Zrank => "zrank",
            Self::Zcard => "zcard",
            Self::Zrange => "zrange",
        }
    }

    pub(crate) fn is_read(self) -> bool {
        !matches!(
            self,
            Self::Hset
                | Self::Hsetnx
                | Self::Hdel
                | Self::Hincrby
                | Self::Sadd
                | Self::Srem
                | Self::Lpush
                | Self::Rpush
                | Self::Lpop
                | Self::Rpop
                | Self::Zadd
                | Self::Zincrby
                | Self::Zrem
        )
    }

    /// `true` if a request of `args` arguments (the name included) has an
    /// acceptable number of them.
    pub(crate) fn arity_ok(self, args: usize) -> bool {
        match self {
            Self::Type | Self::Hgetall | Self::Hlen | Self::Hkeys | Self::Hvals => args == 2,
            Self::Scard | Self::Smembers | Self::Llen => args == 2,
            Self::Hget | Self::Hexists | Self::Hstrlen | Self::Sismember => args == 3,
            Self::Lindex => args == 3,
            // With a count or without one.
            Self::Lpop | Self::Rpop => args == 2 || args == 3,
            Self::Hsetnx | Self::Hincrby | Self::Lrange => args == 4,
            Self::Hmget | Self::Hdel | Self::Sadd | Self::Srem => args >= 3,
            Self::Lpush | Self::Rpush | Self::Zrem => args >= 3,
            Self::Zcard => args == 2,
            Self::Zscore => args == 3,
            // With the score or without it.
            Self::Zrank => args == 3 || args == 4,
            Self::Zincrby => args == 4,
            // And options.
            Self::Zadd | Self::Zrange => args >= 4,
            // The key, and pairs of field and value.
            Self::Hset => args >= 4 && args.is_multiple_of(2),
        }
    }

    /// What the command takes from the
    /// [free bytes](ServerStore::free_bytes) of `store` at most.
    pub(crate) fn need<S: ServerStore>(
        self,
        request: Request<'_, '_>,
        store: &S,
        now_ms: u64,
    ) -> usize {
        let arg = |index| request.get(index).unwrap_or_default();
        if !self.arity_ok(request.len()) {
            return 0;
        }
        match self {
            Self::Hset | Self::Hsetnx => {
                let pairs = pairs_of(request);
                with_slice(pairs, Default::default(), |pairs| {
                    store.hash_set_need(arg(1), pairs, now_ms)
                })
            }
            // It stores at most the 20 digits of an integer.
            Self::Hincrby => store.hash_set_need(arg(1), &[(arg(2), &[b'0'; 20])], now_ms),
            Self::Sadd => {
                let members = (2..request.len()).map(arg);
                with_slice(members, Default::default(), |members| {
                    store.set_add_need(arg(1), members, now_ms)
                })
            }
            Self::Lpush | Self::Rpush => {
                let elements = (2..request.len()).map(arg);
                with_slice(elements, Default::default(), |elements| {
                    store.list_push_need(arg(1), self.end(), elements, now_ms)
                })
            }
            Self::Zadd | Self::Zincrby => {
                with_slice(self.scored(request), Default::default(), |members| {
                    store.sorted_add_need(arg(1), members, now_ms)
                })
            }
            // Removing fields, members or elements takes nothing.
            _ => 0,
        }
    }

    /// The pairs of field and value the command stores at most, if it is one
    /// that stores any.
    pub(crate) fn stored<'a>(
        self,
        request: Request<'_, 'a>,
    ) -> impl Iterator<Item = (&'a [u8], &'a [u8])> {
        let pairs = match self {
            Self::Hset | Self::Hsetnx => request.len() / 2 - 1,
            Self::Hincrby => 1,
            _ => 0,
        };
        let number = (self == Self::Hincrby).then_some(&[b'0'; 20][..]);
        pairs_of(request)
            .take(pairs)
            .map(move |(field, value)| (field, number.unwrap_or(value)))
    }

    /// The members the command adds to a set, if it is one that adds any.
    pub(crate) fn added<'a>(self, request: Request<'_, 'a>) -> impl Iterator<Item = &'a [u8]> {
        let members = if self == Self::Sadd { usize::MAX } else { 0 };
        request.args().skip(2).take(members)
    }

    /// The elements the command adds to a list, if it is one that adds any,
    /// each with the end it is added at.
    pub(crate) fn pushed<'a>(
        self,
        request: Request<'_, 'a>,
    ) -> impl Iterator<Item = (End, &'a [u8])> {
        let pushes = matches!(self, Self::Lpush | Self::Rpush);
        let elements = if pushes { usize::MAX } else { 0 };
        request
            .args()
            .skip(2)
            .take(elements)
            .map(move |element| (self.end(), element))
    }

    /// The end of the list a command works on.
    fn end(self) -> End {
        match self {
            Self::Lpush | Self::Lpop => End::Front,
            _ => End::Back,
        }
    }

    /// The reply on a server that replicates its shards: neither its log
    /// nor its snapshots know collections.
    #[cfg_attr(not(feature = "replication"), allow(dead_code))]
    pub(crate) fn refuse(self, out: &mut Vec<u8>) {
        encode::error(
            out,
            &format!(
                "ERR '{}' is not supported on a server started with --peers",
                self.name()
            ),
        );
    }
}

/// Arguments of a command up to this many are passed on without a heap
/// allocation.
const FEW: usize = 8;

/// Calls `run` with the items of an iterator as a slice.
fn with_slice<T: Copy, R>(
    items: impl ExactSizeIterator<Item = T>,
    empty: T,
    run: impl FnOnce(&[T]) -> R,
) -> R {
    let len = items.len();
    if len > FEW {
        return run(&items.collect::<Vec<_>>());
    }
    let mut few = [empty; FEW];
    for (slot, item) in few.iter_mut().zip(items) {
        *slot = item;
    }
    run(&few[..len])
}

/// The pairs of field and value of an `HSET`.
fn pairs_of<'a>(request: Request<'_, 'a>) -> impl ExactSizeIterator<Item = (&'a [u8], &'a [u8])> {
    let arg = move |index| request.get(index).unwrap_or_default();
    (2..request.len())
        .step_by(2)
        .map(move |at| (arg(at), arg(at + 1)))
}

/// Appends an element as a bulk string.
fn bulk(out: &mut Vec<u8>, element: Element<'_>) {
    encode::bulk_string(out, element.bytes(&mut ElementBuffer::default()));
}

/// The least a bulk string takes on top of its bytes: `$0\r\n\r\n`.
const BULK_OVERHEAD: usize = 6;

/// The most it can take: 20 digits say how long it is.
const BULK_MOST: usize = BULK_OVERHEAD + 19;

/// The elements from `start` to `stop` of a list of `len`, both included and
/// counted from the end if they are negative: the first, and how many.
fn range_of(start: i64, stop: i64, len: usize) -> (usize, usize) {
    // (Longer lists than this there are not.)
    let signed = len as i64;
    let from_start = |index: i64| match index < 0 {
        true => index.saturating_add(signed),
        false => index,
    };
    let (start, stop) = (from_start(start).max(0), from_start(stop).min(signed - 1));
    if start > stop {
        return (0, 0);
    }
    (start as usize, (stop - start + 1) as usize)
}

/// Which parts of the fields of a hash a reply lists.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Listed {
    Fields,
    Values,
    Both,
}

impl<S: ServerStore> Engine<S> {
    /// Sets the size above which a connection is closed for the replies it
    /// holds, 0 for no limit. A reply that lists the contents of a
    /// collection and would be longer is an error instead. Of the replies
    /// of an `MGET` or a transaction nothing more is kept once they are
    /// longer, and the connection is closed.
    pub fn set_reply_limit(&mut self, bytes: usize) {
        self.reply_limit = bytes;
    }

    /// Executes a command whose number of arguments is acceptable.
    pub(crate) fn execute_collection(
        &mut self,
        command: CollectionCommand,
        request: Request<'_, '_>,
        out: &mut Vec<u8>,
    ) {
        let arg = |index| request.get(index).unwrap_or_default();
        let (key, now_ms) = (arg(1), self.now_ms);
        match command {
            CollectionCommand::Type => {
                let name = match self.store.key_type(key, now_ms) {
                    None => "none",
                    Some(KeyType::String) => "string",
                    Some(KeyType::Hash) => "hash",
                    Some(KeyType::Set) => "set",
                    Some(KeyType::List) => "list",
                    Some(KeyType::SortedSet) => "zset",
                };
                encode::simple_string(out, name);
            }
            CollectionCommand::Hset => {
                let pairs = pairs_of(request);
                let store = &mut self.store;
                let answer = with_slice(pairs, Default::default(), |pairs| {
                    store.hash_set(key, pairs, false, now_ms)
                });
                match answer {
                    Ok(added) => encode::integer(out, added as i64),
                    Err(error) => collection_error(out, error),
                }
            }
            CollectionCommand::Hsetnx => {
                match self.store.hash_set(key, &[(arg(2), arg(3))], true, now_ms) {
                    Ok(added) => encode::integer(out, added as i64),
                    Err(error) => collection_error(out, error),
                }
            }
            CollectionCommand::Hget => {
                let start = out.len();
                let answer = self.store.hash_get(key, &[arg(2)], now_ms, &mut |value| {
                    match value {
                        Some(value) => bulk(out, value),
                        None => encode::null(out),
                    }
                    ControlFlow::Continue(())
                });
                debug_assert!(answer.is_ok() || out.len() == start);
                if answer.is_err() {
                    encode::error(out, WRONG_TYPE);
                }
            }
            CollectionCommand::Hmget => self.hmget(key, request, out),
            CollectionCommand::Hgetall => self.list_hash(key, Listed::Both, out),
            CollectionCommand::Hkeys => self.list_hash(key, Listed::Fields, out),
            CollectionCommand::Hvals => self.list_hash(key, Listed::Values, out),
            CollectionCommand::Hdel => {
                let fields = (2..request.len()).map(arg);
                let store = &mut self.store;
                let answer = with_slice(fields, Default::default(), |fields| {
                    store.hash_del(key, fields, now_ms)
                });
                match answer {
                    Ok(removed) => encode::integer(out, removed as i64),
                    Err(_) => encode::error(out, WRONG_TYPE),
                }
            }
            CollectionCommand::Hexists | CollectionCommand::Hstrlen => {
                let mut len = None;
                let answer = self.store.hash_get(key, &[arg(2)], now_ms, &mut |value| {
                    len = value.map(|value| value.text_len());
                    ControlFlow::Continue(())
                });
                match answer {
                    Ok(()) if command == CollectionCommand::Hexists => {
                        encode::integer(out, i64::from(len.is_some()));
                    }
                    Ok(()) => encode::integer(out, len.unwrap_or(0) as i64),
                    Err(_) => encode::error(out, WRONG_TYPE),
                }
            }
            CollectionCommand::Hlen => match self.store.hash_size(key, now_ms) {
                Ok(size) => encode::integer(out, size.fields as i64),
                Err(_) => encode::error(out, WRONG_TYPE),
            },
            CollectionCommand::Hincrby => self.hincrby(key, arg(2), arg(3), out),
            CollectionCommand::Sadd => {
                let members = (2..request.len()).map(arg);
                let store = &mut self.store;
                let answer = with_slice(members, Default::default(), |members| {
                    store.set_add(key, members, now_ms)
                });
                match answer {
                    Ok(added) => encode::integer(out, added as i64),
                    Err(error) => collection_error(out, error),
                }
            }
            CollectionCommand::Srem => {
                let members = (2..request.len()).map(arg);
                let store = &mut self.store;
                let answer = with_slice(members, Default::default(), |members| {
                    store.set_remove(key, members, now_ms)
                });
                match answer {
                    Ok(removed) => encode::integer(out, removed as i64),
                    Err(_) => encode::error(out, WRONG_TYPE),
                }
            }
            CollectionCommand::Sismember => match self.store.set_has(key, arg(2), now_ms) {
                Ok(there) => encode::integer(out, i64::from(there)),
                Err(_) => encode::error(out, WRONG_TYPE),
            },
            CollectionCommand::Scard => match self.store.set_size(key, now_ms) {
                Ok(size) => encode::integer(out, size.members as i64),
                Err(_) => encode::error(out, WRONG_TYPE),
            },
            CollectionCommand::Smembers => self.smembers(key, out),
            CollectionCommand::Lpush | CollectionCommand::Rpush => {
                let elements = (2..request.len()).map(arg);
                let store = &mut self.store;
                let answer = with_slice(elements, Default::default(), |elements| {
                    store.list_push(key, command.end(), elements, now_ms)
                });
                match answer {
                    Ok(len) => encode::integer(out, len as i64),
                    Err(error) => collection_error(out, error),
                }
            }
            CollectionCommand::Lpop | CollectionCommand::Rpop if request.len() == 2 => {
                let answer = self
                    .store
                    .list_pop(key, command.end(), 1, now_ms, &mut |element| {
                        bulk(out, element);
                    });
                match answer {
                    Ok(0) => encode::null(out),
                    Ok(_) => {}
                    Err(_) => encode::error(out, WRONG_TYPE),
                }
            }
            CollectionCommand::Lpop | CollectionCommand::Rpop => {
                self.pop_many(key, command.end(), arg(2), out);
            }
            CollectionCommand::Lrange => self.lrange(key, arg(2), arg(3), out),
            CollectionCommand::Llen => match self.store.list_size(key, now_ms) {
                Ok(size) => encode::integer(out, size.elements as i64),
                Err(_) => encode::error(out, WRONG_TYPE),
            },
            CollectionCommand::Lindex => self.lindex(key, arg(2), out),
            CollectionCommand::Zadd | CollectionCommand::Zincrby => {
                self.zadd(command, request, out);
            }
            CollectionCommand::Zrem => self.zrem(request, out),
            CollectionCommand::Zscore => self.zscore(key, arg(2), out),
            CollectionCommand::Zrank => self.zrank(request, out),
            CollectionCommand::Zcard => self.zcard(key, out),
            CollectionCommand::Zrange => self.zrange(request, out),
        }
    }

    /// `HMGET key field [field ...]`.
    fn hmget(&mut self, key: &[u8], request: Request<'_, '_>, out: &mut Vec<u8>) {
        let start = out.len();
        let limit = self.limit();
        let fields = (2..request.len()).map(|at| request.get(at).unwrap_or_default());
        let (store, now_ms) = (&mut self.store, self.now_ms);
        encode::array_header(out, request.len() - 2);
        let answer = with_slice(fields, Default::default(), |fields| {
            store.hash_get(key, fields, now_ms, &mut |value| {
                match value {
                    Some(value) => bulk(out, value),
                    None => encode::null(out),
                }
                within(out.len() - start, limit)
            })
        });
        if answer.is_err() {
            out.truncate(start);
            encode::error(out, WRONG_TYPE);
        } else if out.len() - start > limit {
            self.too_long(start, out);
        }
    }

    /// `HGETALL`, `HKEYS` and `HVALS`.
    fn list_hash(&mut self, key: &[u8], listed: Listed, out: &mut Vec<u8>) {
        let start = out.len();
        let limit = self.limit();
        let Ok(size) = self.store.hash_size(key, self.now_ms) else {
            return encode::error(out, WRONG_TYPE);
        };
        let (elements, bytes) = match listed {
            Listed::Fields => (size.fields, size.field_bytes),
            Listed::Values => (size.fields, size.value_bytes),
            Listed::Both => (2 * size.fields, size.field_bytes + size.value_bytes),
        };
        if !self.begin_list(elements, bytes, out) {
            return;
        }
        // It is a hash or nothing: the size has just been asked for.
        let _ = self.store.hash_each(key, self.now_ms, &mut |field, value| {
            if listed != Listed::Values {
                bulk(out, field);
            }
            if listed != Listed::Fields {
                bulk(out, value);
            }
            within(out.len() - start, limit)
        });
        if out.len() - start > limit {
            self.too_long(start, out);
        }
    }

    /// `SMEMBERS key`.
    fn smembers(&mut self, key: &[u8], out: &mut Vec<u8>) {
        let start = out.len();
        let limit = self.limit();
        let Ok(size) = self.store.set_size(key, self.now_ms) else {
            return encode::error(out, WRONG_TYPE);
        };
        if !self.begin_list(size.members, size.bytes, out) {
            return;
        }
        // It is a set or nothing: the size has just been asked for.
        let _ = self.store.set_each(key, self.now_ms, &mut |member| {
            bulk(out, member);
            within(out.len() - start, limit)
        });
        if out.len() - start > limit {
            self.too_long(start, out);
        }
    }

    /// `LPOP key count` and `RPOP key count`.
    fn pop_many(&mut self, key: &[u8], end: End, count: &[u8], out: &mut Vec<u8>) {
        let count = match parse_i64(count).map(usize::try_from) {
            Some(Ok(count)) => count,
            _ => return encode::error(out, "ERR value is out of range, must be positive"),
        };
        let (limit, now_ms) = (self.limit(), self.now_ms);
        let size = match self.store.list_size(key, now_ms) {
            Ok(size) => size,
            Err(_) => return encode::error(out, WRONG_TYPE),
        };
        if size.elements == 0 {
            return encode::null_array(out);
        }
        let count = count.min(size.elements);
        // What is taken cannot be put back: the reply has to be known to
        // fit. It is only measured if the list is so long that it may not.
        if size.bytes + BULK_MOST * (count + 1) > limit {
            let from = match end {
                End::Front => 0,
                End::Back => size.elements - count,
            };
            let mut header = Vec::new();
            encode::array_header(&mut header, count);
            let mut len = header.len();
            // It is a list: the size has just been asked for.
            let _ = self
                .store
                .list_range(key, from, count, now_ms, &mut |element| {
                    let text = element.text_len();
                    let digits = text.checked_ilog10().unwrap_or(0) as usize;
                    len += text + digits + BULK_OVERHEAD;
                    within(len, limit)
                });
            if len > limit {
                return self.too_long(out.len(), out);
            }
        }
        encode::array_header(out, count);
        let _ = self
            .store
            .list_pop(key, end, count, now_ms, &mut |element| {
                bulk(out, element);
            });
    }

    /// `LRANGE key start stop`.
    fn lrange(&mut self, key: &[u8], start: &[u8], stop: &[u8], out: &mut Vec<u8>) {
        let (Some(first), Some(last)) = (parse_i64(start), parse_i64(stop)) else {
            return encode::error(out, NOT_AN_INTEGER);
        };
        let start = out.len();
        let (limit, now_ms) = (self.limit(), self.now_ms);
        let size = match self.store.list_size(key, now_ms) {
            Ok(size) => size,
            Err(_) => return encode::error(out, WRONG_TYPE),
        };
        let (from, count) = range_of(first, last, size.elements);
        // How long the elements are is known of the whole list only.
        let bytes = if count == size.elements {
            size.bytes
        } else {
            0
        };
        if !self.begin_list(count, bytes, out) {
            return;
        }
        // It is a list or nothing: the size has just been asked for.
        let _ = self
            .store
            .list_range(key, from, count, now_ms, &mut |element| {
                bulk(out, element);
                within(out.len() - start, limit)
            });
        if out.len() - start > limit {
            self.too_long(start, out);
        }
    }

    /// `LINDEX key index`.
    fn lindex(&mut self, key: &[u8], index: &[u8], out: &mut Vec<u8>) {
        let now_ms = self.now_ms;
        let len = match self.store.list_size(key, now_ms) {
            Ok(size) => size.elements,
            Err(_) => return encode::error(out, WRONG_TYPE),
        };
        // As in Redis the key is looked at before the index.
        if len == 0 {
            return encode::null(out);
        }
        let Some(index) = parse_i64(index) else {
            return encode::error(out, NOT_AN_INTEGER);
        };
        let (from, count) = range_of(index, index, len);
        if count == 0 {
            return encode::null(out);
        }
        let _ = self.store.list_range(key, from, 1, now_ms, &mut |element| {
            bulk(out, element);
            ControlFlow::Continue(())
        });
    }

    /// Begins a reply of `elements` strings of `bytes` bytes in all, or
    /// answers with an error, and returns `false`, if it is sure to exceed
    /// the limit.
    fn begin_list(&self, elements: usize, bytes: usize, out: &mut Vec<u8>) -> bool {
        // The least the reply can take. It takes a digit or more on top for
        // each element of ten bytes or more; what that amounts to shows
        // while it is built.
        let least = bytes + BULK_OVERHEAD * elements;
        if least > self.limit() {
            self.too_long(out.len(), out);
            return false;
        }
        out.reserve(least + elements);
        encode::array_header(out, elements);
        true
    }

    /// See [`set_reply_limit`](Self::set_reply_limit).
    pub(crate) fn limit(&self) -> usize {
        match self.reply_limit {
            0 => usize::MAX,
            limit => limit,
        }
    }

    /// Replaces the reply from `start` on with the error for one that is
    /// longer than the limit.
    #[cold]
    fn too_long(&self, start: usize, out: &mut Vec<u8>) {
        out.truncate(start);
        // What was reserved for the reply is not needed for the error.
        out.shrink_to(start + 1024);
        encode::error(
            out,
            &format!(
                "ERR the reply is longer than the hard limit of the output buffer, {} bytes",
                self.reply_limit
            ),
        );
    }

    /// `HINCRBY key field increment`: adds to the 64-bit signed integer in
    /// a field, which counts as 0 if it is missing.
    fn hincrby(&mut self, key: &[u8], field: &[u8], delta: &[u8], out: &mut Vec<u8>) {
        let Some(delta) = parse_i64(delta) else {
            return encode::error(out, NOT_AN_INTEGER);
        };
        let mut current = Some(0);
        let answer = self
            .store
            .hash_get(key, &[field], self.now_ms, &mut |value| {
                if let Some(value) = value {
                    current = value.as_int();
                }
                ControlFlow::Continue(())
            });
        if answer.is_err() {
            return encode::error(out, WRONG_TYPE);
        }
        let Some(current) = current else {
            return encode::error(out, "ERR hash value is not an integer");
        };
        let Some(sum) = current.checked_add(delta) else {
            return encode::error(out, "ERR increment or decrement would overflow");
        };
        let mut digits = ElementBuffer::default();
        let sum_element = Element::Int(sum);
        let value = sum_element.bytes(&mut digits);
        match self
            .store
            .hash_set(key, &[(field, value)], false, self.now_ms)
        {
            Ok(_) => encode::integer(out, sum),
            Err(error) => collection_error(out, error),
        }
    }
}

fn within(len: usize, limit: usize) -> ControlFlow<()> {
    if len > limit {
        ControlFlow::Break(())
    } else {
        ControlFlow::Continue(())
    }
}

fn collection_error(out: &mut Vec<u8>, error: CollectionError) {
    match error {
        CollectionError::WrongType => encode::error(out, WRONG_TYPE),
        CollectionError::Store(error) => store_error(out, error),
    }
}

#[cfg(test)]
mod tests {
    use shardcoredb_resp::{Parsed, Parser};
    use shardcoredb_storage::{HashMapStore, SetOptions, ShardStore, StoreError};

    use super::*;
    use crate::command::Command;

    const NOW: u64 = 1_700_000_000_000;

    /// Runs one command, given as words, on both stores: the model, and the
    /// storage engine, whose replies must be the same but for the order of
    /// fields and members. Returns the reply of the first.
    pub(super) struct Both {
        pub(super) model: Engine<HashMapStore>,
        pub(super) real: Engine<shardcoredb_storage::Engine>,
    }

    impl Both {
        pub(super) fn new() -> Self {
            let mut both = Self {
                model: Engine::new(HashMapStore::new()),
                real: Engine::new(shardcoredb_storage::Engine::new()),
            };
            both.at(NOW);
            both
        }

        fn at(&mut self, now_ms: u64) {
            self.model.set_now_ms(now_ms);
            self.real.set_now_ms(now_ms);
        }

        pub(super) fn run(&mut self, command: &str) -> String {
            let argv: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
            let model = run(&mut self.model, &argv);
            let real = run(&mut self.real, &argv);
            let sorted = |reply: &str| {
                let mut lines: Vec<String> = reply.lines().map(str::to_owned).collect();
                lines.sort();
                lines
            };
            // The commands on lists and on sorted sets answer in an order.
            match command.as_bytes()[0].to_ascii_uppercase() {
                b'L' | b'R' | b'Z' => assert_eq!(model, real, "{command}"),
                _ => assert_eq!(sorted(&model), sorted(&real), "{command}"),
            }
            model
        }
    }

    fn run<S: ServerStore>(engine: &mut Engine<S>, argv: &[&[u8]]) -> String {
        let mut buf = Vec::new();
        encode::command(&mut buf, argv.iter().copied());
        let mut parser = Parser::new();
        let Parsed::Request(request) = parser.parse(&buf).unwrap() else {
            panic!("incomplete request");
        };
        let mut out = Vec::new();
        engine.execute(request, &mut out);
        String::from_utf8(out).unwrap()
    }

    pub(super) const WRONG: &str =
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

    #[test]
    fn fields_are_set_read_and_removed() {
        let mut e = Both::new();
        assert_eq!(e.run("TYPE h"), "+none\r\n");
        assert_eq!(e.run("HSET h a 1 b two"), ":2\r\n");
        assert_eq!(e.run("hset h b 2 c 3 c 4"), ":1\r\n");
        assert_eq!(e.run("TYPE h"), "+hash\r\n");
        assert_eq!(e.run("HGET h b"), "$1\r\n2\r\n");
        assert_eq!(e.run("HGET h d"), "$-1\r\n");
        assert_eq!(e.run("HGET none d"), "$-1\r\n");
        assert_eq!(
            e.run("HMGET h c d a"),
            "*3\r\n$1\r\n4\r\n$-1\r\n$1\r\n1\r\n"
        );
        assert_eq!(e.run("HMGET none a b"), "*2\r\n$-1\r\n$-1\r\n");
        assert_eq!(e.run("HLEN h"), ":3\r\n");
        assert_eq!(e.run("HLEN none"), ":0\r\n");
        assert_eq!(e.run("HEXISTS h a"), ":1\r\n");
        assert_eq!(e.run("HEXISTS h x"), ":0\r\n");
        assert_eq!(e.run("HEXISTS none x"), ":0\r\n");
        assert_eq!(e.run("HSTRLEN h a"), ":1\r\n");
        assert_eq!(e.run("HSTRLEN h x"), ":0\r\n");
        assert_eq!(
            e.run("HGETALL h"),
            "*6\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n$1\r\nc\r\n$1\r\n4\r\n"
        );
        assert_eq!(e.run("HKEYS h"), "*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n");
        assert_eq!(e.run("HVALS h"), "*3\r\n$1\r\n1\r\n$1\r\n2\r\n$1\r\n4\r\n");
        for command in ["HGETALL none", "HKEYS none", "HVALS none"] {
            assert_eq!(e.run(command), "*0\r\n");
        }
        assert_eq!(e.run("HSETNX h a 9"), ":0\r\n");
        assert_eq!(e.run("HSETNX h d 9"), ":1\r\n");
        assert_eq!(e.run("HMGET h a d"), "*2\r\n$1\r\n1\r\n$1\r\n9\r\n");
        assert_eq!(e.run("HDEL h a x a b"), ":2\r\n");
        assert_eq!(e.run("HDEL none a"), ":0\r\n");
        // The last field takes the key with it.
        assert_eq!(e.run("HDEL h c d"), ":2\r\n");
        assert_eq!(e.run("EXISTS h"), ":0\r\n");
        assert_eq!(e.run("TYPE h"), "+none\r\n");
    }

    #[test]
    fn increments_follow_the_rules_of_redis() {
        let mut e = Both::new();
        assert_eq!(e.run("HINCRBY h n 5"), ":5\r\n");
        assert_eq!(e.run("HINCRBY h n -15"), ":-10\r\n");
        assert_eq!(e.run("HGET h n"), "$3\r\n-10\r\n");
        assert_eq!(e.run("HSTRLEN h n"), ":3\r\n");
        let not_an_integer = "-ERR value is not an integer or out of range\r\n";
        assert_eq!(e.run("HINCRBY h n x"), not_an_integer);
        assert_eq!(e.run("HINCRBY h n 9223372036854775808"), not_an_integer);
        assert_eq!(e.run("HSET h n 9223372036854775807 s abc z 01"), ":2\r\n");
        assert_eq!(
            e.run("HINCRBY h n 1"),
            "-ERR increment or decrement would overflow\r\n"
        );
        for field in ["s", "z"] {
            assert_eq!(
                e.run(&format!("HINCRBY h {field} 1")),
                "-ERR hash value is not an integer\r\n"
            );
        }
        // The increment is looked at before the key.
        assert_eq!(e.run("SET str 1"), "+OK\r\n");
        assert_eq!(e.run("HINCRBY str n x"), not_an_integer);
        assert_eq!(e.run("HINCRBY str n 1"), WRONG);
    }

    #[test]
    fn members_are_added_looked_up_and_removed() {
        let mut e = Both::new();
        assert_eq!(e.run("SADD s a 1 b a"), ":3\r\n");
        assert_eq!(e.run("sadd s b 2"), ":1\r\n");
        assert_eq!(e.run("SADD s a b"), ":0\r\n");
        assert_eq!(e.run("TYPE s"), "+set\r\n");
        assert_eq!(e.run("SCARD s"), ":4\r\n");
        assert_eq!(e.run("SCARD none"), ":0\r\n");
        assert_eq!(e.run("SISMEMBER s 1"), ":1\r\n");
        assert_eq!(e.run("SISMEMBER s 01"), ":0\r\n");
        assert_eq!(e.run("SISMEMBER none a"), ":0\r\n");
        assert_eq!(
            e.run("SMEMBERS s"),
            "*4\r\n$1\r\n1\r\n$1\r\n2\r\n$1\r\na\r\n$1\r\nb\r\n"
        );
        assert_eq!(e.run("SMEMBERS none"), "*0\r\n");
        assert_eq!(e.run("PEXPIRE s 100"), ":1\r\n");
        // Changes of the members leave the deadline alone.
        assert_eq!(e.run("SREM s a x a 1"), ":2\r\n");
        assert_eq!(e.run("SADD s c"), ":1\r\n");
        assert_eq!(e.run("PTTL s"), ":100\r\n");
        assert_eq!(e.run("SREM none a"), ":0\r\n");
        // The last member takes the key with it.
        assert_eq!(e.run("SREM s b c 2"), ":3\r\n");
        assert_eq!(e.run("EXISTS s"), ":0\r\n");
        e.run("SADD s a");
        e.run("PEXPIRE s 100");
        e.at(NOW + 101);
        assert_eq!(e.run("SMEMBERS s"), "*0\r\n");
        assert_eq!(e.run("TYPE s"), "+none\r\n");
    }

    #[test]
    fn elements_are_pushed_read_and_popped() {
        let mut e = Both::new();
        assert_eq!(e.run("RPUSH l c d"), ":2\r\n");
        assert_eq!(e.run("lpush l b a"), ":4\r\n");
        assert_eq!(e.run("RPUSH l 5"), ":5\r\n");
        assert_eq!(e.run("TYPE l"), "+list\r\n");
        assert_eq!(e.run("LLEN l"), ":5\r\n");
        assert_eq!(e.run("LLEN none"), ":0\r\n");
        let list = |elements: &str| {
            let elements: Vec<&str> = elements.split(' ').filter(|e| !e.is_empty()).collect();
            let mut reply = format!("*{}\r\n", elements.len());
            for element in elements {
                reply += &format!("${}\r\n{element}\r\n", element.len());
            }
            reply
        };
        for (range, elements) in [
            ("0 -1", "a b c d 5"),
            ("0 0", "a"),
            ("1 2", "b c"),
            ("-2 -1", "d 5"),
            ("-100 100", "a b c d 5"),
            ("-100 -5", "a"),
            ("-100 -6", ""),
            ("3 2", ""),
            ("5 9", ""),
            ("4 9", "5"),
            ("-9223372036854775808 9223372036854775807", "a b c d 5"),
            ("9223372036854775807 -9223372036854775808", ""),
        ] {
            assert_eq!(
                e.run(&format!("LRANGE l {range}")),
                list(elements),
                "{range}"
            );
        }
        assert_eq!(e.run("LRANGE none 0 -1"), "*0\r\n");
        for (index, element) in [("0", "a"), ("4", "5"), ("-1", "5"), ("-5", "a")] {
            let reply = format!("$1\r\n{element}\r\n");
            assert_eq!(e.run(&format!("LINDEX l {index}")), reply);
        }
        for command in [
            "LINDEX l 5",
            "LINDEX l -6",
            "LINDEX l -9223372036854775808",
            "LINDEX none 0",
            "LINDEX none x",
            "LPOP none",
            "RPOP none",
        ] {
            assert_eq!(e.run(command), "$-1\r\n", "{command}");
        }
        let not_an_integer = "-ERR value is not an integer or out of range\r\n";
        for command in ["LINDEX l x", "LRANGE l 0 x", "LRANGE none x 0"] {
            assert_eq!(e.run(command), not_an_integer, "{command}");
        }

        assert_eq!(e.run("PEXPIRE l 100"), ":1\r\n");
        assert_eq!(e.run("LPOP l"), "$1\r\na\r\n");
        assert_eq!(e.run("RPOP l"), "$1\r\n5\r\n");
        assert_eq!(e.run("LPOP l 0"), "*0\r\n");
        assert_eq!(e.run("LPOP none 0"), "*-1\r\n");
        assert_eq!(e.run("RPOP none 2"), "*-1\r\n");
        for count in ["-1", "x", "9223372036854775808"] {
            for key in ["l", "none"] {
                assert_eq!(
                    e.run(&format!("LPOP {key} {count}")),
                    "-ERR value is out of range, must be positive\r\n"
                );
            }
        }
        // From the end inwards.
        assert_eq!(e.run("RPOP l 2"), list("d c"));
        // Changes of the elements leave the deadline alone.
        assert_eq!(e.run("PTTL l"), ":100\r\n");
        assert_eq!(e.run("RPUSH l x"), ":2\r\n");
        // The last element takes the key with it.
        assert_eq!(e.run("LPOP l 7"), list("b x"));
        assert_eq!(e.run("EXISTS l"), ":0\r\n");
        e.run("RPUSH l a");
        e.run("PEXPIRE l 100");
        e.at(NOW + 101);
        assert_eq!(e.run("LRANGE l 0 -1"), "*0\r\n");
        assert_eq!(e.run("TYPE l"), "+none\r\n");
    }

    /// `LPOP` with a count takes what it can answer with or nothing.
    #[test]
    fn a_pop_whose_reply_is_too_long_takes_nothing() {
        for name in [&b"LPOP"[..], b"RPOP"] {
            let mut e = Engine::new(shardcoredb_storage::Engine::new());
            e.set_now_ms(NOW);
            let fill = |e: &mut Engine<shardcoredb_storage::Engine>| {
                run(e, &[b"DEL", b"l"]);
                for i in 0..300 {
                    let element = vec![b'x'; i % 120];
                    run(e, &[b"RPUSH", b"l", &element]);
                }
            };
            fill(&mut e);
            let whole = run(&mut e, &[name, b"l", b"200"]);
            for limit in [1, whole.len() / 2, whole.len() - 1] {
                e.set_reply_limit(0);
                fill(&mut e);
                e.set_reply_limit(limit);
                let reply = run(&mut e, &[name, b"l", b"200"]);
                assert!(reply.starts_with("-ERR the reply is longer"), "{reply}");
                assert_eq!(run(&mut e, &[b"LLEN", b"l"]), ":300\r\n");
            }
            e.set_reply_limit(whole.len());
            assert_eq!(run(&mut e, &[name, b"l", b"200"]), whole);
            assert_eq!(run(&mut e, &[b"LLEN", b"l"]), ":100\r\n");
        }
    }

    #[test]
    fn a_key_of_the_other_type_is_refused() {
        let mut e = Both::new();
        e.run("SET s 1");
        e.run("HSET h f 1");
        e.run("SADD m f");
        e.run("RPUSH l f");
        for command in [
            "LPUSH s f",
            "RPUSH h f",
            "LPOP m",
            "RPOP h 2",
            "LPOP s 0",
            "LRANGE m 0 -1",
            "LLEN s",
            "LINDEX h 0",
            "LINDEX h x",
            "HSET l f v",
            "HGET l f",
            "SADD l f",
            "SMEMBERS l",
            "GET l",
            "INCR l",
            "SADD s f",
            "SADD h f",
            "SREM h f",
            "SISMEMBER s f",
            "SISMEMBER h f",
            "SCARD h",
            "SMEMBERS h",
            "HSET m f v",
            "HGET m f",
            "HLEN m",
            "HGETALL m",
            "HINCRBY m f 1",
            "GET m",
            "INCR m",
            "HSET s f v",
            "HSETNX s f v",
            "HGET s f",
            "HMGET s f",
            "HGETALL s",
            "HDEL s f",
            "HEXISTS s f",
            "HLEN s",
            "HKEYS s",
            "HVALS s",
            "HSTRLEN s f",
            "HINCRBY s f 1",
            "GET h",
            "INCR h",
            "DECR h",
            "INCRBY h 2",
            "DECRBY h 2",
        ] {
            assert_eq!(e.run(command), WRONG, "{command}");
        }
        assert_eq!(e.run("GET s"), "$1\r\n1\r\n");
        assert_eq!(e.run("TYPE s"), "+string\r\n");
        assert_eq!(e.run("MGET h s"), "*2\r\n$-1\r\n$1\r\n1\r\n");
        assert_eq!(e.run("EXISTS h s"), ":2\r\n");
        assert_eq!(e.run("SET h x NX"), "$-1\r\n");
        assert_eq!(e.run("MSETNX h x other y"), ":0\r\n");
        assert_eq!(e.run("SET h x"), "+OK\r\n");
        assert_eq!(e.run("GET h"), "$1\r\nx\r\n");
        assert_eq!(e.run("DEL h s"), ":2\r\n");
    }

    #[test]
    fn a_hash_expires_as_a_whole() {
        let mut e = Both::new();
        e.run("HSET h f 1");
        assert_eq!(e.run("PEXPIRE h 100"), ":1\r\n");
        // Changes of the fields leave the deadline alone.
        assert_eq!(e.run("HSET h g 1"), ":1\r\n");
        assert_eq!(e.run("HINCRBY h f 1"), ":2\r\n");
        assert_eq!(e.run("HDEL h g"), ":1\r\n");
        assert_eq!(e.run("PTTL h"), ":100\r\n");
        e.at(NOW + 101);
        assert_eq!(e.run("HGETALL h"), "*0\r\n");
        assert_eq!(e.run("TYPE h"), "+none\r\n");
        assert_eq!(e.run("HSET h g 1"), ":1\r\n");
        assert_eq!(e.run("PTTL h"), ":-1\r\n");
        e.run("PEXPIRE h 100");
        assert_eq!(e.run("PERSIST h"), ":1\r\n");
        assert_eq!(e.run("TTL h"), ":-1\r\n");
    }

    #[test]
    fn a_wrong_number_of_arguments_is_an_error() {
        let mut e = Both::new();
        for command in [
            "TYPE",
            "TYPE a b",
            "HSET h",
            "HSET h f",
            "HSET h f v g",
            "HSETNX h f",
            "HSETNX h f v g",
            "HGET h",
            "HGET h f g",
            "HMGET h",
            "HGETALL",
            "HGETALL h f",
            "HDEL h",
            "HEXISTS h",
            "HLEN h f",
            "HKEYS h f",
            "HVALS",
            "HSTRLEN h",
            "HINCRBY h f",
            "HINCRBY h f 1 2",
            "SADD s",
            "SREM s",
            "SISMEMBER s",
            "SISMEMBER s a b",
            "SCARD",
            "SCARD s a",
            "SMEMBERS s a",
            "LPUSH l",
            "RPUSH l",
            "LPOP",
            "LPOP l 1 2",
            "RPOP l 1 2",
            "LRANGE l 0",
            "LRANGE l 0 1 2",
            "LLEN",
            "LLEN l 1",
            "LINDEX l",
            "LINDEX l 0 1",
        ] {
            let name = command.split(' ').next().unwrap().to_lowercase();
            assert_eq!(
                e.run(command),
                format!("-ERR wrong number of arguments for '{name}' command\r\n"),
                "{command}"
            );
        }
        for command in CollectionCommand::ALL {
            let name = command.name().to_uppercase();
            assert_eq!(CollectionCommand::parse(name.as_bytes()), Some(command));
            assert_eq!(
                Command::parse(command.name().as_bytes()),
                Some(Command::Collection(command))
            );
        }
    }

    /// A reply longer than the limit is an error, which leaves what is in
    /// the buffer already alone; one that just fits is sent.
    #[test]
    fn a_reply_over_the_limit_is_an_error() {
        let mut e = Engine::new(shardcoredb_storage::Engine::new());
        e.set_now_ms(NOW);
        for i in 0..500 {
            let field = format!("field-{i}");
            assert_eq!(
                run(&mut e, &[b"HSET", b"h", field.as_bytes(), b"0123456789"]),
                ":1\r\n"
            );
            run(&mut e, &[b"SADD", b"s", field.as_bytes()]);
            run(&mut e, &[b"RPUSH", b"l", field.as_bytes()]);
        }
        for argv in [
            &[&b"LRANGE"[..], b"l", b"0", b"-1"][..],
            &[b"LRANGE", b"l", b"7", b"300"],
            &[b"SMEMBERS", b"s"],
            &[b"HGETALL", b"h"],
            &[b"HKEYS", b"h"],
            &[b"HVALS", b"h"],
            &[b"HMGET", b"h", b"field-1", b"field-2", b"field-3"],
        ] {
            e.set_reply_limit(0);
            let whole = run(&mut e, argv);
            e.set_reply_limit(whole.len());
            assert_eq!(run(&mut e, argv), whole);
            for limit in [1, 20, whole.len() / 2, whole.len() - 1] {
                e.set_reply_limit(limit);
                assert_eq!(
                    run(&mut e, argv),
                    format!(
                        "-ERR the reply is longer than the hard limit of the output buffer, \
                         {limit} bytes\r\n"
                    )
                );
            }
        }
        let mut buf = Vec::new();
        encode::command(&mut buf, [&b"HGETALL"[..], b"h"]);
        let mut parser = Parser::new();
        let Parsed::Request(request) = parser.parse(&buf).unwrap() else {
            panic!("incomplete request");
        };
        let mut out = b"+before\r\n".to_vec();
        e.execute(request, &mut out);
        assert!(out.starts_with(b"+before\r\n-ERR the reply"));
        // Nothing to list is not too long.
        assert_eq!(run(&mut e, &[b"HLEN", b"h"]), ":500\r\n");
    }

    /// All fields of one `HSET` or none, with the error of any write that
    /// finds no memory.
    #[test]
    fn an_hset_that_does_not_fit_stores_nothing() {
        let limit = shardcoredb_storage::Engine::MIN_MEMORY_LIMIT;
        let mut e = Engine::new(shardcoredb_storage::Engine::with_memory_limit(limit));
        e.set_now_ms(NOW);
        run(&mut e, &[b"HSET", b"h", b"f0", b"old"]);
        let value = vec![b'v'; 100_000];
        let names: Vec<String> = (0..100).map(|i| format!("f{i}")).collect();
        let mut argv: Vec<&[u8]> = vec![b"HSET", b"h"];
        for name in &names {
            argv.extend([name.as_bytes(), &value]);
        }
        assert_eq!(run(&mut e, &argv), "-OOM the shard is out of memory\r\n");
        assert_eq!(
            run(&mut e, &[b"HGETALL", b"h"]),
            "*2\r\n$2\r\nf0\r\n$3\r\nold\r\n"
        );
        // Unlike `MSET`, which stores what fits.
        assert_eq!(
            StoreError::OutOfMemory.to_string(),
            "the shard is out of memory"
        );
        assert!(
            e.store_mut()
                .set(b"k", b"v", SetOptions::new(), NOW)
                .is_ok()
        );
    }

    #[test]
    fn the_refusal_names_the_command() {
        let mut out = Vec::new();
        CollectionCommand::Hset.refuse(&mut out);
        assert_eq!(
            out,
            b"-ERR 'hset' is not supported on a server started with --peers\r\n"
        );
    }
}
