//! What each command of the server needs from the log.
//!
//! The table is data: the server looks a request's name up and treats the
//! request accordingly. It applies to requests with an acceptable number of
//! arguments; a request that is refused for its arity touches no key and is
//! answered where it arrived, whatever its name.

/// How a command relates to a shard's log.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Class {
    /// Changes keys, or may: it is proposed to the log and answered when its
    /// entry is applied. A write that turns out to change nothing (a `DEL`
    /// of a missing key, a `SET` with `NX` on an existing one) is a write
    /// all the same.
    ///
    /// A write with keys in several shards (`DEL`, `MSET`) is not one
    /// write: the server splits it, and each shard proposes its part to
    /// its own log and answers for it, so the parts are not atomic
    /// together. `MSETNX` is refused unless all its keys are in one shard,
    /// and is one write there.
    Write,
    /// Reads keys: it is never logged, and waits for a read index and for
    /// the writes queued before it.
    Read,
    /// Touches no key: answered by the thread that received it.
    Local,
    /// About the server as a whole (its statistics, its snapshots): not
    /// replicated, and reports figures of this node only.
    Server,
}

/// Every command the server knows, in upper case, with its class.
pub const COMMANDS: &[(&str, Class)] = &[
    ("SET", Class::Write),
    ("SETEX", Class::Write),
    ("PSETEX", Class::Write),
    ("DEL", Class::Write),
    ("MSET", Class::Write),
    ("MSETNX", Class::Write),
    ("INCR", Class::Write),
    ("DECR", Class::Write),
    ("INCRBY", Class::Write),
    ("DECRBY", Class::Write),
    ("EXPIRE", Class::Write),
    ("PEXPIRE", Class::Write),
    ("EXPIREAT", Class::Write),
    ("PEXPIREAT", Class::Write),
    ("PERSIST", Class::Write),
    ("GET", Class::Read),
    ("MGET", Class::Read),
    ("EXISTS", Class::Read),
    ("TTL", Class::Read),
    ("PTTL", Class::Read),
    ("PING", Class::Local),
    ("HELLO", Class::Local),
    ("COMMAND", Class::Local),
    ("CLIENT", Class::Local),
    ("DEBUG", Class::Server),
    ("DBSIZE", Class::Server),
    ("INFO", Class::Server),
    ("LASTSAVE", Class::Server),
    ("BGSAVE", Class::Server),
    ("SAVE", Class::Server),
];

/// The class of the command called `name`, ignoring case, or `None` for a
/// name the server does not know. An unknown command is an error that the
/// receiving thread answers, like a [`Class::Local`] command.
pub fn classify(name: &[u8]) -> Option<Class> {
    COMMANDS
        .iter()
        .find(|(known, _)| known.as_bytes().eq_ignore_ascii_case(name))
        .map(|&(_, class)| class)
}
