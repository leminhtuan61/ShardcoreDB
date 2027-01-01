//! Differential test: runs one random command stream on Redis and on
//! ShardcoreDB and compares every reply.
//!
//! ```sh
//! redis-server --port 6380 --save '' &
//! shardcoredb --port 6381 &
//! cargo run --release -p shardcoredb --example redis_diff -- \
//!     --redis 127.0.0.1:6380 --shardcoredb 127.0.0.1:6381 --commands 1000000 --seed 7
//! ```
//!
//! `docker/dev/redis-diff.sh` starts both servers and runs this program; see
//! `docker/dev/README.md`.
//!
//! # The command stream
//!
//! The stream is a function of the seed alone. It covers `GET`, `MGET`,
//! `SET` with every option, `SETEX`, `PSETEX`, `MSET`, `MSETNX`, `DEL`,
//! `EXISTS`, the `INCR`
//! and `EXPIRE` families, `TTL`, `PTTL`, `PERSIST`, `DBSIZE`, the commands
//! on hashes, sets, lists and sorted sets and `TYPE`, valid and
//! invalid, over a few dozen keys, so that commands collide on the same keys all the
//! time. Every fourth key has the hash tag `{t}`, so those keys are on one
//! shard of ShardcoreDB. `MSETNX` is sent with those keys, with one key, or
//! with any keys, which are then on several shards; a replicated node
//! (`--replicated-node`) and a server started with `--multi-key split`
//! (`--multi-key split` here too) refuse `MSETNX` on keys of several shards
//! and are only sent the first two. Commands are sent in pipelined batches of random size over several
//! connections, used one at a time: each batch is answered in full by both
//! servers before the next one is sent, so both see the same sequence.
//!
//! # Transactions
//!
//! With `--transactions` runs of up to eight commands of a batch are sent
//! between `MULTI` and `EXEC`. The commands are the same; the elements of
//! the reply to `EXEC` are judged as the replies to the commands. If one of
//! them is refused when it is queued, both servers must carry out none. Left
//! outside of transactions is what ShardcoreDB answers differently there:
//! `DBSIZE`, and `MSETNX` on keys of several shards.
//!
//! Before one batch in three, or somewhere in it, the connection sends
//! `WATCH` for a few keys as well, now and then `UNWATCH`, and the batches of
//! the other connections change these keys until the next transaction. Both
//! servers must then carry it out, or both must not. That is the same on both
//! only if it is certain which commands changed a key. So before a batch of a
//! connection that watches keys the harness waits for their deadlines too,
//! does not watch a key that the same batch has given a deadline before, and
//! sends `UNWATCH` first if a reply about one of the keys fell under case 2
//! or 3 below, or the batch has an `EXPIRE` with `GT` or `LT` for one.
//!
//! # Collections
//!
//! Every type of command is sent to every key, so commands meet keys of
//! another type all the time. One key in four is mostly left to the
//! commands of one of the types of collections: what is in those keys lives
//! long enough to gain hundreds of elements and to lose them again.
//!
//! Neither server promises an order of fields or members. The replies to
//! `HGETALL`, `HKEYS`, `HVALS` and `SMEMBERS` are compared as sorted lists,
//! of pairs in the case of `HGETALL`; all other replies are compared as they
//! are, those of the commands on lists and sorted sets too.
//!
//! Redis does not always find the shortest digits for a score that needs about
//! 17 of them. So scores with an odd fraction or size are given only to
//! members that are never incremented: what is written for them is known to be
//! the same. A score of `-0` is `0` in ShardcoreDB, while in Redis it
//! depends on the size of the sorted set and on the command whether the sign
//! is shown; both count as the same here. Not sent is what ShardcoreDB refuses on purpose, `BYLEX` and
//! hexadecimal scores.
//!
//! An `HDEL`, `SREM`, `ZREM`, `LPOP` or `RPOP` that removes the last element removes
//! the key, and with it the deadline. The harness does not follow the elements, so after
//! one it accepts two kinds of replies to `TTL` and `PTTL`: within the
//! bounds of the deadline on both servers, or the same reply without a time
//! to live on both.
//!
//! A replicated node (`--replicated-node`) refuses these commands; none is
//! sent to it.
//!
//! # Time
//!
//! The two servers run on the same clock but do not execute a command at the
//! same instant, so everything that depends on time needs care. The harness
//! records the window `[a, b]` in which a batch was executed (its clock
//! before sending and after the last reply) and tracks, per key, the
//! interval `[lo, hi]` that contains the key's deadline on both servers:
//!
//! - a relative time (`EX`, `PX`, `SETEX`, `PSETEX`, `EXPIRE`, `PEXPIRE`)
//!   of `t` gives `[a + t, b + t]`;
//! - an absolute time (`EXAT`, `PXAT`, `EXPIREAT`, `PEXPIREAT`) gives
//!   `[t, t]`.
//!
//! If the clock was set while a batch ran, which a second clock shows, the
//! window is widened to what the servers can have read.
//!
//! With that, each reply falls into one of three cases:
//!
//! 1. **The key cannot be expiring during the batch** (its deadline is
//!    clearly before `a` or clearly after `b`, or it has none). The replies
//!    must be identical, byte for byte. `TTL` and `PTTL` of a key with a
//!    deadline are the exception: each server's reply must lie within the
//!    bounds that `[lo, hi]` and `[a, b]` allow.
//! 2. **The key may expire during the batch.** One server may see it and the
//!    other not, so a difference in the reply is counted as a race, not as a
//!    divergence. Because the two servers may now disagree on the key, it is
//!    marked as tainted unless the command leaves the same state on both
//!    whatever it found (`DEL`, an unconditional `SET` without `KEEPTTL`,
//!    `SETEX`, `PSETEX`); a tainted key is deleted on both servers at the
//!    start of the next batch.
//! 3. **`EXPIRE ... GT` or `LT` with a time that the key's own deadline
//!    interval overlaps.** The comparison can go either way on either
//!    server; treated like case 2.
//!
//! `DBSIZE` counts keys that have run out but that a server has not removed
//! yet, and each server removes them in its own time. Its replies must be
//! identical when no key of the test can be in that state: none has a
//! deadline that has passed or is about to, unless a later command named
//! the key (which makes both servers remove it). Otherwise the reply falls
//! under case 2, without consequences for any key. Both servers must hold
//! no keys other than those of the test.
//!
//! A ShardcoreDB that runs as a replicated node (`--replicated-node`)
//! answers `DBSIZE` behind the writes before it in the pipeline, as Redis
//! does, but a read removes no key there: one that has run out is counted
//! until a write names it or the server removes it in its own time. So on
//! such a node only a write ends that state of a key. Every other reply is
//! compared as described.
//!
//! The harness keeps case 2 rare: before it sends a batch it waits until no
//! key of the batch is about to expire. Short TTLs therefore do run out, on
//! both servers, between batches, and the commands that follow see the
//! expired key under case 1. All counts are printed at the end.
//!
//! # The summary
//!
//! Besides the totals, the summary counts the commands by name (a function
//! of the seed, like the stream), the replies under case 2 or 3 by command
//! and by the class of reply each server gave, and the time a batch took on
//! both servers. The last two depend on timing. The counters only observe:
//! they change neither what is sent nor how a reply is judged.
//!
//! The exit status is 0 if no reply diverged, 1 if one did, 2 on bad usage
//! or a connection problem.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::ops::Range;
use std::process::ExitCode;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const USAGE: &str = "\
Usage: redis_diff --redis <HOST:PORT> --shardcoredb <HOST:PORT> [OPTIONS]

Options:
      --redis <HOST:PORT>       Address of the Redis server (the reference)
      --shardcoredb <HOST:PORT>  Address of the ShardcoreDB server
      --commands <N>            Number of commands to run [default: 100000]
      --seed <N>                Seed of the command stream [default: from the clock]
      --keys <N>                Number of distinct keys [default: 32]
      --max-batch <N>           Most commands sent in one pipeline [default: 48]
      --connections <N>         Connections to each server [default: 4]
      --redis-version <V>       Fail unless the Redis server reports this version
      --replicated-node         ShardcoreDB is a replicated node: its DBSIZE may count a key
                                that has run out until a write names the key, and it is
                                sent no commands on collections, which it refuses
      --multi-key <atomic|split>
                                What ShardcoreDB was started with: with split, as on a
                                replicated node, MSETNX is not sent on keys of several
                                shards [default: atomic]
      --transactions            Send some of the commands between MULTI and EXEC
";

/// How far a server's idea of the time may lag behind the harness clock, in
/// milliseconds. ShardcoreDB reads its clock once per event-loop iteration,
/// and a thread that executes a command for another thread may have read it
/// before the command was sent. Every comparison of a deadline with a batch
/// window allows for this much on either side.
const SLACK_MS: i64 = 5;

/// The most that two clocks differ about the length of a batch for reasons of
/// rounding.
const CLOCK_ERROR_MS: i64 = 3;

/// Before sending a batch, the harness waits until no key of the batch has
/// a deadline within this many milliseconds: longer than a batch normally
/// takes, so that keys do not expire while a batch is under way.
const LOOKAHEAD_MS: i64 = 10;

/// Requests larger than this are written by a second thread while the
/// replies are being read, so that neither side can block the other.
const MAX_INLINE_WRITE: usize = 32 * 1024;

fn main() -> ExitCode {
    let options = match parse_args() {
        Ok(options) => options,
        Err(message) => {
            eprintln!("redis_diff: {message}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    match run(&options) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(error) => {
            eprintln!("redis_diff: {error}");
            ExitCode::from(2)
        }
    }
}

struct Options {
    redis: String,
    shardcoredb: String,
    commands: u64,
    seed: u64,
    keys: usize,
    max_batch: usize,
    connections: usize,
    redis_version: Option<String>,
    replicated_node: bool,
    /// ShardcoreDB runs with `--multi-key split`.
    split: bool,
    transactions: bool,
}

fn parse_args() -> Result<Options, String> {
    fn value<T: std::str::FromStr>(option: &str, value: Option<String>) -> Result<T, String> {
        let value = value.ok_or_else(|| format!("{option} needs a value"))?;
        value
            .parse()
            .map_err(|_| format!("invalid value '{value}' for {option}"))
    }

    let mut redis = None;
    let mut shardcoredb = None;
    let mut options = Options {
        redis: String::new(),
        shardcoredb: String::new(),
        commands: 100_000,
        seed: now_ms() as u64,
        keys: 32,
        max_batch: 48,
        connections: 4,
        redis_version: None,
        replicated_node: false,
        split: false,
        transactions: false,
    };
    let mut args = std::env::args().skip(1);
    while let Some(option) = args.next() {
        match option.as_str() {
            "--redis" => redis = Some(value::<String>(&option, args.next())?),
            "--shardcoredb" => shardcoredb = Some(value::<String>(&option, args.next())?),
            "--commands" => options.commands = value(&option, args.next())?,
            "--seed" => options.seed = value(&option, args.next())?,
            "--keys" => options.keys = value(&option, args.next())?,
            "--max-batch" => options.max_batch = value(&option, args.next())?,
            "--connections" => options.connections = value(&option, args.next())?,
            "--redis-version" => options.redis_version = Some(value(&option, args.next())?),
            "--replicated-node" => options.replicated_node = true,
            "--multi-key" => {
                options.split = match args.next().as_deref() {
                    Some("atomic") => false,
                    Some("split") => true,
                    _ => return Err("--multi-key takes atomic or split".to_owned()),
                }
            }
            "--transactions" => options.transactions = true,
            "-h" | "--help" => return Err("help requested".to_owned()),
            other => return Err(format!("unknown option '{other}'")),
        }
    }
    options.redis = redis.ok_or("--redis is required")?;
    options.shardcoredb = shardcoredb.ok_or("--shardcoredb is required")?;
    if options.keys == 0 || options.max_batch == 0 || options.connections == 0 {
        return Err("--keys, --max-batch and --connections must be at least 1".to_owned());
    }
    Ok(options)
}

/// Milliseconds since the Unix epoch: the clock both servers use.
fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as i64)
}

/// The window in which a batch was executed, on the clock of the servers: that
/// clock read `a` before the batch was sent, and `b` after the last reply,
/// `elapsed` later. If somebody has set it meanwhile, as the host of a virtual
/// machine does now and then, the servers can have read anything that either
/// of the two allows.
fn executed_between(a: i64, b: i64, elapsed: Duration) -> (i64, i64) {
    let elapsed = elapsed.as_millis() as i64;
    if (b - a - elapsed).abs() <= CLOCK_ERROR_MS {
        return (a, b);
    }
    (a.min(b - elapsed - 2), b.max(a + elapsed + 2))
}

/// A small deterministic generator (SplitMix64).
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A number in `0..bound`.
    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }

    /// A number in `low..=high`.
    fn between(&mut self, low: i64, high: i64) -> i64 {
        low + self.below((high - low + 1) as u64) as i64
    }

    /// `true` once in `n` calls.
    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }

    fn pick<'a, T: ?Sized>(&mut self, items: &[&'a T]) -> &'a T {
        items[self.below(items.len() as u64) as usize]
    }
}

// ---------------------------------------------------------------------------
// Commands

/// The expiry a successful `SET`, `SETEX` or `PSETEX` leaves on its key.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Expiry {
    /// No deadline.
    None,
    /// The deadline the key had (`KEEPTTL`).
    Keep,
    /// This many milliseconds after the command is executed.
    In(i64),
    /// At this Unix time in milliseconds.
    At(i64),
}

/// What a command does to the keys it names, as far as the judge needs to
/// know. Only commands that the generator believes to be well-formed get a
/// kind other than `Plain`; if a server then answers with an error, the
/// command has no effect.
#[derive(Debug, Clone, PartialEq)]
enum Kind {
    /// Reads keys or none (`GET`, `MGET`, `EXISTS`, `PING`). Replies are
    /// compared; no state changes.
    Plain,
    /// Malformed: both servers must reply with an error. If one of them
    /// accepted the command, the harness would lose track of the keys, so
    /// that is reported even when the two agree.
    Fails,
    /// `TTL` (`unit_ms` 1000) or `PTTL` (`unit_ms` 1).
    Ttl { unit_ms: i64 },
    /// `DEL`: leaves every key absent, whatever was there.
    Del,
    /// `MSET`: leaves every key with its value and no deadline, whatever was
    /// there.
    Mset,
    /// `MSETNX`: like `MSET` if it stores (replies 1), else no change.
    Msetnx,
    /// `SET`, `SETEX`, `PSETEX`. `conditional` if it has `NX` or `XX`.
    Set { conditional: bool, expiry: Expiry },
    /// The `EXPIRE` family. `compares` if it has `GT` or `LT`.
    Expire { when: Expiry, compares: bool },
    /// `PERSIST`.
    Persist,
    /// `INCR`, `DECR`, `INCRBY`, `DECRBY`, and `HSET`, `HSETNX`,
    /// `HINCRBY`, `SADD`, `LPUSH`, `RPUSH`, `ZADD` and `ZINCRBY`: change the key or create it, and
    /// keep its deadline.
    Incr,
    /// `HDEL`, `SREM`, `ZREM`, `LPOP` and `RPOP`: like `Incr`, but it may also remove
    /// the key.
    Remove,
    /// `HKEYS`, `HVALS` and `SMEMBERS`, or `HGETALL` if `pairs`: a read whose reply is a
    /// list in no particular order.
    Unordered { pairs: bool },
    /// `DBSIZE`: depends on every key, names none.
    Dbsize,
    /// `WATCH`. Redis does not remove a key that has run out for it.
    Watch,
}

struct Command {
    args: Vec<Vec<u8>>,
    /// Indices of the keys the command names.
    keys: Vec<usize>,
    kind: Kind,
}

impl Command {
    fn new(args: Vec<Vec<u8>>, keys: Vec<usize>, kind: Kind) -> Self {
        Self { args, keys, kind }
    }

    /// `WATCH` or `UNWATCH`.
    fn is_about_watched_keys(&self) -> bool {
        self.kind == Kind::Watch || self.args[0].eq_ignore_ascii_case(b"UNWATCH")
    }

    /// Whether it does something can depend on the moment.
    fn may_be_too_close(&self) -> bool {
        matches!(self.kind, Kind::Expire { compares: true, .. })
    }

    fn sets_a_deadline(&self) -> bool {
        match self.kind {
            Kind::Expire { .. } => true,
            Kind::Set { expiry, .. } => matches!(expiry, Expiry::In(_) | Expiry::At(_)),
            _ => false,
        }
    }

    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(format!("*{}\r\n", self.args.len()).as_bytes());
        for arg in &self.args {
            out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            out.extend_from_slice(arg);
            out.extend_from_slice(b"\r\n");
        }
    }

    fn text(&self) -> String {
        let mut text = String::new();
        for arg in &self.args {
            let shown = &arg[..arg.len().min(48)];
            let _ = write!(text, "{} ", String::from_utf8_lossy(shown).escape_debug());
            if arg.len() > shown.len() {
                let _ = write!(text, "...({} bytes) ", arg.len());
            }
        }
        text.trim_end().to_owned()
    }
}

/// Produces the command stream.
struct Generator {
    rng: Rng,
    keys: Vec<Vec<u8>>,
    /// The time the run started, for absolute expiry times.
    start_ms: i64,
    /// `MSETNX` is also sent with keys of several shards.
    msetnx_across_shards: bool,
    /// Whether commands on collections are part of the stream.
    collections: bool,
}

/// A time argument of a command and what it means.
struct Time {
    text: Vec<u8>,
    /// The amount in the command's own unit, if `text` is a number.
    amount: Option<i64>,
}

/// The types of collections, as far as the keys kept for them go.
#[derive(Clone, Copy)]
enum Type {
    Hash,
    Set,
    List,
    SortedSet,
}

const TYPES: usize = 4;

impl Generator {
    fn new(seed: u64, keys: usize, start_ms: i64, collections: bool) -> Self {
        Self {
            rng: Rng(seed),
            // Names of different lengths, so that the items differ in size.
            keys: (0..keys)
                .map(|n| {
                    let tag = if n % 4 == 3 { "{t}" } else { "" };
                    format!("{tag}key:{n}{}", "-".repeat(n % 7 * 5)).into_bytes()
                })
                .collect(),
            start_ms,
            msetnx_across_shards: false,
            collections,
        }
    }

    /// Any key. Those that are kept for collections come up less often.
    fn key(&mut self) -> usize {
        let key = self.rng.below(self.keys.len() as u64) as usize;
        if self.collections && key % 4 == 1 && !self.rng.one_in(8) {
            return key - 1;
        }
        key
    }

    /// The key of a command on a collection of this type: mostly one of
    /// those kept for it.
    fn kept_key(&mut self, of: Type) -> usize {
        let kept = (self.keys.len() + 2) / 4;
        if kept <= of as usize || self.rng.one_in(6) {
            return self.key();
        }
        let key = self.rng.below(kept as u64) as usize;
        let key = key - key % TYPES + of as usize;
        (if key < kept { key } else { of as usize }) * 4 + 1
    }

    fn several_keys(&mut self, most: i64) -> Vec<usize> {
        (0..self.rng.between(1, most)).map(|_| self.key()).collect()
    }

    /// The runs of commands of `batch`, from `first` on, that are sent as
    /// transactions. With `tagged` they name only keys with the hash tag.
    fn transactions(&mut self, batch: &[Command], first: usize, tagged: bool) -> Vec<Range<usize>> {
        let has_tag = |key: &usize| key % 4 == 3;
        let fits = |command: &Command| {
            let keys = &command.keys;
            let one_shard = keys.iter().all(has_tag) || keys.iter().all(|key| *key == keys[0]);
            !matches!(command.kind, Kind::Dbsize | Kind::Watch)
                && (command.kind != Kind::Msetnx || one_shard)
                && (!tagged || keys.iter().all(has_tag))
        };
        let mut found = Vec::new();
        let mut at = first;
        while at < batch.len() {
            if !self.rng.one_in(4) {
                at += 1;
                continue;
            }
            let most = self.rng.between(0, 8) as usize;
            let len = batch[at..]
                .iter()
                .take(most)
                .take_while(|command| fits(command))
                .count();
            // Now and then an empty one.
            found.push(at..at + len);
            at += len.max(1);
        }
        found
    }

    /// Puts a `WATCH` or an `UNWATCH` into `batch`, from `first` on, or
    /// neither. With `tagged` only keys with the hash tag are watched.
    fn watch(&mut self, batch: &mut Vec<Command>, first: usize, tagged: bool) {
        let at = |rng: &mut Rng, len: usize| first + rng.below((len - first + 1) as u64) as usize;
        if self.rng.one_in(20) {
            let at = at(&mut self.rng, batch.len());
            batch.insert(at, self.simple("UNWATCH", Vec::new(), Kind::Plain));
        }
        if !self.rng.one_in(3) {
            return;
        }
        let at = at(&mut self.rng, batch.len());
        let mut keys = self.several_keys(3);
        if tagged {
            for key in &mut keys {
                *key = *key / 4 * 4 + 3;
            }
        }
        let unclear = batch.iter().enumerate().any(|(i, command)| {
            command.keys.iter().any(|key| keys.contains(key))
                && (command.may_be_too_close() || i < at && command.sets_a_deadline())
        });
        if !unclear && keys.iter().all(|&key| key < self.keys.len()) {
            batch.insert(at, self.simple("WATCH", keys, Kind::Watch));
        }
    }

    /// Keys of one shard: some of those with the hash tag `{t}`, or one key
    /// (now and then twice).
    fn keys_of_one_shard(&mut self, most: i64) -> Vec<usize> {
        let tagged = self.keys.len() / 4;
        if tagged == 0 || self.rng.one_in(4) {
            let key = self.key();
            return vec![key; self.rng.between(1, 2) as usize];
        }
        (0..self.rng.between(1, most))
            .map(|_| self.rng.below(tagged as u64) as usize * 4 + 3)
            .collect()
    }

    /// `MSET` or `MSETNX` with a value for each of `keys`.
    fn mset(&mut self, name: &str, keys: Vec<usize>, kind: Kind) -> Command {
        let mut args = vec![self.name(name)];
        for &key in &keys {
            args.push(self.keys[key].clone());
            args.push(self.value());
        }
        Command::new(args, keys, kind)
    }

    /// A command name in upper, lower or mixed case.
    fn name(&mut self, name: &str) -> Vec<u8> {
        match self.rng.below(8) {
            0 => name.to_ascii_lowercase().into_bytes(),
            1 => name
                .bytes()
                .enumerate()
                .map(|(i, b)| {
                    if i % 2 == 0 {
                        b.to_ascii_lowercase()
                    } else {
                        b
                    }
                })
                .collect(),
            _ => name.as_bytes().to_vec(),
        }
    }

    /// A value to store: mostly numbers, since half of the commands count.
    fn value(&mut self) -> Vec<u8> {
        match self.rng.below(100) {
            0..40 => self.rng.between(-1_000, 1_000).to_string().into_bytes(),
            40..50 => self
                .rng
                .pick(&[
                    "9223372036854775807",
                    "9223372036854775806",
                    "-9223372036854775808",
                    "-9223372036854775807",
                    "9223372036854775808",
                    "-9223372036854775809",
                    "4611686018427387904",
                    "-4611686018427387904",
                ])
                .as_bytes()
                .to_vec(),
            50..60 => self
                .rng
                .pick(&[
                    "", "abc", "1.5", " 1", "1 ", "+1", "01", "-0", "-", "0x10", "1e3", "--1",
                    "12a", "0", "-1", "00",
                ])
                .as_bytes()
                .to_vec(),
            60..97 => {
                let len = self.rng.between(1, 200) as usize;
                (0..len).map(|i| b'a' + (i % 26) as u8).collect()
            }
            97..99 => vec![b'm'; self.rng.between(3_000, 6_000) as usize],
            // Past the 16-bit length of a compact item header.
            _ => vec![b'w'; self.rng.between(65_000, 70_000) as usize],
        }
    }

    /// An increment for `INCRBY` and `DECRBY`.
    fn delta(&mut self) -> Vec<u8> {
        match self.rng.below(100) {
            0..70 => self.rng.between(-100_000, 100_000).to_string().into_bytes(),
            70..90 => self
                .rng
                .pick(&[
                    "9223372036854775807",
                    "-9223372036854775808",
                    "-9223372036854775807",
                    "4611686018427387904",
                    "-4611686018427387905",
                    "0",
                ])
                .as_bytes()
                .to_vec(),
            _ => self
                .rng
                .pick(&[
                    "",
                    "x",
                    "1.0",
                    "+5",
                    "05",
                    "-0",
                    " 3",
                    "9223372036854775808",
                ])
                .as_bytes()
                .to_vec(),
        }
    }

    /// A time for a command that takes one, in units of `unit_ms`
    /// milliseconds, relative or absolute.
    ///
    /// Relative times are either short (they run out during the test), long
    /// (they never do) or not positive. Absolute times are far in the past
    /// or far in the future, never close to the present, where the outcome
    /// would depend on the instant of execution.
    fn time(&mut self, unit_ms: i64, relative: bool) -> Time {
        let amount = match self.rng.below(100) {
            // Short.
            0..10 if relative && unit_ms == 1 => self.rng.between(1, 25),
            0..10 if relative => 1,
            10..55 if relative => self.rng.between(100_000, 100_000_000) / unit_ms * 10,
            0..55 => (self.start_ms + self.rng.between(10_000_000, 1_000_000_000_000)) / unit_ms,
            55..63 if relative => -self.rng.between(0, 1_000_000),
            55..63 => self.rng.between(-1_000, 1_000_000),
            63..70 if relative => self.rng.between(-2, 0),
            63..70 => (self.start_ms - self.rng.between(100_000, 1_000_000_000)) / unit_ms,
            70..90 => {
                let text = self.rng.pick(&[
                    "9223372036854775807",
                    "9223372036854775806",
                    "9223372036854775",
                    "9223372036854776",
                    "4611686018427387904",
                    "4611686018427387",
                    "-9223372036854775808",
                    "-9223372036854775",
                    "-9223372036854776",
                    "0",
                ]);
                return Time {
                    text: text.as_bytes().to_vec(),
                    amount: text.parse().ok(),
                };
            }
            _ => {
                let text = self.rng.pick(&[
                    "",
                    "abc",
                    "1.5",
                    "+5",
                    "007",
                    " 5",
                    "5 ",
                    "1e3",
                    "-0",
                    "9223372036854775808",
                    "99999999999999999999999",
                ]);
                return Time {
                    text: text.as_bytes().to_vec(),
                    amount: None,
                };
            }
        };
        Time {
            text: amount.to_string().into_bytes(),
            amount: Some(amount),
        }
    }

    /// The deadline a time stands for, if it is a number that does not
    /// overflow on the way (in which case the servers reply with an error).
    fn deadline(time: &Time, unit_ms: i64, relative: bool) -> Option<Expiry> {
        let ms = time.amount?.checked_mul(unit_ms)?;
        Some(if relative {
            Expiry::In(ms)
        } else {
            Expiry::At(ms)
        })
    }

    /// The name of a field: from a small set, from a large one, or odd.
    fn field(&mut self) -> Vec<u8> {
        match self.rng.below(100) {
            0..45 => format!("f{}", self.rng.below(24)).into_bytes(),
            45..94 => format!("field:{}", self.rng.below(600)).into_bytes(),
            94..99 => self
                .rng
                .pick(&[
                    "", "0", "-1", "127", "128", "-32769", "007", "+1", "a b", "F1",
                ])
                .as_bytes()
                .to_vec(),
            // Longer than a one-byte length can say, and than a chunk.
            _ => vec![b'n'; [63, 64, 300, 5_000][self.rng.below(4) as usize]],
        }
    }

    /// Fields of one command: a few, now and then hundreds.
    fn fields(&mut self, often: i64) -> Vec<Vec<u8>> {
        let count = if self.rng.one_in(8) {
            self.rng.between(20, 300)
        } else {
            self.rng.between(1, often)
        };
        (0..count).map(|_| self.field()).collect()
    }

    /// `NAME key`, for a command on a collection.
    fn on_key(&mut self, of: Type, name: &str, kind: Kind) -> Command {
        let key = self.kept_key(of);
        self.simple(name, vec![key], kind)
    }

    /// `NAME key argument [argument ...]`.
    fn on_elements(&mut self, of: Type, name: &str, rest: Vec<Vec<u8>>, kind: Kind) -> Command {
        let key = self.kept_key(of);
        let mut args = vec![self.name(name), self.keys[key].clone()];
        args.extend(rest);
        Command::new(args, vec![key], kind)
    }

    fn hset(&mut self) -> Command {
        let fields = self.fields(4);
        let many = fields.len() > 4;
        let mut args = Vec::with_capacity(2 * fields.len());
        for field in fields {
            args.push(field);
            args.push(if many && !self.rng.one_in(50) {
                let len = self.rng.between(0, 40) as usize;
                vec![b'v'; len]
            } else {
                self.value()
            });
        }
        self.on_elements(Type::Hash, "HSET", args, Kind::Incr)
    }

    /// A command on a hash, or `TYPE`.
    fn hash_command(&mut self) -> Command {
        match self.rng.below(100) {
            0..20 => self.hset(),
            20..26 => {
                let args = vec![self.field(), self.value()];
                self.on_elements(Type::Hash, "HSETNX", args, Kind::Incr)
            }
            26..38 => {
                let field = self.field();
                self.on_elements(Type::Hash, "HGET", vec![field], Kind::Plain)
            }
            38..46 => {
                let fields = self.fields(6);
                self.on_elements(Type::Hash, "HMGET", fields, Kind::Plain)
            }
            46..51 => self.on_key(Type::Hash, "HGETALL", Kind::Unordered { pairs: true }),
            51..54 => self.on_key(Type::Hash, "HKEYS", Kind::Unordered { pairs: false }),
            54..57 => self.on_key(Type::Hash, "HVALS", Kind::Unordered { pairs: false }),
            57..70 => {
                let fields = self.fields(5);
                self.on_elements(Type::Hash, "HDEL", fields, Kind::Remove)
            }
            70..75 => {
                let field = self.field();
                self.on_elements(Type::Hash, "HEXISTS", vec![field], Kind::Plain)
            }
            75..80 => {
                let field = self.field();
                self.on_elements(Type::Hash, "HSTRLEN", vec![field], Kind::Plain)
            }
            80..84 => self.on_key(Type::Hash, "HLEN", Kind::Plain),
            84..95 => {
                let args = vec![self.field(), self.delta()];
                self.on_elements(Type::Hash, "HINCRBY", args, Kind::Incr)
            }
            95..98 => self.on_key(Type::Hash, "TYPE", Kind::Plain),
            _ => self.malformed_on(
                Type::Hash,
                &[
                    ("HSET", &[0, 1, 2, 4, 6]),
                    ("HSETNX", &[0, 1, 2, 4]),
                    ("HGET", &[0, 1, 3]),
                    ("HMGET", &[0, 1]),
                    ("HGETALL", &[0, 2]),
                    ("HKEYS", &[0, 2]),
                    ("HVALS", &[0, 2]),
                    ("HDEL", &[0, 1]),
                    ("HEXISTS", &[0, 1, 3]),
                    ("HSTRLEN", &[0, 1, 3]),
                    ("HLEN", &[0, 2]),
                    ("HINCRBY", &[0, 1, 2, 4]),
                    ("TYPE", &[0, 2]),
                ],
            ),
        }
    }

    /// A command on a set.
    fn set_command(&mut self) -> Command {
        match self.rng.below(100) {
            0..34 => {
                let members = self.fields(6);
                self.on_elements(Type::Set, "SADD", members, Kind::Incr)
            }
            34..56 => {
                let members = self.fields(6);
                self.on_elements(Type::Set, "SREM", members, Kind::Remove)
            }
            56..76 => {
                let member = self.field();
                self.on_elements(Type::Set, "SISMEMBER", vec![member], Kind::Plain)
            }
            76..86 => self.on_key(Type::Set, "SCARD", Kind::Plain),
            86..96 => self.on_key(Type::Set, "SMEMBERS", Kind::Unordered { pairs: false }),
            96..98 => self.on_key(Type::Set, "TYPE", Kind::Plain),
            _ => self.malformed_on(
                Type::Set,
                &[
                    ("SADD", &[0, 1]),
                    ("SREM", &[0, 1]),
                    ("SISMEMBER", &[0, 1, 3]),
                    ("SCARD", &[0, 2]),
                    ("SMEMBERS", &[0, 2]),
                ],
            ),
        }
    }

    /// The index of an element of a list: one that may be there, one that may
    /// not, or one that is odd, which is no number with `odd`.
    fn index(&mut self, odd: bool) -> Vec<u8> {
        match self.rng.below(100) {
            0..50 => self.rng.between(-12, 12).to_string().into_bytes(),
            50..90 => self.rng.between(-700, 700).to_string().into_bytes(),
            90..96 if odd => self
                .rng
                .pick(&["", "x", "1.0", "+1", "01", "-0", "9223372036854775808"])
                .as_bytes()
                .to_vec(),
            _ => self
                .rng
                .pick(&["9223372036854775807", "-9223372036854775808", "0", "-1"])
                .as_bytes()
                .to_vec(),
        }
    }

    /// A command on a list.
    fn list_command(&mut self) -> Command {
        let front = self.rng.one_in(2);
        match self.rng.below(100) {
            0..32 => {
                let mut elements = self.fields(4);
                if elements.len() <= 4 {
                    elements
                        .iter_mut()
                        .for_each(|element| *element = self.value());
                }
                let name = if front { "LPUSH" } else { "RPUSH" };
                self.on_elements(Type::List, name, elements, Kind::Incr)
            }
            32..58 => {
                let name = if front { "LPOP" } else { "RPOP" };
                let mut count = Vec::new();
                match self.rng.below(20) {
                    0..11 => {}
                    11..16 => count.push(self.rng.between(0, 6).to_string().into_bytes()),
                    16..18 => count.push(self.rng.between(0, 400).to_string().into_bytes()),
                    _ => count.push(self.index(true)),
                }
                self.on_elements(Type::List, name, count, Kind::Remove)
            }
            58..76 => {
                let range = vec![self.index(true), self.index(true)];
                self.on_elements(Type::List, "LRANGE", range, Kind::Plain)
            }
            76..88 => {
                let index = self.index(false);
                self.on_elements(Type::List, "LINDEX", vec![index], Kind::Plain)
            }
            // Whether this is an error depends on the key, as with `INCR`.
            88..90 => {
                let index = self.index(true);
                self.on_elements(Type::List, "LINDEX", vec![index], Kind::Incr)
            }
            90..97 => self.on_key(Type::List, "LLEN", Kind::Plain),
            97..98 => self.on_key(Type::List, "TYPE", Kind::Plain),
            _ => self.malformed_on(
                Type::List,
                &[
                    ("LPUSH", &[0, 1]),
                    ("RPUSH", &[0, 1]),
                    ("LPOP", &[0, 3]),
                    ("RPOP", &[0, 3]),
                    ("LRANGE", &[0, 1, 2, 4]),
                    ("LLEN", &[0, 2]),
                    ("LINDEX", &[0, 1, 3]),
                ],
            ),
        }
    }

    /// A score, or an increment. It may be malformed with `odd`.
    fn score(&mut self, odd: bool) -> Vec<u8> {
        match self.rng.below(100) {
            0..60 => self.rng.between(-20, 20).to_string().into_bytes(),
            60..85 => {
                let quarters = self.rng.between(-400, 400) as f64;
                (quarters / 4.0).to_string().into_bytes()
            }
            85..95 if odd => self
                .rng
                .pick(&[
                    "",
                    "x",
                    "1 ",
                    " 1",
                    "+1",
                    "01",
                    "-0",
                    "1.",
                    ".5",
                    "1e3",
                    "1E+2",
                    "-2.50e1",
                    "nan",
                    "1e999",
                    "1e-400",
                    "--1",
                    "1_0",
                    "inf",
                    "-inf",
                    "+Infinity",
                ])
                .as_bytes()
                .to_vec(),
            _ => self
                .rng
                .between(-1_000_000, 1_000_000)
                .to_string()
                .into_bytes(),
        }
    }

    fn zadd(&mut self) -> Command {
        let members = self.fields(4);
        let many = members.len() > 4;
        let mut args = Vec::new();
        while !many && self.rng.one_in(3) {
            let option = self.rng.pick(&["NX", "XX", "GT", "LT", "CH", "INCR"]);
            args.push(self.name(option));
        }
        for member in members {
            let odd = !many && self.rng.one_in(5);
            args.push(self.score(odd));
            args.push(member);
        }
        if self.rng.one_in(30) {
            // See the head of this file.
            let (score, member) = *self.rng.pick(&[
                &("0.1", "odd1"),
                &("1e-7", "odd2"),
                &("3.0000000000000004", "odd3"),
                &("1e17", "odd4"),
                &("-1e20", "odd5"),
                &("4611686018427387904", "odd5"),
                &("1.7976931348623157e308", "odd6"),
                &("5e-324", "odd6"),
                &("-0.00012345", "odd7"),
                &("123456789.125", "odd8"),
            ]);
            args = vec![score.into(), member.into()];
        }
        self.on_elements(Type::SortedSet, "ZADD", args, Kind::Incr)
    }

    /// An end of a range of scores.
    fn end(&mut self) -> Vec<u8> {
        let mut end = match self.rng.below(20) {
            0 => self.score(true),
            1..4 => b"-inf".to_vec(),
            4..7 => b"+inf".to_vec(),
            _ => self.score(false),
        };
        if self.rng.one_in(3) {
            end.insert(0, b'(');
        }
        end
    }

    fn zrange(&mut self) -> Command {
        let by_score = self.rng.one_in(2);
        let mut args = match by_score {
            true => vec![self.end(), self.end()],
            false => vec![self.index(true), self.index(true)],
        };
        let mut options = Vec::new();
        if by_score {
            options.push(vec![self.name("BYSCORE")]);
        }
        if self.rng.one_in(2) {
            options.push(vec![self.name("WITHSCORES")]);
        }
        if self.rng.one_in(3) {
            options.push(vec![self.name("REV")]);
        }
        if self.rng.one_in(if by_score { 2 } else { 20 }) {
            let mut limit = vec![self.name("LIMIT")];
            for _ in 0..if self.rng.one_in(20) { 1 } else { 2 } {
                limit.push(match self.rng.one_in(20) {
                    true => self.index(true),
                    false => self.rng.between(-2, 30).to_string().into_bytes(),
                });
            }
            options.push(limit);
        }
        if self.rng.one_in(50) {
            options.push(vec![b"FOO".to_vec()]);
        }
        while !options.is_empty() {
            let next = self.rng.below(options.len() as u64) as usize;
            args.extend(options.swap_remove(next));
        }
        self.on_elements(Type::SortedSet, "ZRANGE", args, Kind::Plain)
    }

    /// A command on a sorted set.
    fn sorted_set_command(&mut self) -> Command {
        let of = Type::SortedSet;
        match self.rng.below(100) {
            0..32 => self.zadd(),
            32..48 => {
                let members = self.fields(6);
                self.on_elements(of, "ZREM", members, Kind::Remove)
            }
            48..57 => {
                let odd = self.rng.one_in(5);
                let args = vec![self.score(odd), self.field()];
                self.on_elements(of, "ZINCRBY", args, Kind::Incr)
            }
            57..66 => {
                let member = self.field();
                self.on_elements(of, "ZSCORE", vec![member], Kind::Plain)
            }
            66..76 => {
                let mut args = vec![self.field()];
                if self.rng.one_in(3) {
                    args.push(self.name("WITHSCORE"));
                }
                self.on_elements(of, "ZRANK", args, Kind::Plain)
            }
            76..80 => self.on_key(of, "ZCARD", Kind::Plain),
            80..97 => self.zrange(),
            97..98 => self.on_key(of, "TYPE", Kind::Plain),
            _ => self.malformed_on(
                of,
                &[
                    ("ZADD", &[0, 1, 2, 4]),
                    ("ZREM", &[0, 1]),
                    ("ZINCRBY", &[0, 1, 2, 4]),
                    ("ZSCORE", &[0, 1, 3]),
                    ("ZRANK", &[0, 1, 4]),
                    ("ZCARD", &[0, 2]),
                    ("ZRANGE", &[0, 1, 2]),
                ],
            ),
        }
    }

    /// One of `commands`, each with the numbers of arguments it does not
    /// take.
    fn malformed_on(&mut self, of: Type, commands: &[(&str, &[usize])]) -> Command {
        let key = self.kept_key(of);
        let (name, counts) = commands[self.rng.below(commands.len() as u64) as usize];
        let count = counts[self.rng.below(counts.len() as u64) as usize];
        let mut args = vec![self.name(name)];
        args.extend((0..count).map(|n| {
            if n == 0 {
                self.keys[key].clone()
            } else {
                b"1".to_vec()
            }
        }));
        Command::new(args, Vec::new(), Kind::Fails)
    }

    fn next(&mut self) -> Command {
        if self.collections {
            match self.rng.below(100) {
                0..22 => return self.hash_command(),
                22..34 => return self.set_command(),
                34..48 => return self.list_command(),
                48..66 => return self.sorted_set_command(),
                _ => {}
            }
        }
        match self.rng.below(1000) {
            0..80 => {
                let key = self.key();
                self.simple("GET", vec![key], Kind::Plain)
            }
            80..90 => self.simple("DBSIZE", Vec::new(), Kind::Dbsize),
            90..140 => {
                let keys = self.several_keys(6);
                self.simple("MGET", keys, Kind::Plain)
            }
            140..200 => {
                let keys = self.several_keys(6);
                self.simple("EXISTS", keys, Kind::Plain)
            }
            200..240 => {
                let key = self.key();
                self.simple("DEL", vec![key], Kind::Del)
            }
            240..270 => {
                let keys = self.several_keys(5);
                self.simple("DEL", keys, Kind::Del)
            }
            270..380 => {
                let key = self.key();
                let args = vec![self.name("SET"), self.keys[key].clone(), self.value()];
                let kind = Kind::Set {
                    conditional: false,
                    expiry: Expiry::None,
                };
                Command::new(args, vec![key], kind)
            }
            380..500 => self.set_with_options(),
            500..530 => self.setex("SETEX", 1000),
            530..560 => self.setex("PSETEX", 1),
            560..605 => self.expire("EXPIRE", 1000, true),
            605..650 => self.expire("PEXPIRE", 1, true),
            650..680 => self.expire("EXPIREAT", 1000, false),
            680..710 => self.expire("PEXPIREAT", 1, false),
            710..760 => {
                let key = self.key();
                self.simple("TTL", vec![key], Kind::Ttl { unit_ms: 1000 })
            }
            760..810 => {
                let key = self.key();
                self.simple("PTTL", vec![key], Kind::Ttl { unit_ms: 1 })
            }
            810..840 => {
                let key = self.key();
                self.simple("PERSIST", vec![key], Kind::Persist)
            }
            840..890 => {
                let key = self.key();
                self.simple("INCR", vec![key], Kind::Incr)
            }
            890..920 => {
                let key = self.key();
                self.simple("DECR", vec![key], Kind::Incr)
            }
            920..960 => {
                let key = self.key();
                let name = if self.rng.below(5) < 3 {
                    "INCRBY"
                } else {
                    "DECRBY"
                };
                let args = vec![self.name(name), self.keys[key].clone(), self.delta()];
                Command::new(args, vec![key], Kind::Incr)
            }
            960..975 => {
                let keys = self.several_keys(5);
                self.mset("MSET", keys, Kind::Mset)
            }
            975..985 => {
                let keys = if self.msetnx_across_shards && self.rng.one_in(2) {
                    self.several_keys(4)
                } else {
                    self.keys_of_one_shard(3)
                };
                self.mset("MSETNX", keys, Kind::Msetnx)
            }
            _ => self.malformed(),
        }
    }

    /// `NAME key [key ...]`.
    fn simple(&mut self, name: &str, keys: Vec<usize>, kind: Kind) -> Command {
        let mut args = vec![self.name(name)];
        args.extend(keys.iter().map(|&key| self.keys[key].clone()));
        Command::new(args, keys, kind)
    }

    /// `SET key value` followed by a random sequence of options, valid or
    /// not. The kind is worked out from the options the way Redis reads
    /// them, so that an accepted command has the effect the judge expects.
    fn set_with_options(&mut self) -> Command {
        let key = self.key();
        let mut args = vec![self.name("SET"), self.keys[key].clone(), self.value()];
        let (mut nx, mut xx, mut keep) = (false, false, false);
        // The expiry option seen, and the deadline its last value stands
        // for (none if that value is not a usable number).
        let mut time: Option<(&str, Option<Expiry>)> = None;
        let mut valid = true;
        for _ in 0..[1, 1, 1, 2, 2, 3, 4][self.rng.below(7) as usize] {
            let option = match self.rng.below(100) {
                // Now and then the expiry option that is there already.
                0..30 if time.is_some() && self.rng.one_in(2) => {
                    time.map_or("EX", |(seen, _)| seen)
                }
                0..17 => "NX",
                17..34 => "XX",
                34..46 => "KEEPTTL",
                46..58 => "EX",
                58..76 => "PX",
                76..86 => "EXAT",
                86..97 => "PXAT",
                97..98 => "GT",
                _ => "bogus",
            };
            args.push(self.name(option));
            match option {
                "NX" => valid &= !xx,
                "XX" => valid &= !nx,
                "KEEPTTL" => valid &= time.is_none(),
                "EX" | "PX" | "EXAT" | "PXAT" => {
                    // The same option may be repeated (its last value
                    // counts); a different one, or KEEPTTL, may not join it.
                    valid &= time.is_none_or(|(seen, _)| seen == option) && !keep;
                    // Now and then the value is missing.
                    if self.rng.one_in(25) {
                        valid = false;
                        break;
                    }
                    let unit_ms = if option.starts_with('E') { 1000 } else { 1 };
                    let relative = !option.ends_with("AT");
                    let amount = self.time(unit_ms, relative);
                    time = Some((option, Self::deadline(&amount, unit_ms, relative)));
                    args.push(amount.text);
                }
                _ => valid = false,
            }
            match option {
                "NX" => nx = true,
                "XX" => xx = true,
                "KEEPTTL" => keep = true,
                _ => {}
            }
            if !valid {
                // A server stops reading at the first error; whatever
                // follows does not matter, so nothing follows.
                break;
            }
        }
        let kind = match (valid, time) {
            (false, _) | (true, Some((_, None))) => Kind::Fails,
            (true, Some((_, Some(expiry)))) => Kind::Set {
                conditional: nx || xx,
                expiry,
            },
            (true, None) => Kind::Set {
                conditional: nx || xx,
                expiry: if keep { Expiry::Keep } else { Expiry::None },
            },
        };
        Command::new(args, vec![key], kind)
    }

    /// `SETEX key seconds value` or `PSETEX key milliseconds value`.
    fn setex(&mut self, name: &str, unit_ms: i64) -> Command {
        let key = self.key();
        let time = self.time(unit_ms, true);
        let kind = match Self::deadline(&time, unit_ms, true) {
            Some(expiry) => Kind::Set {
                conditional: false,
                expiry,
            },
            None => Kind::Fails,
        };
        let args = vec![
            self.name(name),
            self.keys[key].clone(),
            time.text,
            self.value(),
        ];
        Command::new(args, vec![key], kind)
    }

    /// `EXPIRE key time [NX | XX | GT | LT ...]` and its relatives.
    fn expire(&mut self, name: &str, unit_ms: i64, relative: bool) -> Command {
        let key = self.key();
        let time = self.time(unit_ms, relative);
        let mut args = vec![self.name(name), self.keys[key].clone(), time.text.clone()];
        let (mut nx, mut xx, mut gt, mut lt, mut valid) = (false, false, false, false, true);
        for _ in 0..[0, 0, 0, 1, 1, 1, 1, 2, 2, 3][self.rng.below(10) as usize] {
            let option = match self.rng.below(100) {
                0..24 => "NX",
                24..48 => "XX",
                48..72 => "GT",
                72..96 => "LT",
                96..98 => "KEEPTTL",
                _ => "bogus",
            };
            args.push(self.name(option));
            match option {
                "NX" => nx = true,
                "XX" => xx = true,
                "GT" => gt = true,
                "LT" => lt = true,
                _ => valid = false,
            }
        }
        valid &= !(nx && (xx || gt || lt)) && !(gt && lt);
        let kind = match Self::deadline(&time, unit_ms, relative) {
            Some(when) if valid => Kind::Expire {
                when,
                compares: gt || lt,
            },
            _ => Kind::Fails,
        };
        Command::new(args, vec![key], kind)
    }

    /// Commands with the wrong number of arguments, an unknown one and
    /// `PING`.
    fn malformed(&mut self) -> Command {
        let key = self.key();
        let k = self.keys[key].clone();
        let v = b"1".to_vec();
        let k_again = k.clone();
        let choice = self.rng.below(26);
        let (name, rest): (&str, Vec<Vec<u8>>) = match choice {
            0 => ("GET", vec![]),
            1 => ("GET", vec![k.clone(), k]),
            2 => ("SET", vec![k]),
            3 => ("SET", vec![]),
            4 => ("SETEX", vec![k, v]),
            5 => ("PSETEX", vec![k, v.clone(), v.clone(), v]),
            6 => ("EXPIRE", vec![k]),
            7 => ("PEXPIREAT", vec![]),
            8 => ("TTL", vec![]),
            9 => ("TTL", vec![k.clone(), k]),
            10 => ("PTTL", vec![]),
            11 => ("PERSIST", vec![k.clone(), k]),
            12 => ("EXISTS", vec![]),
            13 => ("INCR", vec![]),
            14 => ("INCR", vec![k, v]),
            15 => ("DECR", vec![k, v]),
            16 => ("INCRBY", vec![k]),
            17 => ("DECRBY", vec![k, v.clone(), v]),
            18 => ("DEL", vec![]),
            19 => ("MGET", vec![]),
            20 => ("PEXPIRE", vec![k]),
            21 => ("NOSUCHCOMMAND", vec![k, v]),
            22 => ("MSET", vec![k]),
            23 => ("MSETNX", vec![k, v.clone(), k_again]),
            24 => ("PING", vec![]),
            _ => ("PING", vec![b"hello".to_vec()]),
        };
        let mut args = vec![self.name(name)];
        args.extend(rest);
        // None of these touches a key.
        let kind = if choice < 24 {
            Kind::Fails
        } else {
            Kind::Plain
        };
        Command::new(args, Vec::new(), kind)
    }
}

// ---------------------------------------------------------------------------
// The judge

/// What the harness knows about a key.
#[derive(Debug, Clone, Copy, Default)]
struct KeyState {
    /// The interval that contains the key's deadline on both servers, in
    /// milliseconds since the epoch. `Some` means the key exists (until the
    /// deadline) and has a deadline; `None` means it is absent or has none.
    deadline: Option<(i64, i64)>,
    /// The servers may disagree about this key; it is deleted on both
    /// before it is relied upon again.
    tainted: bool,
    /// The key has run out, or was stored with a deadline in the past, and
    /// no command has looked it up since: a server may still count it in
    /// `DBSIZE`.
    lingering: bool,
    /// An `HDEL` or `SREM` since `deadline` was noted may have removed the key, and
    /// its deadline with it.
    maybe_removed: bool,
}

impl KeyState {
    /// The key has this deadline now, or none.
    fn set_deadline(&mut self, deadline: Option<(i64, i64)>) {
        self.deadline = deadline;
        self.maybe_removed = false;
    }
}

#[derive(Debug, Default)]
struct Stats {
    /// Commands of the stream that were run.
    commands: u64,
    /// Replies that had to be identical.
    exact: u64,
    /// `TTL`/`PTTL` replies checked against the bounds of the deadline.
    bounded: u64,
    /// Replies to commands on a key that might have been expiring, or whose
    /// `GT`/`LT` comparison was too close to call.
    racy: u64,
    /// ...of which the two servers actually replied differently.
    racy_differed: u64,
    /// Keys deleted on both servers because the servers might have
    /// disagreed about them.
    resyncs: u64,
    /// Transactions, and those of them that both servers refused because of
    /// a command in them.
    transactions: u64,
    transactions_refused: u64,
    /// Of connections that watched keys: carried out, and not carried out
    /// because one had changed.
    unchanged: u64,
    changed: u64,
    /// Times a key was found to have outlived its deadline: the commands
    /// after that saw it expired on both servers.
    expirations: u64,
    /// Time spent waiting for keys to get past their deadlines.
    waited: Duration,
    batches: u64,
    /// Commands of the stream by name: one count per entry of
    /// [`COMMAND_NAMES`], and a last one for any other name.
    by_name: ByName,
    /// The racy replies to commands of the stream, by command name (as in
    /// `by_name`), class of the reply of Redis and class of the reply of
    /// ShardcoreDB: how many there were, and how many of them differed.
    racy_by: BTreeMap<(usize, ReplyClass, ReplyClass), (u64, u64)>,
    /// How long each batch of the stream took, from before it was sent to
    /// both servers until both had answered all of it, in microseconds.
    batch_micros: Vec<u64>,
}

#[derive(Debug)]
struct ByName([u64; COMMAND_NAMES.len() + 1]);

impl Default for ByName {
    fn default() -> Self {
        Self([0; COMMAND_NAMES.len() + 1])
    }
}

/// The commands the stream is made of, in the order the summary lists
/// them.
const COMMAND_NAMES: [&str; 55] = [
    "GET",
    "MGET",
    "EXISTS",
    "DBSIZE",
    "SET",
    "SETEX",
    "PSETEX",
    "MSET",
    "MSETNX",
    "DEL",
    "INCR",
    "DECR",
    "INCRBY",
    "DECRBY",
    "EXPIRE",
    "PEXPIRE",
    "EXPIREAT",
    "PEXPIREAT",
    "TTL",
    "PTTL",
    "PERSIST",
    "PING",
    "NOSUCHCOMMAND",
    "HSET",
    "HSETNX",
    "HGET",
    "HMGET",
    "HGETALL",
    "HDEL",
    "HEXISTS",
    "HLEN",
    "HKEYS",
    "HVALS",
    "HSTRLEN",
    "HINCRBY",
    "TYPE",
    "SADD",
    "SREM",
    "SISMEMBER",
    "SCARD",
    "SMEMBERS",
    "LPUSH",
    "RPUSH",
    "LPOP",
    "RPOP",
    "LRANGE",
    "LLEN",
    "LINDEX",
    "ZADD",
    "ZREM",
    "ZINCRBY",
    "ZSCORE",
    "ZRANK",
    "ZCARD",
    "ZRANGE",
];

/// Where `command` is counted in [`Stats::by_name`].
fn name_index(command: &Command) -> usize {
    let name = command.args.first().map_or(&[][..], Vec::as_slice);
    COMMAND_NAMES
        .iter()
        .position(|known| name.eq_ignore_ascii_case(known.as_bytes()))
        .unwrap_or(COMMAND_NAMES.len())
}

fn name_of(index: usize) -> &'static str {
    COMMAND_NAMES.get(index).copied().unwrap_or("(other)")
}

/// What kind of reply a server gave, as far as it says which way two
/// replies differ: one server found the key and the other did not, one
/// counted it and the other did not, and so on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ReplyClass {
    Error,
    Nil,
    Status,
    Bulk,
    Negative,
    Zero,
    Positive,
    Array,
    Other,
}

impl ReplyClass {
    fn of(reply: &[u8]) -> Self {
        match reply.first() {
            Some(b'-') => Self::Error,
            Some(b'+') => Self::Status,
            Some(b'$' | b'*') if reply.starts_with(b"$-1") || reply.starts_with(b"*-1") => {
                Self::Nil
            }
            Some(b'$') => Self::Bulk,
            Some(b'*') => Self::Array,
            Some(b':') => match parse_integer(reply) {
                Some(0) => Self::Zero,
                Some(integer) if integer < 0 => Self::Negative,
                Some(_) => Self::Positive,
                None => Self::Other,
            },
            _ => Self::Other,
        }
    }

    fn text(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Nil => "nil",
            Self::Status => "status",
            Self::Bulk => "value",
            Self::Negative => "integer < 0",
            Self::Zero => "integer 0",
            Self::Positive => "integer > 0",
            Self::Array => "array",
            Self::Other => "other",
        }
    }
}

const OK: &[u8] = b"+OK\r\n";
const ONE: &[u8] = b":1\r\n";

fn is_error(reply: &[u8]) -> bool {
    reply.first() == Some(&b'-')
}

fn is_wrong_type(reply: &[u8]) -> bool {
    reply.starts_with(b"-WRONGTYPE ")
}

/// The elements of an array of bulk strings, sorted, or the pairs of
/// neighbours, sorted. `None` for any other reply.
fn sorted_elements(reply: &[u8], pairs: bool) -> Option<Vec<Vec<&[u8]>>> {
    fn length(rest: &mut &[u8], mark: u8) -> Option<usize> {
        let end = rest.windows(2).position(|window| window == b"\r\n")?;
        let line = rest[..end].strip_prefix(&[mark])?;
        *rest = &rest[end + 2..];
        std::str::from_utf8(line).ok()?.parse().ok()
    }
    let mut rest = reply;
    let count = length(&mut rest, b'*')?;
    let mut elements = Vec::with_capacity(count);
    for _ in 0..count {
        let len = length(&mut rest, b'$')?;
        elements.push(rest.get(..len)?);
        rest = rest.get(len..)?.strip_prefix(b"\r\n")?;
    }
    let size = if pairs { 2 } else { 1 };
    if !rest.is_empty() || !count.is_multiple_of(size) {
        return None;
    }
    let mut groups: Vec<Vec<&[u8]>> = elements.chunks(size).map(<[_]>::to_vec).collect();
    groups.sort_unstable();
    Some(groups)
}

/// Whether two replies to a command of this kind say the same.
fn replies_agree(kind: &Kind, redis: &[u8], shardcoredb: &[u8]) -> bool {
    match *kind {
        _ if redis == shardcoredb => true,
        Kind::Unordered { pairs } => sorted_elements(redis, pairs)
            .is_some_and(|elements| sorted_elements(shardcoredb, pairs) == Some(elements)),
        _ => false,
    }
}

/// A reply of a command on sorted sets with `0` for the score `-0`.
fn without_negative_zero(reply: &[u8]) -> Vec<u8> {
    const NEGATIVE: &[u8] = b"\r\n$2\r\n-0\r\n";
    // So that one at the start of the reply is found like the others.
    let mut rest = &[b"\r\n", reply].concat()[..];
    let mut out = Vec::with_capacity(rest.len());
    while let Some(at) = rest
        .windows(NEGATIVE.len())
        .position(|part| part == NEGATIVE)
    {
        out.extend_from_slice(&rest[..at]);
        out.extend_from_slice(b"\r\n$1\r\n0");
        // The end of the line can be the start of the next one.
        rest = &rest[at + NEGATIVE.len() - 2..];
    }
    out.extend_from_slice(rest);
    out
}

fn parse_integer(reply: &[u8]) -> Option<i64> {
    let text = std::str::from_utf8(reply).ok()?;
    text.strip_prefix(':')?.strip_suffix("\r\n")?.parse().ok()
}

/// Checks the two replies to one command and updates what is known about
/// its keys. `a..=b` is the window in which the command was executed.
///
/// Returns an explanation if the replies diverge.
fn judge(
    command: &Command,
    redis: &[u8],
    shardcoredb: &[u8],
    (a, b): (i64, i64),
    keys: &mut [KeyState],
    stats: &mut Stats,
    replicated_node: bool,
) -> Result<(), String> {
    // First, what the batch window says about each key.
    let mut expiring = false;
    if command.kind == Kind::Dbsize {
        // The count is the same on both servers only if neither can be
        // holding a key that has run out: a deadline that has passed stays
        // in `keys` until a command names the key.
        expiring = keys.iter().any(|state| {
            state.tainted
                || state.lingering
                || state
                    .deadline
                    .is_some_and(|(lo, _)| lo.saturating_sub(SLACK_MS) <= b)
        });
    }
    // A command that is rejected may not have got as far as its key.
    // An `MSETNX` that stores nothing stops looking at its keys at the
    // first that exists, which one is not known here.
    let looked_up = !is_error(redis)
        && !is_error(shardcoredb)
        && !(command.kind == Kind::Msetnx && (redis != ONE || shardcoredb != ONE));
    for &key in &command.keys {
        let state = &mut keys[key];
        if let Some((lo, hi)) = state.deadline {
            if hi.saturating_add(SLACK_MS) < a {
                // The deadline has passed on both servers: the key is gone.
                state.set_deadline(None);
                state.lingering = true;
                stats.expirations += 1;
            } else if lo.saturating_sub(SLACK_MS) <= b {
                expiring = true;
            }
        }
        expiring |= state.tainted;
        // Both servers removed the key if it had run out; a replicated
        // node only if the command is a write.
        let read = matches!(
            command.kind,
            Kind::Plain | Kind::Ttl { .. } | Kind::Unordered { .. }
        );
        if looked_up && !(replicated_node && read) && command.kind != Kind::Watch {
            state.lingering = false;
        }
    }

    // `GT` and `LT` compare the new deadline with the current one. If the
    // intervals of the two overlap, the outcome is not determined.
    let mut too_close = false;
    if let Kind::Expire {
        when,
        compares: true,
    } = command.kind
        && let Some((lo, hi)) = keys[command.keys[0]].deadline
    {
        let (when_lo, when_hi) = match when {
            Expiry::In(ms) => (a.saturating_add(ms), b.saturating_add(ms)),
            Expiry::At(at) => (at, at),
            Expiry::None | Expiry::Keep => unreachable!("EXPIRE always has a time"),
        };
        too_close =
            when_lo.saturating_sub(SLACK_MS) <= hi && when_hi.saturating_add(SLACK_MS) >= lo;
    }

    let same = replies_agree(&command.kind, redis, shardcoredb)
        || command.args[0][0].eq_ignore_ascii_case(&b'Z')
            && without_negative_zero(redis) == without_negative_zero(shardcoredb);
    if command.kind == Kind::Fails && !(is_error(redis) && is_error(shardcoredb)) {
        return Err("the command is malformed, yet a server accepted it".to_owned());
    }
    // Whether a command is rejected never depends on the key, except for
    // the counters, which reject a value that is not a number, and for a
    // key of the wrong type.
    let error_differs = !same && (is_error(redis) || is_error(shardcoredb));
    let wrong_type = is_wrong_type(redis) || is_wrong_type(shardcoredb);
    if error_differs && command.kind != Kind::Incr && !wrong_type {
        return Err("one server rejects the command, the other does not".to_owned());
    }
    if expiring || too_close {
        stats.racy += 1;
        stats.racy_differed += u64::from(!same);
    } else if let Kind::Ttl { .. } = command.kind
        && keys[command.keys[0]].maybe_removed
        && same
        && ReplyClass::of(redis) == ReplyClass::Negative
    {
        // The key went with its last element; if it is there, a later command
        // has created it, without a deadline.
        keys[command.keys[0]].set_deadline(None);
        stats.exact += 1;
    } else if let (Kind::Ttl { unit_ms }, Some((lo, hi))) = (
        &command.kind,
        command.keys.first().and_then(|&key| keys[key].deadline),
    ) {
        // The key lives throughout the batch. Each server computed
        // `deadline - now` with a deadline in `lo..=hi` and a time in
        // `a - SLACK_MS..=b`.
        let round = |ms: i64| {
            if *unit_ms == 1 {
                ms
            } else {
                ms.saturating_add(500) / 1000
            }
        };
        let least = round(lo.saturating_sub(b));
        let most = round(hi.saturating_sub(a).saturating_add(SLACK_MS));
        for (server, reply) in [("Redis", redis), ("ShardcoreDB", shardcoredb)] {
            match parse_integer(reply) {
                Some(left) if (least..=most).contains(&left) => {}
                _ => {
                    return Err(format!(
                        "{server} reports a time to live outside {least}..={most}, the range \
                         that a deadline in {lo}..={hi} allows"
                    ));
                }
            }
        }
        stats.bounded += 1;
    } else if same {
        stats.exact += 1;
    } else {
        return Err("the replies differ".to_owned());
    }

    // Then, what the command did.
    let unsure = (expiring || too_close) && !same;
    let failed = is_error(redis) && is_error(shardcoredb);
    match command.kind {
        Kind::Plain
        | Kind::Fails
        | Kind::Ttl { .. }
        | Kind::Unordered { .. }
        | Kind::Dbsize
        | Kind::Watch => {}
        // Whatever the servers thought of the keys before, they are gone on
        // both now.
        Kind::Del if !failed => {
            for &key in &command.keys {
                keys[key] = KeyState::default();
            }
        }
        Kind::Del => {}
        // Unconditional: whatever the servers thought of the keys before,
        // both hold the new values without a deadline now.
        Kind::Mset if redis == OK && shardcoredb == OK => {
            for &key in &command.keys {
                keys[key] = KeyState::default();
            }
        }
        Kind::Mset => {}
        Kind::Msetnx if redis == ONE && shardcoredb == ONE => {
            for &key in &command.keys {
                keys[key] = KeyState::default();
            }
        }
        // One server stored and the other did not, which only a key that
        // was expiring can explain.
        Kind::Msetnx if !same => {
            for &key in &command.keys {
                taint(&mut keys[key]);
            }
        }
        Kind::Msetnx => {}
        Kind::Set {
            conditional,
            expiry,
        } => {
            let state = &mut keys[command.keys[0]];
            let stored = redis == OK && shardcoredb == OK;
            // An unconditional SET that does not keep the old deadline
            // leaves the same key on both servers whatever was there.
            let defines = !conditional && expiry != Expiry::Keep;
            if stored && (defines || !(expiring || state.tainted)) {
                state.tainted &= !defines;
                match expiry {
                    Expiry::None => state.set_deadline(None),
                    Expiry::Keep => {}
                    Expiry::In(ms) => {
                        state.set_deadline(Some((a.saturating_add(ms), b.saturating_add(ms))));
                    }
                    // Stored, and expired already.
                    Expiry::At(at) if at.saturating_add(SLACK_MS) < a => {
                        state.set_deadline(None);
                        state.lingering = true;
                    }
                    Expiry::At(at) => state.set_deadline(Some((at, at))),
                }
            } else if (expiring || unsure) && !failed {
                taint(state);
            }
        }
        Kind::Expire { when, .. } => {
            let state = &mut keys[command.keys[0]];
            if expiring || unsure {
                if !failed {
                    taint(state);
                }
            } else if redis == ONE {
                state.set_deadline(match when {
                    // A time that is not in the future deletes the key.
                    Expiry::In(ms) if ms <= 0 => None,
                    Expiry::In(ms) => Some((a.saturating_add(ms), b.saturating_add(ms))),
                    Expiry::At(at) if at.saturating_add(SLACK_MS) < a => None,
                    Expiry::At(at) => Some((at, at)),
                    Expiry::None | Expiry::Keep => unreachable!("EXPIRE always has a time"),
                });
            }
        }
        Kind::Persist => {
            let state = &mut keys[command.keys[0]];
            if expiring {
                taint(state);
            } else if redis == ONE {
                state.set_deadline(None);
            }
        }
        Kind::Remove => {
            let state = &mut keys[command.keys[0]];
            if expiring && !failed {
                taint(state);
            } else if matches!(
                ReplyClass::of(redis),
                ReplyClass::Positive | ReplyClass::Bulk | ReplyClass::Array
            ) {
                state.maybe_removed = true;
            }
        }
        Kind::Incr => {
            // A counter or a collection keeps its deadline; one that is created
            // has none, and then the key had none before either.
            if expiring && !failed {
                taint(&mut keys[command.keys[0]]);
            }
        }
    }
    Ok(())
}

fn taint(state: &mut KeyState) {
    state.tainted = true;
    state.set_deadline(None);
}

// ---------------------------------------------------------------------------
// Connections

struct Conn {
    stream: TcpStream,
    buf: Vec<u8>,
    /// Bytes of `buf` already handed out as replies.
    consumed: usize,
}

impl Conn {
    fn connect(addr: &str) -> io::Result<Self> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(Duration::from_secs(60)))?;
        stream.set_write_timeout(Some(Duration::from_secs(60)))?;
        Ok(Self {
            stream,
            buf: Vec::new(),
            consumed: 0,
        })
    }

    /// Sends `requests` and reads `count` replies.
    fn exchange(&mut self, requests: &[u8], count: usize) -> io::Result<Vec<Vec<u8>>> {
        if requests.len() <= MAX_INLINE_WRITE {
            self.stream.write_all(requests)?;
            return (0..count).map(|_| self.read_reply()).collect();
        }
        // Large requests: the server may stop reading while it cannot write
        // its replies, so somebody has to read them meanwhile.
        let mut writer = self.stream.try_clone()?;
        thread::scope(|scope| {
            let writing = scope.spawn(move || writer.write_all(requests));
            let replies: io::Result<Vec<Vec<u8>>> = (0..count).map(|_| self.read_reply()).collect();
            writing.join().expect("the writing thread panicked")?;
            replies
        })
    }

    /// Reads one complete reply and returns its bytes as received.
    fn read_reply(&mut self) -> io::Result<Vec<u8>> {
        let start = self.consumed;
        let mut at = start;
        // Number of replies still to be read; an array adds its elements.
        let mut pending = 1usize;
        while pending > 0 {
            let line_end = self.line_end(at)?;
            let line = &self.buf[at..line_end - 2];
            let number = || {
                std::str::from_utf8(&line[1..])
                    .ok()
                    .and_then(|text| text.parse::<i64>().ok())
                    .ok_or_else(|| invalid(format!("bad length in {:?}", lossy(line))))
            };
            pending -= 1;
            at = match line.first() {
                Some(b'+' | b'-' | b':') => line_end,
                Some(b'$') => match number()? {
                    -1 => line_end,
                    len => {
                        let end = line_end + len as usize + 2;
                        self.fill(end)?;
                        end
                    }
                },
                Some(b'*') => {
                    pending += number()?.max(0) as usize;
                    line_end
                }
                _ => return Err(invalid(format!("unexpected reply {:?}", lossy(line)))),
            };
        }
        let reply = self.buf[start..at].to_vec();
        self.consumed = at;
        if self.consumed == self.buf.len() {
            self.buf.clear();
            self.consumed = 0;
        }
        Ok(reply)
    }

    /// The end of the line that starts at `from`, past its CR LF.
    fn line_end(&mut self, from: usize) -> io::Result<usize> {
        let mut searched = from;
        loop {
            if let Some(found) = self.buf[searched..].windows(2).position(|w| w == b"\r\n") {
                return Ok(searched + found + 2);
            }
            searched = self.buf.len().saturating_sub(1).max(from);
            let len = self.buf.len();
            self.fill(len + 1)?;
        }
    }

    /// Reads until the buffer holds at least `len` bytes.
    fn fill(&mut self, len: usize) -> io::Result<()> {
        let mut chunk = [0u8; 16 * 1024];
        while self.buf.len() < len {
            match self.stream.read(&mut chunk)? {
                0 => return Err(io::ErrorKind::UnexpectedEof.into()),
                read => self.buf.extend_from_slice(&chunk[..read]),
            }
        }
        Ok(())
    }

    /// Sends `requests`, in which the commands of each of `transactions`
    /// stand between `MULTI` and `EXEC`, and returns the replies to the
    /// `count` commands. See [`unframe`].
    fn exchange_framed(
        &mut self,
        requests: &[u8],
        count: usize,
        transactions: &[Range<usize>],
    ) -> io::Result<Framed> {
        let replies = self.exchange(requests, count + 2 * transactions.len())?;
        Ok(unframe(replies, transactions))
    }

    fn command(&mut self, args: &[&[u8]]) -> io::Result<Vec<u8>> {
        let command = Command::new(
            args.iter().map(|arg| arg.to_vec()).collect(),
            Vec::new(),
            Kind::Plain,
        );
        let mut request = Vec::new();
        command.encode(&mut request);
        Ok(self.exchange(&request, 1)?.remove(0))
    }
}

/// The replies to a batch with transactions.
struct Framed {
    /// The reply to each command: for one in a transaction that was carried
    /// out its element of the reply to `EXEC`, else what it was answered
    /// when it was queued.
    replies: Vec<Vec<u8>>,
    /// For each transaction whether it was carried out, and everything that
    /// is not in `replies`: the replies to `MULTI` and to the commands when
    /// they were queued, and that to `EXEC` if it is not an array.
    frames: Vec<(bool, Vec<u8>)>,
}

fn unframe(all: Vec<Vec<u8>>, transactions: &[Range<usize>]) -> Framed {
    let mut all = all.into_iter();
    let mut replies = Vec::new();
    let mut frames = Vec::new();
    for transaction in transactions {
        replies.extend(all.by_ref().take(transaction.start - replies.len()));
        let mut frame = all.next().unwrap_or_default();
        let queued: Vec<Vec<u8>> = all.by_ref().take(transaction.len()).collect();
        frame.extend(queued.concat());
        let exec = all.next().unwrap_or_default();
        let elements = elements(&exec);
        let done = elements.as_ref().map(Vec::len) == Some(transaction.len());
        match elements {
            Some(elements) if done => replies.extend(elements),
            _ => {
                frame.extend(exec);
                replies.extend(queued);
            }
        }
        frames.push((done, frame));
    }
    replies.extend(all);
    Framed { replies, frames }
}

/// The elements of an array as received, `None` if `reply` is none.
fn elements(reply: &[u8]) -> Option<Vec<Vec<u8>>> {
    /// The first reply of `bytes` and what follows it.
    fn split(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
        let line = bytes.windows(2).position(|pair| pair == b"\r\n")? + 2;
        let number = || std::str::from_utf8(&bytes[1..line - 2]).ok()?.parse().ok();
        let end = match bytes[0] {
            b'$' => match number()? {
                -1 => line,
                len => line + len as usize + 2,
            },
            b'*' => {
                let mut rest = &bytes[line..];
                let count: i64 = number()?;
                for _ in 0..count {
                    rest = split(rest)?.1;
                }
                bytes.len() - rest.len()
            }
            _ => line,
        };
        bytes.split_at_checked(end)
    }
    if reply.first() != Some(&b'*') || reply.starts_with(b"*-1") {
        return None;
    }
    let header = reply.windows(2).position(|pair| pair == b"\r\n")? + 2;
    let mut rest = &reply[header..];
    let mut elements = Vec::new();
    while !rest.is_empty() {
        let (element, after) = split(rest)?;
        elements.push(element.to_vec());
        rest = after;
    }
    Some(elements)
}

fn invalid(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn lossy(bytes: &[u8]) -> String {
    let shown = &bytes[..bytes.len().min(200)];
    let mut text = String::from_utf8_lossy(shown).escape_debug().to_string();
    if bytes.len() > shown.len() {
        let _ = write!(text, "...({} bytes)", bytes.len());
    }
    text
}

/// What is around the first difference of two replies that are too long to be
/// shown in full.
fn where_they_part(one: &[u8], other: &[u8]) -> Option<(String, String)> {
    let at = one.iter().zip(other).position(|(a, b)| a != b)?;
    let from = at.saturating_sub(80);
    (from > 0).then(|| (lossy(&one[from..]), lossy(&other[from..])))
}

// ---------------------------------------------------------------------------
// The run

/// The keys a connection watches.
#[derive(Debug, Default, Clone)]
struct Watched {
    keys: Vec<usize>,
    /// Whether one of them has changed may not be the same on both servers.
    unsure: bool,
    /// The commands on these keys since, with the replies, for a report.
    since: Vec<String>,
}

struct Harness {
    /// By connection.
    watched: Vec<Watched>,
    redis: Vec<Conn>,
    shardcoredb: Vec<Conn>,
    keys: Vec<KeyState>,
    stats: Stats,
    replicated_node: bool,
}

impl Harness {
    /// What each connection watches after connection `conn` has sent `batch`.
    fn follow_watches(
        &mut self,
        batch: &[Command],
        transactions: &[Range<usize>],
        conn: usize,
        replies: (&[Vec<u8>], &[Vec<u8>]),
    ) {
        for (other, watched) in self.watched.iter_mut().enumerate() {
            for (at, command) in batch.iter().enumerate() {
                if other != conn && command.keys.iter().any(|key| watched.keys.contains(key)) {
                    watched.since.push(with_replies(command, replies, at));
                }
            }
        }
        let watched = &mut self.watched[conn];
        for at in 0..=batch.len() {
            if transactions.iter().any(|one| one.end == at) {
                *watched = Watched::default();
            }
            let Some(command) = batch.get(at) else {
                break;
            };
            if transactions.iter().any(|one| one.contains(&at)) {
                continue;
            }
            if command.keys.iter().any(|key| watched.keys.contains(key)) {
                watched.since.push(with_replies(command, replies, at));
            }
            if command.kind == Kind::Watch {
                watched.keys.extend(&command.keys);
            } else if command.is_about_watched_keys() {
                *watched = Watched::default();
            }
        }
        for watched in &mut self.watched {
            watched.unsure |= watched.keys.iter().any(|&key| self.keys[key].tainted);
        }
    }

    /// Waits until no key of `batch`, and none that connection `conn`
    /// watches, is close to its deadline.
    fn wait_for_deadlines(&mut self, batch: &[Command], conn: usize) {
        let started = Instant::now();
        loop {
            let now = now_ms();
            let clear_at = batch
                .iter()
                .flat_map(|command| &command.keys)
                .chain(&self.watched[conn].keys)
                .filter_map(|&key| self.keys[key].deadline)
                .filter(|&(lo, hi)| {
                    lo.saturating_sub(SLACK_MS + LOOKAHEAD_MS) <= now
                        && now <= hi.saturating_add(SLACK_MS)
                })
                .map(|(_, hi)| hi.saturating_add(SLACK_MS + 1))
                .max();
            match clear_at {
                None => break,
                Some(at) => thread::sleep(Duration::from_millis((at - now).max(1) as u64)),
            }
        }
        self.stats.waited += started.elapsed();
    }

    /// Runs one batch on both servers and judges every reply. `Ok(false)`
    /// if a reply diverged; the report has been printed.
    ///
    /// The first `resyncs` commands of the batch are the deletions that
    /// bring keys back in line. They are not part of the stream: the judge
    /// sees them like any command, but they are not counted.
    fn run_batch(
        &mut self,
        batch: &[Command],
        resyncs: usize,
        transactions: &[Range<usize>],
        conn: usize,
        context: &str,
    ) -> io::Result<bool> {
        self.wait_for_deadlines(batch, conn);
        let mut requests = Vec::new();
        let mut frames = transactions.iter().peekable();
        for at in 0..=batch.len() {
            while let Some(frame) = frames.next_if(|frame| frame.start == at) {
                requests.extend_from_slice(b"*1\r\n$5\r\nMULTI\r\n");
                for command in &batch[frame.clone()] {
                    command.encode(&mut requests);
                }
                requests.extend_from_slice(b"*1\r\n$4\r\nEXEC\r\n");
            }
            if let Some(command) = batch.get(at)
                && !transactions.iter().any(|frame| frame.contains(&at))
            {
                command.encode(&mut requests);
            }
        }
        let count = batch.len();

        let a = now_ms();
        let sent = Instant::now();
        // Both servers get the batch before either is waited for, so that
        // they execute it at nearly the same time.
        let (redis, shardcoredb) = if requests.len() <= MAX_INLINE_WRITE {
            self.redis[conn].stream.write_all(&requests)?;
            self.shardcoredb[conn].stream.write_all(&requests)?;
            (
                self.redis[conn].exchange_framed(&[], count, transactions)?,
                self.shardcoredb[conn].exchange_framed(&[], count, transactions)?,
            )
        } else {
            let redis = &mut self.redis[conn];
            let shardcoredb = &mut self.shardcoredb[conn];
            thread::scope(|scope| {
                let other =
                    scope.spawn(|| shardcoredb.exchange_framed(&requests, count, transactions));
                let redis = redis.exchange_framed(&requests, count, transactions);
                let shardcoredb = other.join().expect("the exchange thread panicked");
                io::Result::Ok((redis?, shardcoredb?))
            })?
        };
        // The clock is cut to milliseconds: the true time is below `b`.
        let b = now_ms() + 1;
        let (a, b) = executed_between(a, b, sent.elapsed());
        self.stats.batches += 1;
        self.stats
            .batch_micros
            .push(sent.elapsed().as_micros() as u64);

        // Everything a transaction is answered besides the replies of its
        // commands is the same.
        for (at, transaction) in transactions.iter().enumerate() {
            let (one, other) = (&redis.frames[at], &shardcoredb.frames[at]);
            if one != other {
                println!("\nDIVERGENCE: a transaction is answered differently");
                println!("  {context}, commands {transaction:?} of the batch");
                for command in &batch[transaction.clone()] {
                    println!("    {}", command.text());
                }
                println!(
                    "  carried out by Redis: {}, by ShardcoreDB: {}",
                    one.0, other.0
                );
                println!("  Redis:      {}", lossy(&one.1));
                println!("  ShardcoreDB: {}", lossy(&other.1));
                println!("  before this batch connection {conn} watched:");
                let watched = &self.watched[conn];
                for &key in &watched.keys {
                    println!("    key {key}: {:?}", self.keys[key]);
                }
                println!("  and there have been since, on these keys:");
                for line in &watched.since {
                    println!("    {line}");
                }
                println!("  the batch up to the transaction:");
                for (at, command) in batch[..transaction.start].iter().enumerate() {
                    let replies = (&redis.replies[..], &shardcoredb.replies[..]);
                    println!("    {}", with_replies(command, replies, at));
                }
                return Ok(false);
            }
            self.stats.transactions += 1;
            let changed = one.1.ends_with(b"*-1\r\n");
            self.stats.transactions_refused += u64::from(!one.0 && !changed);
            self.stats.changed += u64::from(changed);
            let last = batch[..transaction.start]
                .iter()
                .rposition(Command::is_about_watched_keys);
            let watches = match last {
                Some(last) => {
                    batch[last].kind == Kind::Watch
                        && !transactions[..at].iter().any(|one| one.end > last)
                }
                None => at == 0 && !self.watched[conn].keys.is_empty(),
            };
            self.stats.unchanged += u64::from(one.0 && watches);
        }
        let refused = |index: usize| {
            let at = transactions.iter().position(|one| one.contains(&index));
            at.is_some_and(|at| !redis.frames[at].0)
        };
        let (redis, shardcoredb) = (&redis.replies, &shardcoredb.replies);

        for (index, command) in batch.iter().enumerate() {
            // Not carried out: it has no effect, whatever it says.
            let nothing;
            let command = if refused(index) {
                nothing = Command::new(command.args.clone(), Vec::new(), Kind::Plain);
                &nothing
            } else {
                command
            };
            let before = command
                .keys
                .first()
                .map(|&key| self.keys[key])
                .unwrap_or_default();
            let racy = (self.stats.racy, self.stats.racy_differed);
            let verdict = judge(
                command,
                &redis[index],
                &shardcoredb[index],
                (a, b),
                &mut self.keys,
                &mut self.stats,
                self.replicated_node,
            );
            let Err(reason) = verdict else {
                if index < resyncs {
                    (self.stats.racy, self.stats.racy_differed) = racy;
                } else if self.stats.racy != racy.0 {
                    let classes = (
                        name_index(command),
                        ReplyClass::of(&redis[index]),
                        ReplyClass::of(&shardcoredb[index]),
                    );
                    let counts = self.stats.racy_by.entry(classes).or_default();
                    counts.0 += 1;
                    counts.1 += self.stats.racy_differed - racy.1;
                }
                continue;
            };
            println!("\nDIVERGENCE: {reason}");
            println!("  {context}, command {index} of a batch of {}", batch.len());
            println!("  executed between {a} and {b} (ms since the epoch)");
            println!("  what was known about its first key: {before:?}");
            println!("  the batch up to and including the command:");
            for (earlier, command) in batch.iter().enumerate().take(index + 1) {
                println!("    [{earlier}] {}", command.text());
                println!("        Redis:      {}", lossy(&redis[earlier]));
                println!("        ShardcoreDB: {}", lossy(&shardcoredb[earlier]));
            }
            if let Some((one, other)) = where_they_part(&redis[index], &shardcoredb[index]) {
                println!("  where these two part:");
                println!("        Redis:      {one}");
                println!("        ShardcoreDB: {other}");
            }
            return Ok(false);
        }
        self.follow_watches(batch, transactions, conn, (redis, shardcoredb));
        Ok(true)
    }

    /// `DEL` for every tainted key, so that both servers agree on it again.
    fn resync(&mut self, generator: &Generator) -> Vec<Command> {
        let tainted: Vec<usize> = (0..self.keys.len())
            .filter(|&key| self.keys[key].tainted)
            .collect();
        self.stats.resyncs += tainted.len() as u64;
        tainted
            .into_iter()
            .map(|key| {
                let args = vec![b"DEL".to_vec(), generator.keys[key].clone()];
                Command::new(args, vec![key], Kind::Del)
            })
            .collect()
    }
}

/// Command `at` of a batch with the replies of Redis and of ShardcoreDB.
fn with_replies(command: &Command, replies: (&[Vec<u8>], &[Vec<u8>]), at: usize) -> String {
    let (redis, shardcoredb) = (lossy(&replies.0[at]), lossy(&replies.1[at]));
    if redis == shardcoredb {
        format!("{} -> {redis}", command.text())
    } else {
        format!("{} -> {redis} and {shardcoredb}", command.text())
    }
}

/// The part of the summary that breaks the totals down: the commands by
/// name, the replies that were not held against the servers by command and
/// by what each server replied, and how long the batches took.
///
/// The first table follows from the seed alone, so two runs with the same
/// seed print the same lines; the rest depends on timing and is marked so.
/// Rows are in a fixed order.
fn print_breakdown(stats: &Stats) {
    assert_eq!(stats.by_name.0.iter().sum::<u64>(), stats.commands);
    println!("commands by name (follows from the seed):");
    for (index, &count) in stats.by_name.0.iter().enumerate() {
        // Every known command has a line, also with a count of zero.
        if index < COMMAND_NAMES.len() || count > 0 {
            println!("  {:<14} {count:>10}", name_of(index));
        }
    }

    let racy: u64 = stats.racy_by.values().map(|&(count, _)| count).sum();
    let differed: u64 = stats.racy_by.values().map(|&(_, differed)| differed).sum();
    assert_eq!((racy, differed), (stats.racy, stats.racy_differed));
    println!(
        "replies not held against the servers, by command and by what each server replied \
         (depends on timing):"
    );
    println!(
        "  {:<14} {:<12} {:<12} {:>10} {:>10}",
        "command", "Redis", "ShardcoreDB", "replies", "differed"
    );
    for (&(name, redis, shardcoredb), &(count, differed)) in &stats.racy_by {
        println!(
            "  {:<14} {:<12} {:<12} {count:>10} {differed:>10}",
            name_of(name),
            redis.text(),
            shardcoredb.text()
        );
    }
    println!(
        "  {:<14} {:<12} {:<12} {racy:>10} {differed:>10}",
        "total", "", ""
    );

    let mut micros = stats.batch_micros.clone();
    micros.sort_unstable();
    // The smallest duration that at least this share of the batches did
    // not exceed.
    let percentile = |share: f64| {
        let rank = (micros.len() as f64 * share).ceil() as usize;
        micros.get(rank.saturating_sub(1)).copied().unwrap_or(0) as f64 / 1000.0
    };
    println!(
        "batch round trip on both servers, {} batches (depends on timing): p50 {:.3} ms, p99 \
         {:.3} ms, max {:.3} ms",
        micros.len(),
        percentile(0.5),
        percentile(0.99),
        percentile(1.0)
    );
}

fn connect_all(addr: &str, count: usize, what: &str) -> io::Result<Vec<Conn>> {
    (0..count)
        .map(|_| Conn::connect(addr))
        .collect::<io::Result<Vec<_>>>()
        .map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("cannot connect to {what} at {addr}: {error}"),
            )
        })
}

fn run(options: &Options) -> io::Result<bool> {
    let mut harness = Harness {
        watched: vec![Watched::default(); options.connections],
        redis: connect_all(&options.redis, options.connections, "Redis")?,
        shardcoredb: connect_all(&options.shardcoredb, options.connections, "ShardcoreDB")?,
        keys: vec![KeyState::default(); options.keys],
        stats: Stats::default(),
        replicated_node: options.replicated_node,
    };

    // Which Redis is the reference?
    let info = harness.redis[0].command(&[b"INFO", b"server"])?;
    let info = String::from_utf8_lossy(&info);
    let version = info
        .lines()
        .find_map(|line| line.strip_prefix("redis_version:"))
        .unwrap_or("unknown")
        .trim()
        .to_owned();
    if let Some(expected) = &options.redis_version
        && *expected != version
    {
        return Err(invalid(format!(
            "the Redis server is version {version}, expected {expected}"
        )));
    }
    let threads: Vec<String> = harness
        .shardcoredb
        .iter_mut()
        .map(|conn| Ok(lossy(&conn.command(&[b"DEBUG", b"CORE"])?).replace("\\r\\n", "")))
        .collect::<io::Result<_>>()?;
    println!(
        "redis_diff: seed {}, {} commands, {} keys, batches of up to {}, {} connections",
        options.seed, options.commands, options.keys, options.max_batch, options.connections
    );
    println!("reference: Redis {version} at {}", options.redis);
    println!(
        "under test: ShardcoreDB at {} (connections on threads {})",
        options.shardcoredb,
        threads.join(" ")
    );

    let started = Instant::now();
    let mut generator = Generator::new(
        options.seed,
        options.keys,
        now_ms(),
        !options.replicated_node,
    );
    generator.msetnx_across_shards = !options.replicated_node && !options.split;
    // Both servers start without the keys of the test.
    let all_keys: Vec<usize> = (0..options.keys).collect();
    let clear = generator.simple("DEL", all_keys.clone(), Kind::Del);
    if !harness.run_batch(&[clear], 0, &[], 0, "clearing the keys")? {
        return Ok(false);
    }
    harness.stats = Stats::default();

    let mut done = 0u64;
    let mut reported = Instant::now();
    while done < options.commands {
        // The sizes and the connection come from the same generator as the
        // commands, so the whole stream follows from the seed.
        let size = match generator.rng.below(4) {
            0 => generator.rng.between(1, 3),
            _ => generator.rng.between(1, options.max_batch as i64),
        } as u64;
        let size = size.min(options.commands - done);
        let conn = generator.rng.below(options.connections as u64) as usize;
        let mut batch = harness.resync(&generator);
        let mut resyncs = batch.len();
        batch.extend((0..size).map(|_| generator.next()));
        if options.transactions {
            generator.watch(&mut batch, resyncs, options.split);
            let watched = &harness.watched[conn];
            let unsure = watched.unsure
                || batch.iter().any(|command| {
                    command.may_be_too_close()
                        && command.keys.iter().any(|key| watched.keys.contains(key))
                });
            if unsure {
                batch.insert(0, generator.simple("UNWATCH", Vec::new(), Kind::Plain));
                resyncs += 1;
            }
        }
        for command in &batch[resyncs..] {
            // Beside the stream, like what brings the keys back in line.
            if !command.is_about_watched_keys() {
                harness.stats.by_name.0[name_index(command)] += 1;
            }
        }

        let transactions = if options.transactions {
            generator.transactions(&batch, resyncs, options.split)
        } else {
            Vec::new()
        };
        let context = format!(
            "seed {}, commands {done}..{} of the stream",
            options.seed,
            done + size
        );
        if !harness.run_batch(&batch, resyncs, &transactions, conn, &context)? {
            return Ok(false);
        }
        done += size;
        harness.stats.commands = done;
        if reported.elapsed() >= Duration::from_secs(10) {
            reported = Instant::now();
            println!(
                "  {done} commands, {:.0} s, {} expirations, {} racy replies",
                started.elapsed().as_secs_f64(),
                harness.stats.expirations,
                harness.stats.racy
            );
        }
    }

    // The state the stream left behind: every key's value and time to live.
    let mut last = harness.resync(&generator);
    for &key in &all_keys {
        // `GET` of a collection is an error on both servers, `HGETALL` of a
        // string as well.
        last.push(generator.simple("GET", vec![key], Kind::Plain));
        if generator.collections {
            last.push(generator.simple("TYPE", vec![key], Kind::Plain));
            last.push(generator.simple("HLEN", vec![key], Kind::Plain));
            last.push(generator.simple("HGETALL", vec![key], Kind::Unordered { pairs: true }));
            last.push(generator.simple("SCARD", vec![key], Kind::Plain));
            last.push(generator.simple("SMEMBERS", vec![key], Kind::Unordered { pairs: false }));
            last.push(generator.simple("LLEN", vec![key], Kind::Plain));
            let mut list = generator.simple("LRANGE", vec![key], Kind::Plain);
            list.args.extend([b"0".to_vec(), b"-1".to_vec()]);
            last.push(list);
            last.push(generator.simple("ZCARD", vec![key], Kind::Plain));
            let mut set = generator.simple("ZRANGE", vec![key], Kind::Plain);
            let all = [&b"0"[..], b"-1", b"WITHSCORES"];
            set.args.extend(all.map(<[u8]>::to_vec));
            last.push(set);
        }
        last.push(generator.simple("PTTL", vec![key], Kind::Ttl { unit_ms: 1 }));
        last.push(generator.simple("TTL", vec![key], Kind::Ttl { unit_ms: 1000 }));
    }
    // Every key has been named by now, so the count is that of the keys
    // that are left.
    last.push(generator.simple("DBSIZE", Vec::new(), Kind::Dbsize));
    let stats_before = std::mem::take(&mut harness.stats);
    let agreed = harness.run_batch(&last, 0, &[], 0, "comparing the final state")?;
    let last_stats = std::mem::replace(&mut harness.stats, stats_before);
    if !agreed {
        return Ok(false);
    }

    let stats = &harness.stats;
    println!(
        "\n{} commands in {:.1} s ({} batches, {:.1} s of it waiting for keys to expire)",
        stats.commands,
        started.elapsed().as_secs_f64(),
        stats.batches,
        stats.waited.as_secs_f64()
    );
    println!("  {:>10} replies identical", stats.exact);
    if options.transactions {
        println!(
            "  {:>10} transactions, {} of them refused by both servers",
            stats.transactions, stats.transactions_refused
        );
        println!(
            "  {:>10} transactions with watched keys carried out, and {} not, because a key \
             had changed",
            stats.unchanged, stats.changed
        );
    }
    println!(
        "  {:>10} TTL/PTTL replies within the bounds of the key's deadline",
        stats.bounded
    );
    println!(
        "  {:>10} replies not held against the servers: the key could expire during the \
         batch, or a GT/LT comparison was too close to call ({} of them differed)",
        stats.racy, stats.racy_differed
    );
    println!(
        "  {:>10} times a key was deleted on both servers after such a reply",
        stats.resyncs
    );
    println!(
        "  {:>10} times a key was seen to have outlived its deadline (expired on both servers)",
        stats.expirations
    );
    print_breakdown(stats);
    println!(
        "final state: {} replies identical, {} within bounds, {} racy",
        last_stats.exact, last_stats.bounded, last_stats.racy
    );
    println!("0 divergences (seed {})", options.seed);
    Ok(true)
}
