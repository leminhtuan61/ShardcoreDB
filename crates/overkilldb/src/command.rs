//! Command execution against one shard's store.
//!
//! Supported commands: `PING`, `GET`, `MGET`, `SET` (with `NX`/`XX` and
//! `EX`/`PX`/`EXAT`/`PXAT`), `DEL`, and minimal `HELLO`, `COMMAND` and
//! `CLIENT SETINFO`/`SETNAME` so that clients can complete their connection
//! handshake.
//!
//! An [`Engine`] knows one shard only. Deciding which shard a key belongs to,
//! and splitting multi-key commands between shards, is the job of
//! [`dispatch`](crate::dispatch).

use overkilldb_resp::{Request, encode};
use overkilldb_storage::{SetCondition, SetExpiry, SetOptions, SetOutcome, ShardStore};

/// Executes requests against a store.
///
/// The engine never reads a clock: the event loop sets the current time once
/// per iteration with [`set_now_ms`](Self::set_now_ms), and every command
/// executed in that iteration sees the same time.
#[derive(Debug, Default)]
pub struct Engine<S> {
    store: S,
    now_ms: u64,
}

impl<S: ShardStore> Engine<S> {
    pub fn new(store: S) -> Self {
        Self { store, now_ms: 0 }
    }

    /// Sets the current time, in milliseconds since the Unix epoch (clients
    /// send absolute expiry times as Unix timestamps).
    pub fn set_now_ms(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    /// Executes one request and appends its reply to `out`. A request with
    /// no arguments is ignored and gets no reply.
    pub fn execute(&mut self, request: Request<'_, '_>, out: &mut Vec<u8>) {
        let Some(name) = request.name() else {
            return;
        };
        if name.eq_ignore_ascii_case(b"GET") {
            self.get(request, out);
        } else if name.eq_ignore_ascii_case(b"SET") {
            self.set(request, out);
        } else if name.eq_ignore_ascii_case(b"DEL") {
            self.del(request, out);
        } else if name.eq_ignore_ascii_case(b"MGET") {
            self.mget(request, out);
        } else if name.eq_ignore_ascii_case(b"PING") {
            match request.len() {
                1 => encode::simple_string(out, "PONG"),
                2 => encode::bulk_string(out, request.get(1).unwrap_or_default()),
                _ => wrong_arity(out, "ping"),
            }
        } else if name.eq_ignore_ascii_case(b"HELLO") {
            hello(request, out);
        } else if name.eq_ignore_ascii_case(b"COMMAND") {
            command(request, out);
        } else if name.eq_ignore_ascii_case(b"CLIENT") {
            client(request, out);
        } else {
            unknown_command(request, out);
        }
    }

    fn get(&mut self, request: Request<'_, '_>, out: &mut Vec<u8>) {
        let (Some(key), 2) = (request.get(1), request.len()) else {
            return wrong_arity(out, "get");
        };
        match self.store.get(key, self.now_ms) {
            Some(value) => encode::bulk_string(out, value),
            None => encode::null(out),
        }
    }

    fn set(&mut self, request: Request<'_, '_>, out: &mut Vec<u8>) {
        let (Some(key), Some(value)) = (request.get(1), request.get(2)) else {
            return wrong_arity(out, "set");
        };
        let options = match self.set_options(request) {
            Ok(options) => options,
            Err(message) => return encode::error(out, message),
        };
        match self.store.set(key, value, options, self.now_ms) {
            Ok(SetOutcome::Stored) => encode::simple_string(out, "OK"),
            Ok(SetOutcome::ConditionNotMet) => encode::null(out),
            Err(error) => encode::error(out, &format!("ERR {error}")),
        }
    }

    /// Parses the options that follow `SET key value`.
    fn set_options(&self, request: Request<'_, '_>) -> Result<SetOptions, &'static str> {
        const SYNTAX: &str = "ERR syntax error";
        const NOT_AN_INTEGER: &str = "ERR value is not an integer or out of range";
        const INVALID_EXPIRE: &str = "ERR invalid expire time in 'set' command";

        let mut options = SetOptions::new();
        let mut args = request.args().skip(3);
        while let Some(option) = args.next() {
            let condition = if option.eq_ignore_ascii_case(b"NX") {
                Some(SetCondition::IfAbsent)
            } else if option.eq_ignore_ascii_case(b"XX") {
                Some(SetCondition::IfPresent)
            } else {
                None
            };
            if let Some(condition) = condition {
                if options.condition != SetCondition::Always {
                    return Err(SYNTAX);
                }
                options.condition = condition;
                continue;
            }

            // (milliseconds per unit, relative to now)
            let (unit_ms, relative) = if option.eq_ignore_ascii_case(b"EX") {
                (1000, true)
            } else if option.eq_ignore_ascii_case(b"PX") {
                (1, true)
            } else if option.eq_ignore_ascii_case(b"EXAT") {
                (1000, false)
            } else if option.eq_ignore_ascii_case(b"PXAT") {
                (1, false)
            } else {
                // Includes the options that are not implemented: KEEPTTL,
                // GET, IFEQ and friends.
                return Err(SYNTAX);
            };
            if options.expiry != SetExpiry::Never {
                return Err(SYNTAX);
            }
            let amount = args.next().ok_or(SYNTAX)?;
            let amount = parse_i64(amount).ok_or(NOT_AN_INTEGER)?;
            let deadline_ms = u64::try_from(amount)
                .ok()
                .filter(|&amount| amount > 0)
                .and_then(|amount| amount.checked_mul(unit_ms))
                .and_then(|ms| {
                    if relative {
                        ms.checked_add(self.now_ms)
                    } else {
                        Some(ms)
                    }
                })
                // Redis keeps deadlines in a signed 64-bit integer.
                .filter(|&deadline| i64::try_from(deadline).is_ok())
                .ok_or(INVALID_EXPIRE)?;
            options = options.expire_at(deadline_ms);
        }
        Ok(options)
    }

    fn del(&mut self, request: Request<'_, '_>, out: &mut Vec<u8>) {
        if request.len() < 2 {
            return wrong_arity(out, "del");
        }
        let removed = request
            .args()
            .skip(1)
            .filter(|key| self.del_key(key))
            .count();
        encode::integer(out, removed as i64);
    }

    /// Removes one key; `true` if it existed. This is one key's share of a
    /// `DEL`.
    pub fn del_key(&mut self, key: &[u8]) -> bool {
        self.store.del(key, self.now_ms)
    }

    fn mget(&mut self, request: Request<'_, '_>, out: &mut Vec<u8>) {
        if request.len() < 2 {
            return wrong_arity(out, "mget");
        }
        encode::array_header(out, request.len() - 1);
        for key in request.args().skip(1) {
            self.mget_element(key, out);
        }
    }

    /// Appends one element of an `MGET` reply: the value of `key`, or null.
    pub fn mget_element(&mut self, key: &[u8], out: &mut Vec<u8>) {
        match self.store.get(key, self.now_ms) {
            Some(value) => encode::bulk_string(out, value),
            None => encode::null(out),
        }
    }
}

/// `HELLO [protover [SETNAME name]]`: the handshake of clients that can speak
/// RESP3. Only RESP2 is implemented, so asking for another version fails the
/// way it does on a Redis server that cannot switch, and clients fall back.
fn hello(request: Request<'_, '_>, out: &mut Vec<u8>) {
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
    encode::array_header(out, 14);
    encode::bulk_string(out, b"server");
    encode::bulk_string(out, b"overkilldb");
    encode::bulk_string(out, b"version");
    encode::bulk_string(out, env!("CARGO_PKG_VERSION").as_bytes());
    encode::bulk_string(out, b"proto");
    encode::integer(out, 2);
    encode::bulk_string(out, b"id");
    encode::integer(out, 0);
    encode::bulk_string(out, b"mode");
    encode::bulk_string(out, b"standalone");
    encode::bulk_string(out, b"role");
    encode::bulk_string(out, b"master");
    encode::bulk_string(out, b"modules");
    encode::array_header(out, 0);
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
    let mut message = String::from("ERR unknown subcommand '");
    push_sanitised(&mut message, sub, &mut { MAX_ECHO });
    message.push_str(&format!("'. Try {command} HELP."));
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

/// Parses a decimal integer the way Redis does: an optional `-`, then digits
/// only (no `+`, no blanks).
fn parse_i64(digits: &[u8]) -> Option<i64> {
    let (negative, digits) = match digits.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, digits),
    };
    if digits.is_empty() {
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
    use overkilldb_resp::{Parsed, Parser};
    use overkilldb_storage::HashMapStore;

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
            (&[b"NX", b"NX"], syntax),
            (&[b"EX"], syntax),
            (&[b"EX", b"1", b"PX", b"1"], syntax),
            (&[b"KEEPTTL"], syntax),
            (&[b"GET"], syntax),
            (&[b"bogus"], syntax),
            (&[b"EX", b"0"], invalid),
            (&[b"PX", b"-5"], invalid),
            (&[b"EX", b"9223372036854775807"], invalid),
            (&[b"PX", b"9223372036854775807"], invalid),
            (&[b"PXAT", b"0"], invalid),
            (&[b"EX", b"abc"], not_int),
            (&[b"EX", b"1.5"], not_int),
            (&[b"EX", b"+1"], not_int),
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
    }

    #[test]
    fn hello() {
        let mut e = engine();
        let map = format!(
            "*14\r\n$6\r\nserver\r\n$10\r\noverkilldb\r\n$7\r\nversion\r\n${}\r\n{}\r\n\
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
        for bad in [&b""[..], b"-", b"+1", b"1 ", b" 1", b"1.0", b"0x10"] {
            assert_eq!(parse_i64(bad), None);
        }
    }
}
