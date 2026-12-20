//! Command execution and RESP2 reply encoding.

use std::io::Write;
use std::ops::Range;

use crate::db::Db;
use crate::protocol::ProtocolError;

/// Executes one request against `db` and appends its reply to `out`.
///
/// `args` are ranges into `buf`, as produced by
/// [`parse_request`](crate::protocol::parse_request); it must not be empty.
pub fn execute(db: &mut Db, buf: &[u8], args: &[Range<usize>], out: &mut Vec<u8>) {
    let arg = |i: usize| &buf[args[i].clone()];
    let name = arg(0);

    if name.eq_ignore_ascii_case(b"GET") {
        if args.len() != 2 {
            return wrong_arity(out, "get");
        }
        match db.get(arg(1)) {
            Some(value) => bulk(out, value),
            None => out.extend_from_slice(b"$-1\r\n"),
        }
    } else if name.eq_ignore_ascii_case(b"SET") {
        match args.len() {
            3 => {
                db.set(arg(1), arg(2));
                out.extend_from_slice(b"+OK\r\n");
            }
            0..3 => wrong_arity(out, "set"),
            // Options (NX, XX, EX, PX, ...) are not implemented.
            _ => out.extend_from_slice(b"-ERR syntax error\r\n"),
        }
    } else if name.eq_ignore_ascii_case(b"DEL") {
        if args.len() < 2 {
            return wrong_arity(out, "del");
        }
        let removed = args[1..]
            .iter()
            .filter(|key| db.del(&buf[(*key).clone()]))
            .count();
        integer(out, removed);
    } else if name.eq_ignore_ascii_case(b"PING") {
        match args.len() {
            1 => out.extend_from_slice(b"+PONG\r\n"),
            2 => bulk(out, arg(1)),
            _ => wrong_arity(out, "ping"),
        }
    } else {
        unknown_command(out, buf, args);
    }
}

/// Appends the error reply sent before closing a connection whose input is
/// not valid RESP.
pub fn protocol_error(out: &mut Vec<u8>, error: ProtocolError) {
    // Writing to a `Vec` cannot fail.
    let _ = write!(out, "-ERR Protocol error: {error}\r\n");
}

fn bulk(out: &mut Vec<u8>, value: &[u8]) {
    let _ = write!(out, "${}\r\n", value.len());
    out.extend_from_slice(value);
    out.extend_from_slice(b"\r\n");
}

fn integer(out: &mut Vec<u8>, value: usize) {
    let _ = write!(out, ":{value}\r\n");
}

fn wrong_arity(out: &mut Vec<u8>, command: &str) {
    let _ = write!(
        out,
        "-ERR wrong number of arguments for '{command}' command\r\n"
    );
}

/// Same wording as Redis: the command name and the first arguments, capped in
/// length. Client bytes are sanitised so the reply stays a single line.
fn unknown_command(out: &mut Vec<u8>, buf: &[u8], args: &[Range<usize>]) {
    const MAX_ECHO: usize = 128;

    fn push_sanitised(out: &mut Vec<u8>, bytes: &[u8], budget: &mut usize) {
        let take = bytes.len().min(*budget);
        *budget -= take;
        out.extend(bytes[..take].iter().map(|&b| {
            if b.is_ascii_graphic() || b == b' ' {
                b
            } else {
                b'?'
            }
        }));
    }

    out.extend_from_slice(b"-ERR unknown command '");
    push_sanitised(out, &buf[args[0].clone()], &mut { MAX_ECHO });
    out.extend_from_slice(b"', with args beginning with: ");
    let mut budget = MAX_ECHO;
    for range in &args[1..] {
        if budget == 0 {
            break;
        }
        out.push(b'\'');
        push_sanitised(out, &buf[range.clone()], &mut budget);
        out.extend_from_slice(b"' ");
    }
    out.extend_from_slice(b"\r\n");
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs one command given as separate arguments; returns the reply.
    fn run(db: &mut Db, argv: &[&[u8]]) -> String {
        let mut buf = Vec::new();
        let mut args = Vec::new();
        for arg in argv {
            args.push(buf.len()..buf.len() + arg.len());
            buf.extend_from_slice(arg);
        }
        let mut out = Vec::new();
        execute(db, &buf, &args, &mut out);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn ping() {
        let mut db = Db::new();
        assert_eq!(run(&mut db, &[b"PING"]), "+PONG\r\n");
        assert_eq!(run(&mut db, &[b"ping", b"hi"]), "$2\r\nhi\r\n");
        assert_eq!(
            run(&mut db, &[b"PING", b"a", b"b"]),
            "-ERR wrong number of arguments for 'ping' command\r\n"
        );
    }

    #[test]
    fn set_get_del() {
        let mut db = Db::new();
        assert_eq!(run(&mut db, &[b"GET", b"k"]), "$-1\r\n");
        assert_eq!(run(&mut db, &[b"SET", b"k", b"v"]), "+OK\r\n");
        assert_eq!(run(&mut db, &[b"get", b"k"]), "$1\r\nv\r\n");
        assert_eq!(run(&mut db, &[b"SeT", b"k", b""]), "+OK\r\n");
        assert_eq!(run(&mut db, &[b"GET", b"k"]), "$0\r\n\r\n");
        assert_eq!(run(&mut db, &[b"SET", b"k2", b"x"]), "+OK\r\n");
        assert_eq!(
            run(&mut db, &[b"DEL", b"k", b"k2", b"k", b"nope"]),
            ":2\r\n"
        );
        assert_eq!(run(&mut db, &[b"DEL", b"k"]), ":0\r\n");
        assert!(db.is_empty());
    }

    #[test]
    fn arity_and_syntax_errors() {
        let mut db = Db::new();
        assert_eq!(
            run(&mut db, &[b"GET"]),
            "-ERR wrong number of arguments for 'get' command\r\n"
        );
        assert_eq!(
            run(&mut db, &[b"GET", b"a", b"b"]),
            "-ERR wrong number of arguments for 'get' command\r\n"
        );
        assert_eq!(
            run(&mut db, &[b"SET", b"a"]),
            "-ERR wrong number of arguments for 'set' command\r\n"
        );
        assert_eq!(
            run(&mut db, &[b"SET", b"a", b"b", b"NX"]),
            "-ERR syntax error\r\n"
        );
        assert_eq!(
            run(&mut db, &[b"DEL"]),
            "-ERR wrong number of arguments for 'del' command\r\n"
        );
        assert!(db.is_empty());
    }

    #[test]
    fn unknown_command_is_one_sanitised_line() {
        let mut db = Db::new();
        assert_eq!(
            run(&mut db, &[b"HELLO", b"3"]),
            "-ERR unknown command 'HELLO', with args beginning with: '3' \r\n"
        );
        let reply = run(&mut db, &[b"X\r\n", b"a\r\nb", &[b'z'; 500], b"dropped"]);
        assert!(
            reply.starts_with("-ERR unknown command 'X??', with args beginning with: 'a??b' 'zzz")
        );
        assert!(reply.ends_with("' \r\n"));
        assert!(!reply.contains("dropped"));
        assert_eq!(reply.matches('\r').count(), 1);
        assert!(reply.len() < 256);
    }

    #[test]
    fn protocol_error_reply() {
        let mut out = Vec::new();
        protocol_error(&mut out, ProtocolError::InvalidBulkLength);
        assert_eq!(out, b"-ERR Protocol error: invalid bulk length\r\n");
    }
}
