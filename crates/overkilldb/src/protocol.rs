//! Request framing: a minimal RESP request parser.
//!
//! This is a deliberately small stand-in with a narrow interface
//! ([`parse_request`]) so it can be replaced by the dedicated RESP crate
//! without touching the rest of the server.
//!
//! Two request forms are accepted, as in Redis:
//!
//! - a RESP array of bulk strings: `*2\r\n$3\r\nGET\r\n$1\r\nk\r\n`;
//! - an inline command: `GET k\r\n` (split on ASCII whitespace, no quoting).
//!
//! The parser never copies: arguments are reported as byte ranges into the
//! input buffer.

use std::fmt;
use std::ops::Range;

/// Largest accepted bulk string, matching Redis' default `proto-max-bulk-len`.
pub const MAX_BULK_LEN: usize = 512 * 1024 * 1024;
/// Largest accepted number of arguments in one request, as in Redis.
pub const MAX_ARGS: usize = 1024 * 1024;
/// Longest accepted header line (`*<n>`, `$<n>`) or inline command, as in Redis.
pub const MAX_LINE_LEN: usize = 64 * 1024;

/// The byte stream is not a valid request. The connection cannot be
/// resynchronised and must be closed after reporting the error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtocolError {
    InvalidMultibulkLength,
    InvalidBulkLength,
    /// A bulk string header was expected; this byte was found instead.
    ExpectedBulk(u8),
    /// The bytes after a bulk string's payload are not `\r\n`.
    MissingBulkTerminator,
    /// A header line or an inline command exceeds [`MAX_LINE_LEN`].
    LineTooLong,
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidMultibulkLength => f.write_str("invalid multibulk length"),
            Self::InvalidBulkLength => f.write_str("invalid bulk length"),
            Self::ExpectedBulk(found) => {
                let shown = if found.is_ascii_graphic() {
                    *found as char
                } else {
                    '?'
                };
                write!(f, "expected '$', got '{shown}'")
            }
            Self::MissingBulkTerminator => f.write_str("bulk string not terminated by CRLF"),
            Self::LineTooLong => f.write_str("too big count string or inline request"),
        }
    }
}

impl std::error::Error for ProtocolError {}

/// Parses one request from the front of `buf`.
///
/// - `Ok(Some(consumed))`: a complete request occupies `buf[..consumed]`; its
///   arguments are `buf[range]` for each range in `args`. `args` may be empty
///   (an empty line or an empty array), in which case there is nothing to
///   execute.
/// - `Ok(None)`: `buf` holds only a prefix of a request; call again with more
///   bytes appended. The contents of `args` are unspecified.
/// - `Err(_)`: the stream is invalid.
///
/// `args` is cleared first; it is an output parameter so its allocation can be
/// reused across calls.
pub fn parse_request(
    buf: &[u8],
    args: &mut Vec<Range<usize>>,
) -> Result<Option<usize>, ProtocolError> {
    args.clear();
    match buf.first() {
        None => Ok(None),
        Some(b'*') => parse_array(buf, args),
        Some(_) => parse_inline(buf, args),
    }
}

fn parse_array(buf: &[u8], args: &mut Vec<Range<usize>>) -> Result<Option<usize>, ProtocolError> {
    let Some((count, mut pos)) = header(buf, 1, ProtocolError::InvalidMultibulkLength)? else {
        return Ok(None);
    };
    // Like Redis, treat a null or negative array as an empty request.
    let count = usize::try_from(count).unwrap_or(0);
    if count > MAX_ARGS {
        return Err(ProtocolError::InvalidMultibulkLength);
    }
    for _ in 0..count {
        match buf.get(pos) {
            None => return Ok(None),
            Some(b'$') => {}
            Some(&other) => return Err(ProtocolError::ExpectedBulk(other)),
        }
        let Some((len, start)) = header(buf, pos + 1, ProtocolError::InvalidBulkLength)? else {
            return Ok(None);
        };
        let len = usize::try_from(len).map_err(|_| ProtocolError::InvalidBulkLength)?;
        if len > MAX_BULK_LEN {
            return Err(ProtocolError::InvalidBulkLength);
        }
        let end = start + len;
        // Check whatever part of the terminator has arrived, so a bad one is
        // reported without waiting for more input.
        match (buf.get(end), buf.get(end + 1)) {
            (Some(b'\r'), Some(b'\n')) => {}
            (None, _) | (Some(b'\r'), None) => return Ok(None),
            _ => return Err(ProtocolError::MissingBulkTerminator),
        }
        args.push(start..end);
        pos = end + 2;
    }
    Ok(Some(pos))
}

/// Parses the decimal integer line that starts at `buf[start]` and ends with
/// `\r\n`. Returns the value and the offset just past the line, or `None` if
/// the line is not complete yet.
fn header(
    buf: &[u8],
    start: usize,
    invalid: ProtocolError,
) -> Result<Option<(i64, usize)>, ProtocolError> {
    let rest = &buf[start..];
    let Some(cr) = rest.iter().position(|&b| b == b'\r') else {
        return if rest.len() > MAX_LINE_LEN {
            Err(ProtocolError::LineTooLong)
        } else {
            Ok(None)
        };
    };
    if cr > MAX_LINE_LEN {
        return Err(ProtocolError::LineTooLong);
    }
    match rest.get(cr + 1) {
        None => return Ok(None),
        Some(b'\n') => {}
        Some(_) => return Err(invalid),
    }
    let value = parse_i64(&rest[..cr]).ok_or(invalid)?;
    Ok(Some((value, start + cr + 2)))
}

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
        value = value.checked_mul(10)?.checked_add(i64::from(b - b'0'))?;
    }
    Some(if negative { -value } else { value })
}

fn parse_inline(buf: &[u8], args: &mut Vec<Range<usize>>) -> Result<Option<usize>, ProtocolError> {
    let Some(newline) = buf.iter().position(|&b| b == b'\n') else {
        return if buf.len() > MAX_LINE_LEN {
            Err(ProtocolError::LineTooLong)
        } else {
            Ok(None)
        };
    };
    if newline > MAX_LINE_LEN {
        return Err(ProtocolError::LineTooLong);
    }
    let mut word_start = None;
    for (i, b) in buf[..newline].iter().enumerate() {
        match (b.is_ascii_whitespace(), word_start) {
            (false, None) => word_start = Some(i),
            (true, Some(start)) => {
                args.push(start..i);
                word_start = None;
            }
            _ => {}
        }
    }
    if let Some(start) = word_start {
        args.push(start..newline);
    }
    Ok(Some(newline + 1))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The arguments of a parsed request and the number of bytes it occupies.
    type Request = (Vec<Vec<u8>>, usize);

    fn parse(buf: &[u8]) -> Result<Option<Request>, ProtocolError> {
        let mut ranges = Vec::new();
        Ok(parse_request(buf, &mut ranges)?.map(|consumed| {
            let args = ranges.iter().map(|r| buf[r.clone()].to_vec()).collect();
            (args, consumed)
        }))
    }

    fn args(list: &[&str]) -> Vec<Vec<u8>> {
        list.iter().map(|a| a.as_bytes().to_vec()).collect()
    }

    #[test]
    fn array_request() {
        let buf = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n";
        assert_eq!(
            parse(buf),
            Ok(Some((args(&["SET", "k", "hello"]), buf.len())))
        );
    }

    #[test]
    fn only_the_first_request_is_consumed() {
        let buf = b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n";
        assert_eq!(parse(buf), Ok(Some((args(&["PING"]), 14))));
    }

    #[test]
    fn binary_safe_and_empty_arguments() {
        let buf = b"*2\r\n$4\r\n\r\n\x00*\r\n$0\r\n\r\n";
        let expected = vec![b"\r\n\x00*".to_vec(), Vec::new()];
        assert_eq!(parse(buf), Ok(Some((expected, buf.len()))));
    }

    #[test]
    fn every_strict_prefix_is_incomplete() {
        let buf = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n";
        for cut in 0..buf.len() {
            assert_eq!(parse(&buf[..cut]), Ok(None), "prefix of length {cut}");
        }
    }

    #[test]
    fn empty_and_null_arrays_are_empty_requests() {
        assert_eq!(parse(b"*0\r\n"), Ok(Some((vec![], 4))));
        assert_eq!(parse(b"*-1\r\n"), Ok(Some((vec![], 5))));
    }

    #[test]
    fn inline_request() {
        assert_eq!(
            parse(b"  SET  k\tv \r\nPING\r\n"),
            Ok(Some((args(&["SET", "k", "v"]), 13)))
        );
        assert_eq!(parse(b"PING\n"), Ok(Some((args(&["PING"]), 5))));
        assert_eq!(parse(b"\r\n"), Ok(Some((vec![], 2))));
        assert_eq!(parse(b"PING"), Ok(None));
    }

    #[test]
    fn invalid_lengths() {
        for buf in [
            &b"*x\r\n"[..],
            b"*\r\n",
            b"*1x\r\n",
            b"*1\rx",
            b"*1048577\r\n",
        ] {
            assert_eq!(parse(buf), Err(ProtocolError::InvalidMultibulkLength));
        }
        for buf in [
            &b"*1\r\n$-1\r\n"[..],
            b"*1\r\n$x\r\n",
            b"*1\r\n$536870913\r\n",
            b"*1\r\n$99999999999999999999\r\n",
        ] {
            assert_eq!(parse(buf), Err(ProtocolError::InvalidBulkLength));
        }
    }

    #[test]
    fn non_bulk_element_is_rejected() {
        assert_eq!(
            parse(b"*1\r\n:1\r\n"),
            Err(ProtocolError::ExpectedBulk(b':'))
        );
    }

    #[test]
    fn bad_bulk_terminator_is_rejected_as_soon_as_seen() {
        assert_eq!(
            parse(b"*1\r\n$1\r\nabc"),
            Err(ProtocolError::MissingBulkTerminator)
        );
        assert_eq!(
            parse(b"*1\r\n$1\r\nab"),
            Err(ProtocolError::MissingBulkTerminator)
        );
        assert_eq!(
            parse(b"*1\r\n$1\r\na\rb"),
            Err(ProtocolError::MissingBulkTerminator)
        );
    }

    #[test]
    fn overlong_lines_are_rejected() {
        let mut buf = vec![b'*'];
        buf.resize(MAX_LINE_LEN + 2, b'1');
        assert_eq!(parse(&buf), Err(ProtocolError::LineTooLong));

        let inline = vec![b'a'; MAX_LINE_LEN + 1];
        assert_eq!(parse(&inline), Err(ProtocolError::LineTooLong));
        assert_eq!(parse(&inline[..MAX_LINE_LEN]), Ok(None));
    }

    #[test]
    fn integer_parsing() {
        assert_eq!(parse_i64(b"0"), Some(0));
        assert_eq!(parse_i64(b"-12"), Some(-12));
        assert_eq!(parse_i64(b"9223372036854775807"), Some(i64::MAX));
        assert_eq!(parse_i64(b"9223372036854775808"), None);
        assert_eq!(parse_i64(b""), None);
        assert_eq!(parse_i64(b"-"), None);
        assert_eq!(parse_i64(b"+1"), None);
        assert_eq!(parse_i64(b"1 "), None);
    }
}
