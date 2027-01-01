//! The request parser. See the crate documentation for an overview.

use std::fmt;
use std::ops::Range;

/// Limits that bound what a client can make the parser accept.
///
/// The defaults match Redis. The parser never allocates in proportion to a length a client
/// merely *declares*: its only allocation is the argument table, which grows by one entry
/// (two `usize`) per argument actually present in the buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Maximum number of arguments in one request, command name included.
    pub max_args: usize,
    /// Maximum length in bytes of one bulk string argument.
    pub max_bulk_len: usize,
    /// Maximum length in bytes of an inline command line, line terminator excluded.
    pub max_inline_len: usize,
}

impl Limits {
    /// The limits Redis applies by default: 1,048,576 arguments, 512 MiB per bulk string and
    /// 64 KiB per inline command.
    pub const DEFAULT: Self = Self {
        max_args: 1024 * 1024,
        max_bulk_len: 512 * 1024 * 1024,
        max_inline_len: 64 * 1024,
    };
}

impl Default for Limits {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Why a request was rejected.
///
/// Every error is fatal for the connection: the position of the next request is unknown, so
/// the server should send the error and close. The `Display` text follows Redis
/// (`Protocol error: ...`) and contains no line breaks, so it can be sent as is after `ERR`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ParseError {
    /// The array header (`*<count>\r\n`) is not a non-negative decimal number followed by
    /// CRLF.
    InvalidArrayLength,
    /// The request has more arguments than [`Limits::max_args`].
    TooManyArgs,
    /// An array element does not start with `$`: requests may contain only bulk strings.
    ExpectedBulk {
        /// The byte found instead of `$`.
        found: u8,
    },
    /// A bulk string header (`$<length>\r\n`) is not a non-negative decimal number followed
    /// by CRLF.
    InvalidBulkLength,
    /// A bulk string is longer than [`Limits::max_bulk_len`].
    BulkTooLong,
    /// The bytes of a bulk string are not followed by CRLF.
    MissingCrlf,
    /// An inline command line is longer than [`Limits::max_inline_len`].
    InlineTooLong,
    /// An inline command has an opening quote without a matching closing quote, or a closing
    /// quote that is not followed by whitespace.
    UnbalancedQuotes,
    /// An inline command uses quoting that cannot be represented without copying: a
    /// backslash escape inside quotes, or a quote in the middle of an argument. Clients that
    /// need such arguments must send an array of bulk strings.
    UnsupportedInlineQuoting,
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Protocol error: ")?;
        match self {
            Self::InvalidArrayLength => f.write_str("invalid multibulk length"),
            Self::TooManyArgs => f.write_str("too many arguments in request"),
            Self::ExpectedBulk { found } => {
                write!(f, "expected '$', got '{}'", found.escape_ascii())
            }
            Self::InvalidBulkLength => f.write_str("invalid bulk length"),
            Self::BulkTooLong => f.write_str("bulk string too long"),
            Self::MissingCrlf => f.write_str("bulk string not terminated by CRLF"),
            Self::InlineTooLong => f.write_str("too big inline request"),
            Self::UnbalancedQuotes => f.write_str("unbalanced quotes in request"),
            Self::UnsupportedInlineQuoting => f.write_str(
                "inline requests support quotes only around a whole argument, without escapes",
            ),
        }
    }
}

impl std::error::Error for ParseError {}

/// The outcome of [`Parser::parse`] on well-formed input.
#[derive(Debug, Clone, Copy)]
pub enum Parsed<'p, 'b> {
    /// One complete request was found at the start of the buffer.
    Request(Request<'p, 'b>),
    /// The buffer ends before the request does. Append more bytes to the same buffer and
    /// parse again from the same position.
    Incomplete {
        /// A lower bound on the number of bytes still missing; always at least 1. It is exact
        /// while the body of a bulk string is being received, which lets the caller size its
        /// buffer and skip parse attempts that cannot succeed.
        at_least: usize,
    },
}

impl<'p, 'b> Parsed<'p, 'b> {
    /// The request, or `None` if the input was incomplete.
    pub fn request(self) -> Option<Request<'p, 'b>> {
        match self {
            Self::Request(request) => Some(request),
            Self::Incomplete { .. } => None,
        }
    }
}

/// One parsed request: a list of arguments that are slices of the input buffer.
///
/// `'b` is the lifetime of the input buffer and `'p` the borrow of the [`Parser`], whose
/// argument table the request points into. Argument slices carry only `'b`, so they stay
/// usable after the parser is used again.
///
/// A request can have no arguments (`*0\r\n` or a blank inline line). Redis ignores those;
/// callers should advance by [`consumed`](Self::consumed) and send no reply.
#[derive(Clone, Copy)]
pub struct Request<'p, 'b> {
    buf: &'b [u8],
    spans: &'p [Range<usize>],
    consumed: usize,
}

impl<'p, 'b> Request<'p, 'b> {
    /// Number of bytes of the input buffer this request occupies. The next request of a
    /// pipeline, if any, starts at this offset.
    pub fn consumed(&self) -> usize {
        self.consumed
    }

    /// Number of arguments, command name included.
    pub fn len(&self) -> usize {
        self.spans.len()
    }

    /// `true` if the request has no arguments at all.
    pub fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }

    /// The command name: the first argument, or `None` for an empty request.
    pub fn name(&self) -> Option<&'b [u8]> {
        self.get(0)
    }

    /// The argument at `index`; index 0 is the command name.
    pub fn get(&self, index: usize) -> Option<&'b [u8]> {
        self.spans.get(index).map(|span| &self.buf[span.clone()])
    }

    /// All arguments in order, command name first.
    pub fn args(&self) -> Args<'p, 'b> {
        Args {
            buf: self.buf,
            spans: self.spans.iter(),
        }
    }

    /// Byte ranges of the arguments within the buffer passed to [`Parser::parse`], for
    /// callers that need to refer to arguments without holding a borrow of the buffer.
    pub fn spans(&self) -> &'p [Range<usize>] {
        self.spans
    }
}

impl<'p, 'b> IntoIterator for Request<'p, 'b> {
    type Item = &'b [u8];
    type IntoIter = Args<'p, 'b>;

    fn into_iter(self) -> Self::IntoIter {
        self.args()
    }
}

impl fmt::Debug for Request<'_, '_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        struct Escaped<'a>(&'a [u8]);
        impl fmt::Debug for Escaped<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "\"{}\"", self.0.escape_ascii())
            }
        }
        f.debug_struct("Request")
            .field("args", &self.args().map(Escaped).collect::<Vec<_>>())
            .field("consumed", &self.consumed)
            .finish()
    }
}

/// Iterator over the arguments of a [`Request`].
#[derive(Debug, Clone)]
pub struct Args<'p, 'b> {
    buf: &'b [u8],
    spans: std::slice::Iter<'p, Range<usize>>,
}

impl<'b> Iterator for Args<'_, 'b> {
    type Item = &'b [u8];

    fn next(&mut self) -> Option<Self::Item> {
        self.spans.next().map(|span| &self.buf[span.clone()])
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.spans.size_hint()
    }
}

impl DoubleEndedIterator for Args<'_, '_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.spans.next_back().map(|span| &self.buf[span.clone()])
    }
}

impl ExactSizeIterator for Args<'_, '_> {}

/// A RESP2 request parser.
///
/// The parser is stateless between calls apart from an argument table it reuses to avoid
/// allocating per request, so a single instance can parse the requests of any number of
/// connections, one call at a time.
#[derive(Debug, Default)]
pub struct Parser {
    limits: Limits,
    spans: Vec<Range<usize>>,
}

/// How far [`Parser::missing`] has got with a request that is not complete yet.
///
/// It belongs to the bytes of one request, not to a parser: start with the default value for
/// every new request, and keep it with the buffer that the request is being received into.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Progress {
    /// Everything before this offset has been checked and is not looked at again. In an array
    /// it is where the next argument starts, or 0 if the header is not complete.
    pos: usize,
    /// Arguments of the array that start at `pos` or behind it.
    left: usize,
}

/// What a parsing routine found, before it is turned into a [`Parsed`].
enum Step {
    /// A complete request occupying this many bytes; its arguments are in `Parser::spans`.
    Done(usize),
    /// At least this many more bytes are needed.
    More(usize),
}

impl Parser {
    /// A parser with the default [`Limits`].
    pub fn new() -> Self {
        Self::default()
    }

    /// A parser with custom limits.
    pub fn with_limits(limits: Limits) -> Self {
        Self {
            limits,
            spans: Vec::new(),
        }
    }

    /// The limits this parser enforces.
    pub fn limits(&self) -> Limits {
        self.limits
    }

    /// Parses the request at the start of `buf`.
    ///
    /// Bytes after the first complete request are not looked at: call again with
    /// `&buf[request.consumed()..]` to parse the rest of a pipeline. After
    /// [`Parsed::Incomplete`], call again with a buffer that starts at the same byte and has
    /// more data appended; nothing is remembered from the failed attempt, so the buffer may
    /// have been moved or reallocated in between. To not start from the first byte every time
    /// a part of a long request arrives, ask [`missing`](Self::missing) first.
    ///
    /// Malformed input is reported as soon as the offending byte is in the buffer, without
    /// waiting for the rest of the request, with one exception: quoting errors in an inline
    /// command are reported once its line is complete.
    pub fn parse<'b>(&mut self, buf: &'b [u8]) -> Result<Parsed<'_, 'b>, ParseError> {
        self.spans.clear();
        let step = match buf.first() {
            None => Step::More(1),
            Some(b'*') => self.parse_array(buf)?,
            Some(_) => self.parse_inline(buf)?,
        };
        Ok(match step {
            Step::Done(consumed) => Parsed::Request(Request {
                buf,
                spans: &self.spans,
                consumed,
            }),
            Step::More(at_least) => Parsed::Incomplete { at_least },
        })
    }

    /// Whether the request at the start of `buf` is complete: `None` if it is, and [`parse`]
    /// then returns it, or a lower bound on the number of bytes still missing, as in
    /// [`Parsed::Incomplete`].
    ///
    /// Goes on where the last call with the same `progress` stopped. `buf` must start at the
    /// same byte and hold the same data, with more appended; it may have been moved. However
    /// many pieces a request arrives in, looking at each of them this way takes time in
    /// proportion to the length of the request, and parsing it at the end once more.
    ///
    /// # Errors
    ///
    /// The same as [`parse`] returns for `buf`.
    ///
    /// [`parse`]: Self::parse
    pub fn missing(
        &self,
        buf: &[u8],
        progress: &mut Progress,
    ) -> Result<Option<usize>, ParseError> {
        let step = match buf.first() {
            None => Step::More(1),
            Some(b'*') => walk_array(&self.limits, buf, progress, |_| {})?,
            Some(_) => match find_newline(&self.limits, buf, progress.pos)? {
                Some(newline) => Step::Done(newline + 1),
                None => {
                    progress.pos = buf.len();
                    Step::More(1)
                }
            },
        };
        Ok(match step {
            Step::Done(_) => None,
            Step::More(at_least) => Some(at_least),
        })
    }

    /// Parses `*<count>\r\n` followed by `count` bulk strings. `buf[0]` is `*`.
    fn parse_array(&mut self, buf: &[u8]) -> Result<Step, ParseError> {
        let spans = &mut self.spans;
        // The table grows only as arguments are found, never from the count alone.
        walk_array(&self.limits, buf, &mut Progress::default(), |span| {
            spans.push(span);
        })
    }

    /// Parses one line of whitespace-separated arguments, ended by `\n` or `\r\n`.
    fn parse_inline(&mut self, buf: &[u8]) -> Result<Step, ParseError> {
        let Some(newline) = find_newline(&self.limits, buf, 0)? else {
            return Ok(Step::More(1));
        };
        let line = &buf[..newline];
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if line.len() > self.limits.max_inline_len {
            return Err(ParseError::InlineTooLong);
        }

        let mut pos = 0;
        loop {
            while line.get(pos).is_some_and(|&byte| is_inline_space(byte)) {
                pos += 1;
            }
            let Some(&first) = line.get(pos) else {
                break;
            };
            let span = if first == b'"' || first == b'\'' {
                let start = pos + 1;
                let end = find_closing_quote(line, start, first)?;
                // As in Redis, a closing quote must end the argument.
                if line
                    .get(end + 1)
                    .is_some_and(|&byte| !is_inline_space(byte))
                {
                    return Err(ParseError::UnbalancedQuotes);
                }
                pos = end + 1;
                start..end
            } else {
                let start = pos;
                while let Some(&byte) = line.get(pos) {
                    if is_inline_space(byte) {
                        break;
                    }
                    if byte == b'"' || byte == b'\'' {
                        return Err(ParseError::UnsupportedInlineQuoting);
                    }
                    pos += 1;
                }
                start..pos
            };
            if self.spans.len() >= self.limits.max_args {
                return Err(ParseError::TooManyArgs);
            }
            self.spans.push(span);
        }
        Ok(Step::Done(newline + 1))
    }
}

/// Goes through an array of bulk strings, `*<count>\r\n` followed by `count` of them, from
/// where `progress` says, and passes the range of each to `found`. `buf[0]` is `*`. If the
/// array is not complete, `progress` says where to go on.
#[inline(always)]
fn walk_array(
    limits: &Limits,
    buf: &[u8],
    progress: &mut Progress,
    mut found: impl FnMut(Range<usize>),
) -> Result<Step, ParseError> {
    let Progress { mut pos, mut left } = *progress;
    if pos == 0 {
        let header = parse_length(
            buf,
            1,
            limits.max_args,
            ParseError::InvalidArrayLength,
            ParseError::TooManyArgs,
        )?;
        let Some((count, start)) = header else {
            return Ok(Step::More(1));
        };
        (pos, left) = (start, count);
    }
    let missing = loop {
        if left == 0 {
            return Ok(Step::Done(pos));
        }
        match buf.get(pos) {
            None => break 1,
            Some(b'$') => {}
            Some(&found) => return Err(ParseError::ExpectedBulk { found }),
        }
        let header = parse_length(
            buf,
            pos + 1,
            limits.max_bulk_len,
            ParseError::InvalidBulkLength,
            ParseError::BulkTooLong,
        )?;
        let Some((len, start)) = header else {
            break 1;
        };
        let end = start.checked_add(len).ok_or(ParseError::BulkTooLong)?;
        let next = end.checked_add(2).ok_or(ParseError::BulkTooLong)?;
        match buf.get(end..next) {
            Some(b"\r\n") => {}
            Some(_) => return Err(ParseError::MissingCrlf),
            None => {
                // The terminator is not complete yet, but a wrong first byte is already an
                // error.
                if buf.get(end).is_some_and(|&byte| byte != b'\r') {
                    return Err(ParseError::MissingCrlf);
                }
                break next - buf.len();
            }
        }
        found(start..end);
        pos = next;
        left -= 1;
    };
    *progress = Progress { pos, left };
    Ok(Step::More(missing))
}

/// Finds the end of the inline command at the start of `buf`, of which the first `from` bytes
/// are known to hold no `\n`. `None` if there is none yet.
fn find_newline(limits: &Limits, buf: &[u8], from: usize) -> Result<Option<usize>, ParseError> {
    let max = limits.max_inline_len;
    // A line of `max` bytes may be followed by `\r\n`, so the `\n` of an acceptable line is
    // always within the first `max + 2` bytes.
    let window = &buf[..buf.len().min(max.saturating_add(2))];
    let rest = window.get(from..).unwrap_or_default();
    match rest.iter().position(|&byte| byte == b'\n') {
        Some(newline) => Ok(Some(from + newline)),
        None if window.len() > max.saturating_add(1) => Err(ParseError::InlineTooLong),
        None => Ok(None),
    }
}

/// Parses a decimal length followed by CRLF, starting at `buf[pos]`.
///
/// Returns the value and the offset just past the CRLF, or `None` if the buffer ends first.
/// Like Redis, accepts only the canonical form: digits only, no sign, no leading zeros.
/// Returns `too_long` as soon as the digits read so far exceed `max`, so an endless run of
/// digits is rejected without being buffered.
fn parse_length(
    buf: &[u8],
    pos: usize,
    max: usize,
    invalid: ParseError,
    too_long: ParseError,
) -> Result<Option<(usize, usize)>, ParseError> {
    let mut value: usize = 0;
    let mut i = pos;
    loop {
        let Some(&byte) = buf.get(i) else {
            return Ok(None);
        };
        match byte {
            b'0'..=b'9' => {
                if i > pos && value == 0 {
                    // A leading zero.
                    return Err(invalid);
                }
                value = value
                    .checked_mul(10)
                    .and_then(|v| v.checked_add(usize::from(byte - b'0')))
                    .filter(|&v| v <= max)
                    .ok_or(too_long)?;
                i += 1;
            }
            b'\r' if i > pos => {
                return match buf.get(i + 1) {
                    None => Ok(None),
                    Some(b'\n') => Ok(Some((value, i + 2))),
                    Some(_) => Err(invalid),
                };
            }
            _ => return Err(invalid),
        }
    }
}

/// Whitespace that separates inline arguments: the C `isspace` set, as in Redis.
fn is_inline_space(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
}

/// Finds the quote that closes the one opened just before `line[start]`.
fn find_closing_quote(line: &[u8], start: usize, quote: u8) -> Result<usize, ParseError> {
    let mut i = start;
    loop {
        match line.get(i) {
            None => return Err(ParseError::UnbalancedQuotes),
            Some(&byte) if byte == quote => return Ok(i),
            // Redis interprets every backslash inside double quotes, and only `\'` inside
            // single quotes. Either would require rewriting the argument.
            Some(b'\\') if quote == b'"' || line.get(i + 1) == Some(&b'\'') => {
                return Err(ParseError::UnsupportedInlineQuoting);
            }
            Some(_) => i += 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Command = Vec<Vec<u8>>;

    fn cmd(args: &[&str]) -> Command {
        args.iter().map(|arg| arg.as_bytes().to_vec()).collect()
    }

    /// Parses requests from `input` until it is exhausted, incomplete or invalid. Returns
    /// the requests, the number of bytes they consumed and the `at_least` hint if the input
    /// ended with an incomplete request.
    fn parse_all(
        parser: &mut Parser,
        input: &[u8],
    ) -> Result<(Vec<Command>, usize, Option<usize>), ParseError> {
        let mut commands = Vec::new();
        let mut pos = 0;
        while pos < input.len() {
            match parser.parse(&input[pos..])? {
                Parsed::Request(request) => {
                    assert!(request.consumed() > 0);
                    commands.push(request.args().map(<[u8]>::to_vec).collect());
                    pos += request.consumed();
                }
                Parsed::Incomplete { at_least } => return Ok((commands, pos, Some(at_least))),
            }
        }
        Ok((commands, pos, None))
    }

    /// What a connection does with input that arrives in pieces: it asks for what is missing
    /// of a request that was not complete, with the progress made before, and parses when
    /// nothing is. Every answer is compared with that of a parser that starts from the first
    /// byte. Returns the requests and how the input ended.
    fn parse_pieces<'a>(
        limits: Limits,
        pieces: impl IntoIterator<Item = &'a [u8]>,
    ) -> (Vec<Command>, Result<Option<usize>, ParseError>) {
        let mut parser = Parser::with_limits(limits);
        let mut commands = Vec::new();
        let (mut buf, mut progress) = (Vec::new(), Progress::default());
        let mut end = Ok(None);
        for piece in pieces {
            buf.extend_from_slice(piece);
            let mut pos = 0;
            end = Ok(None);
            while pos < buf.len() {
                let rest = &buf[pos..];
                end = parser.missing(rest, &mut progress);
                let whole = match parser.parse(rest) {
                    Ok(Parsed::Incomplete { at_least }) => Ok(Some(at_least)),
                    Ok(Parsed::Request(request)) => {
                        pos += request.consumed();
                        commands.push(request.args().map(<[u8]>::to_vec).collect());
                        Ok(None)
                    }
                    // What is wrong with a complete line is found when it is parsed.
                    Err(error) if end == Ok(None) && rest[0] != b'*' => {
                        return (commands, Err(error));
                    }
                    Err(error) => Err(error),
                };
                assert_eq!(end, whole, "{:?}", rest.escape_ascii().to_string());
                match end {
                    Ok(None) => progress = Progress::default(),
                    Ok(Some(_)) => break,
                    Err(_) => return (commands, end),
                }
            }
            buf.drain(..pos);
        }
        (commands, end)
    }

    /// Parses `input`, which must consist of complete, valid requests only.
    fn parse_ok(input: &[u8]) -> Vec<Command> {
        let (commands, consumed, incomplete) = parse_all(&mut Parser::new(), input).unwrap();
        assert_eq!(incomplete, None, "input ends with an incomplete request");
        assert_eq!(consumed, input.len());
        commands
    }

    fn parse_err(input: &[u8]) -> ParseError {
        parse_err_with(Limits::DEFAULT, input)
    }

    fn parse_err_with(limits: Limits, input: &[u8]) -> ParseError {
        match parse_all(&mut Parser::with_limits(limits), input) {
            Err(error) => error,
            Ok(result) => panic!("expected an error, got {result:?}"),
        }
    }

    const SMALL: Limits = Limits {
        max_args: 3,
        max_bulk_len: 8,
        max_inline_len: 16,
    };

    #[test]
    fn empty_buffer_is_incomplete() {
        let mut parser = Parser::new();
        assert!(matches!(
            parser.parse(b""),
            Ok(Parsed::Incomplete { at_least: 1 })
        ));
    }

    #[test]
    fn array_of_bulk_strings() {
        assert_eq!(parse_ok(b"*1\r\n$4\r\nPING\r\n"), [cmd(&["PING"])]);
        assert_eq!(
            parse_ok(b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n"),
            [cmd(&["SET", "key", "value"])]
        );
    }

    #[test]
    fn request_accessors() {
        let buf = b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n*1\r\n";
        let mut parser = Parser::new();
        let request = parser.parse(buf).unwrap().request().unwrap();
        assert_eq!(request.consumed(), 22);
        assert_eq!(request.len(), 2);
        assert!(!request.is_empty());
        assert_eq!(request.name(), Some(&b"GET"[..]));
        assert_eq!(request.get(1), Some(&b"key"[..]));
        assert_eq!(request.get(2), None);
        assert_eq!(request.spans(), [8..11, 17..20]);
        assert_eq!(request.args().len(), 2);
        assert_eq!(request.args().next_back(), Some(&b"key"[..]));
        assert_eq!(
            request.into_iter().collect::<Vec<_>>(),
            [&b"GET"[..], &b"key"[..]]
        );
        assert_eq!(
            format!("{request:?}"),
            r#"Request { args: ["GET", "key"], consumed: 22 }"#
        );
    }

    #[test]
    fn arguments_are_slices_of_the_input() {
        let buf = b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\nGET  'a key'\r\n".to_vec();
        let range = buf.as_ptr_range();
        let mut parser = Parser::new();
        let mut pos = 0;
        let mut seen = 0;
        while pos < buf.len() {
            let request = parser.parse(&buf[pos..]).unwrap().request().unwrap();
            for (arg, span) in request.args().zip(request.spans()) {
                assert!(range.contains(&arg.as_ptr()));
                assert_eq!(arg, &buf[pos + span.start..pos + span.end]);
                seen += 1;
            }
            pos += request.consumed();
        }
        assert_eq!(seen, 4);
    }

    #[test]
    fn arguments_outlive_the_parser_borrow() {
        let buf = b"*1\r\n$1\r\na\r\n*1\r\n$1\r\nb\r\n";
        let mut parser = Parser::new();
        let first = parser.parse(buf).unwrap().request().unwrap();
        let (a, consumed) = (first.name().unwrap(), first.consumed());
        let b = parser.parse(&buf[consumed..]).unwrap().request().unwrap();
        assert_eq!((a, b.name().unwrap()), (&b"a"[..], &b"b"[..]));
    }

    #[test]
    fn bulk_strings_are_binary_safe() {
        assert_eq!(
            parse_ok(b"*3\r\n$0\r\n\r\n$6\r\n\r\n\0*$\xff\r\n$2\r\n\r\n\r\n"),
            [vec![
                b"".to_vec(),
                b"\r\n\0*$\xff".to_vec(),
                b"\r\n".to_vec()
            ]]
        );
    }

    #[test]
    fn empty_array_is_an_empty_request() {
        let mut parser = Parser::new();
        let request = parser.parse(b"*0\r\n").unwrap().request().unwrap();
        assert!(request.is_empty());
        assert_eq!(request.name(), None);
        assert_eq!(request.consumed(), 4);
    }

    #[test]
    fn inline_commands() {
        assert_eq!(parse_ok(b"PING\r\n"), [cmd(&["PING"])]);
        assert_eq!(parse_ok(b"PING\n"), [cmd(&["PING"])]);
        assert_eq!(
            parse_ok(b"SET key value\r\n"),
            [cmd(&["SET", "key", "value"])]
        );
        assert_eq!(
            parse_ok(b"  SET \t key\x0b\x0c value \r \r\n"),
            [cmd(&["SET", "key", "value"])]
        );
        // Bytes that are special only at the start of an array element.
        assert_eq!(
            parse_ok(b"$3 +OK :1 a*b\n"),
            [cmd(&["$3", "+OK", ":1", "a*b"])]
        );
        assert_eq!(
            parse_ok(b"k\0\xff v\n"),
            [vec![b"k\0\xff".to_vec(), b"v".to_vec()]]
        );
    }

    #[test]
    fn inline_blank_lines_are_empty_requests() {
        assert_eq!(
            parse_ok(b"\r\n\n  \t\r\nPING\r\n"),
            [cmd(&[]), cmd(&[]), cmd(&[]), cmd(&["PING"])]
        );
    }

    #[test]
    fn inline_quotes() {
        assert_eq!(
            parse_ok(b"SET \"a key\" 'a value'\r\n"),
            [cmd(&["SET", "a key", "a value"])]
        );
        assert_eq!(parse_ok(b"SET \"\" ''\n"), [cmd(&["SET", "", ""])]);
        assert_eq!(parse_ok(b"'it\"s' \"it's\"\n"), [cmd(&["it\"s", "it's"])]);
        // Inside single quotes a backslash is literal unless it escapes a quote.
        assert_eq!(parse_ok(b"'a\\nb'\n"), [cmd(&["a\\nb"])]);
        // Outside quotes a backslash is an ordinary byte.
        assert_eq!(parse_ok(b"a\\ b\n"), [cmd(&["a\\", "b"])]);
    }

    #[test]
    fn inline_quote_errors() {
        for input in [
            &b"GET \"key\n"[..],
            b"GET 'key\n",
            b"GET \"k\"x\n",
            b"'a''b'\n",
            b"'\n",
        ] {
            assert_eq!(parse_err(input), ParseError::UnbalancedQuotes, "{input:?}");
        }
        for input in [
            &b"GET \"a\\nb\"\n"[..],
            b"GET \"a\\\"b\"\n",
            b"GET 'a\\'b'\n",
            b"GET it's\n",
            b"GET a\"b c\"\n",
        ] {
            assert_eq!(
                parse_err(input),
                ParseError::UnsupportedInlineQuoting,
                "{input:?}"
            );
        }
    }

    #[test]
    fn pipeline_of_mixed_requests() {
        let input = b"*1\r\n$4\r\nPING\r\nGET key\r\n*0\r\n*2\r\n$3\r\nDEL\r\n$1\r\nk\r\nPING\n";
        assert_eq!(
            parse_ok(input),
            [
                cmd(&["PING"]),
                cmd(&["GET", "key"]),
                cmd(&[]),
                cmd(&["DEL", "k"]),
                cmd(&["PING"]),
            ]
        );
    }

    /// Streams used by the split-point tests: every request format and edge case that
    /// parses successfully.
    const VALID_STREAMS: &[&[u8]] = &[
        b"*1\r\n$4\r\nPING\r\n",
        b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n",
        b"*3\r\n$0\r\n\r\n$6\r\n\r\n\0*$\xff\r\n$2\r\n\r\n\r\n",
        b"*0\r\n",
        b"*12\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\nd\r\n$1\r\ne\r\n$1\r\nf\r\n$1\r\ng\r\n\
          $1\r\nh\r\n$1\r\ni\r\n$1\r\nj\r\n$1\r\nk\r\n$10\r\n0123456789\r\n",
        b"PING\r\n",
        b"PING\n",
        b"  SET \t key  value \r\n",
        b"SET \"a key\" 'a value'\r\n",
        b"\r\n",
        b"*1\r\n$4\r\nPING\r\nGET key\r\n*0\r\n\n*2\r\n$3\r\nDEL\r\n$1\r\nk\r\nPING\n",
    ];

    /// For every prefix of every valid stream: the complete requests in the prefix are
    /// parsed, the rest is reported as incomplete and never as an error, and the `at_least`
    /// hint never asks for more bytes than are actually missing.
    #[test]
    fn every_prefix_of_valid_input() {
        let mut parser = Parser::new();
        for stream in VALID_STREAMS {
            // End offset of each request in the stream.
            let mut ends = Vec::new();
            let mut pos = 0;
            while pos < stream.len() {
                pos += parser
                    .parse(&stream[pos..])
                    .unwrap()
                    .request()
                    .unwrap()
                    .consumed();
                ends.push(pos);
            }
            let expected = parse_ok(stream);

            for cut in 0..=stream.len() {
                let (commands, consumed, incomplete) = parse_all(&mut parser, &stream[..cut])
                    .unwrap_or_else(|error| panic!("{error} at cut {cut} of {stream:?}"));
                let complete = ends.iter().take_while(|&&end| end <= cut).count();
                assert_eq!(commands, expected[..complete], "cut {cut} of {stream:?}");
                assert_eq!(consumed, ends[..complete].last().copied().unwrap_or(0));
                match incomplete {
                    None => assert_eq!(consumed, cut),
                    Some(at_least) => {
                        let missing = ends[complete] - cut;
                        assert!(
                            (1..=missing).contains(&at_least),
                            "at_least {at_least}, missing {missing}, cut {cut} of {stream:?}"
                        );
                    }
                }
            }
        }
    }

    /// Feeding a stream in two reads split at any point yields the same requests as one
    /// read, when the caller keeps unconsumed bytes at the front of a buffer as a server
    /// does.
    #[test]
    fn every_split_point_of_valid_input() {
        let mut parser = Parser::new();
        for stream in VALID_STREAMS {
            let expected = parse_ok(stream);
            for cut in 0..=stream.len() {
                let mut commands = Vec::new();
                let mut buf = Vec::new();
                for chunk in [&stream[..cut], &stream[cut..]] {
                    buf.extend_from_slice(chunk);
                    let (parsed, consumed, _) = parse_all(&mut parser, &buf).unwrap();
                    commands.extend(parsed);
                    buf.drain(..consumed);
                }
                assert!(buf.is_empty());
                assert_eq!(commands, expected, "cut {cut} of {stream:?}");
            }
        }
    }

    /// Streams that end in an error, and some that are only too long for small limits.
    const INVALID_STREAMS: &[&[u8]] = &[
        b"PING\r\n*2\r\n$4\r\nPING\r\n$x\r\n",
        b"*3\r\n$1\r\na\r\n$1\r\nb\r\n:1\r\n",
        b"*2\r\n$1\r\na\r\n$3\r\nabcd\r\n",
        b"*2\r\n$1\r\na\r\n$3\r\nabc\rx",
        b"*1\r\r\n",
        b"*01\r\n",
        b"*2\r\n$1\r\na\r\n$-1\r\n",
        b"*4\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\nd\r\n",
        b"*2\r\n$1\r\na\r\n$9\r\n012345678\r\n",
        b"GET 0123456789abcdef\r\n",
        b"0123456789abcdef\r\r\n",
        b"a b c d\r\n",
        b"GET \"key\r\n",
        b"GET it's\n",
    ];

    /// Going on where the last piece ended gives the same requests, hints and errors as
    /// starting from the first byte: cut in two at every byte, in three at every pair of
    /// them, and byte by byte.
    #[test]
    fn going_on_gives_what_starting_again_does() {
        for limits in [Limits::DEFAULT, SMALL] {
            for stream in VALID_STREAMS.iter().chain(INVALID_STREAMS) {
                let whole = parse_pieces(limits, [*stream]);
                assert_eq!(parse_pieces(limits, stream.chunks(1)), whole, "{stream:?}");
                for first in 0..=stream.len() {
                    for second in first..=stream.len() {
                        let pieces = [&stream[..first], &stream[first..second], &stream[second..]];
                        assert_eq!(
                            parse_pieces(limits, pieces),
                            whole,
                            "cut at {first} and {second}: {stream:?}"
                        );
                    }
                }
            }
        }
    }

    /// What has been looked at is not looked at again, so the work for a request does not
    /// depend on the number of pieces it arrives in: here it is destroyed behind the back of
    /// the parser, except for the first byte, which says what kind of request it is.
    #[test]
    fn what_has_been_checked_is_not_looked_at_again() {
        let mut array = Vec::new();
        crate::encode::command(&mut array, (0..1_000).map(|i| vec![b'v'; i % 7 + 4]));
        let mut inline = b"PING ".to_vec();
        inline.resize(60_000, b'x');
        inline.extend_from_slice(b"\r\n");
        for (request, step, unchecked) in [(&array, 100, 20), (&inline, 1_000, 0)] {
            let parser = Parser::new();
            let (mut buf, mut progress) = (request.clone(), Progress::default());
            for end in (step..request.len()).step_by(step) {
                let missing = parser.missing(&buf[..end], &mut progress).unwrap();
                assert!(missing.is_some_and(|missing| missing <= request.len() - end));
                // All but the argument that is not complete.
                assert!(progress.pos + unchecked >= end, "{progress:?} at {end}");
                buf[1..progress.pos].fill(b'\n');
            }
            assert_eq!(parser.missing(&buf, &mut progress), Ok(None));
        }
    }

    #[test]
    fn at_least_is_exact_inside_a_bulk_body() {
        let mut parser = Parser::new();
        let stream = b"*1\r\n$10\r\n0123456789\r\n";
        for cut in 9..stream.len() {
            let Parsed::Incomplete { at_least } = parser.parse(&stream[..cut]).unwrap() else {
                panic!("complete at cut {cut}");
            };
            assert_eq!(at_least, stream.len() - cut);
        }
    }

    #[test]
    fn malformed_array_header() {
        for input in [
            &b"*\r\n"[..],
            b"*-1\r\n",
            b"*+1\r\n",
            b"*a\r\n",
            b"*1a\r\n",
            b"*01\r\n",
            b"*00\r\n",
            b"* 1\r\n",
            b"*1 \r\n",
            b"*1\n",
            b"*1\r\r\n",
            b"*1\rx",
            b"*1.0\r\n",
            b"**1\r\n",
        ] {
            assert_eq!(
                parse_err(input),
                ParseError::InvalidArrayLength,
                "{input:?}"
            );
        }
    }

    #[test]
    fn malformed_bulk_header() {
        for input in [
            &b"*1\r\n$\r\n"[..],
            b"*1\r\n$-1\r\n",
            b"*1\r\n$+1\r\na\r\n",
            b"*1\r\n$x\r\n",
            b"*1\r\n$1x\r\n",
            b"*1\r\n$01\r\na\r\n",
            b"*1\r\n$1\na\r\n",
            b"*1\r\n$1\rXa\r\n",
            b"*2\r\n$1\r\na\r\n$ 1\r\nb\r\n",
        ] {
            assert_eq!(parse_err(input), ParseError::InvalidBulkLength, "{input:?}");
        }
    }

    #[test]
    fn array_elements_must_be_bulk_strings() {
        assert_eq!(
            parse_err(b"*1\r\n+PING\r\n"),
            ParseError::ExpectedBulk { found: b'+' }
        );
        assert_eq!(
            parse_err(b"*2\r\n$1\r\na\r\n:1\r\n"),
            ParseError::ExpectedBulk { found: b':' }
        );
        assert_eq!(
            parse_err(b"*1\r\n*1\r\n$1\r\na\r\n"),
            ParseError::ExpectedBulk { found: b'*' }
        );
        assert_eq!(
            parse_err(b"*1\r\n\r\n"),
            ParseError::ExpectedBulk { found: b'\r' }
        );
    }

    #[test]
    fn bulk_body_must_end_with_crlf() {
        for input in [
            &b"*1\r\n$3\r\nabcd\r\n"[..],
            b"*1\r\n$3\r\nabc\n\r",
            b"*1\r\n$3\r\nabc\rx",
            b"*1\r\n$3\r\nabcXY",
            // Detected from the first wrong byte, before the second arrives.
            b"*1\r\n$3\r\nabcX",
            b"*1\r\n$0\r\nX",
        ] {
            assert_eq!(parse_err(input), ParseError::MissingCrlf, "{input:?}");
        }
    }

    #[test]
    fn errors_are_reported_before_the_request_is_complete() {
        assert_eq!(parse_err(b"*x"), ParseError::InvalidArrayLength);
        assert_eq!(parse_err(b"*2\r\n$x"), ParseError::InvalidBulkLength);
        assert_eq!(
            parse_err(b"*2\r\n:"),
            ParseError::ExpectedBulk { found: b':' }
        );
    }

    #[test]
    fn errors_after_valid_requests_in_a_pipeline() {
        assert_eq!(
            parse_err(b"PING\r\n*1\r\n$4\r\nPING\r\n*1\r\n$x\r\n"),
            ParseError::InvalidBulkLength
        );
    }

    #[test]
    fn array_length_limit() {
        assert_eq!(
            parse_ok(b"*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n").len(),
            1
        );
        assert!(
            parse_all(
                &mut Parser::with_limits(SMALL),
                b"*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n"
            )
            .is_ok()
        );
        // Rejected from the header alone.
        assert_eq!(parse_err_with(SMALL, b"*4\r\n"), ParseError::TooManyArgs);
        assert_eq!(parse_err_with(SMALL, b"*4"), ParseError::TooManyArgs);
        assert_eq!(parse_err(b"*1048577\r\n"), ParseError::TooManyArgs);
        assert_eq!(
            parse_err(b"*99999999999999999999999999999999999999"),
            ParseError::TooManyArgs
        );
        assert_eq!(
            parse_err_with(SMALL, b"a b c d\r\n"),
            ParseError::TooManyArgs
        );
    }

    #[test]
    fn bulk_length_limit() {
        assert!(parse_all(&mut Parser::with_limits(SMALL), b"*1\r\n$8\r\n01234567\r\n").is_ok());
        // Rejected from the header alone, before any of the body is buffered.
        assert_eq!(
            parse_err_with(SMALL, b"*1\r\n$9\r\n"),
            ParseError::BulkTooLong
        );
        assert_eq!(parse_err_with(SMALL, b"*1\r\n$9"), ParseError::BulkTooLong);
        assert_eq!(parse_err(b"*1\r\n$536870913\r\n"), ParseError::BulkTooLong);
        assert_eq!(
            parse_err(b"*1\r\n$99999999999999999999999999999999999999"),
            ParseError::BulkTooLong
        );
    }

    #[test]
    fn limits_can_be_usize_max() {
        let limits = Limits {
            max_args: usize::MAX,
            max_bulk_len: usize::MAX,
            max_inline_len: usize::MAX,
        };
        let mut parser = Parser::with_limits(limits);
        assert_eq!(parser.limits(), limits);
        assert_eq!(
            parse_all(&mut parser, b"*1\r\n$1\r\na\r\nPING\r\n")
                .unwrap()
                .0,
            [cmd(&["a"]), cmd(&["PING"])]
        );
        let huge = format!("*1\r\n${}\r\nabc", usize::MAX);
        assert_eq!(
            parse_all(&mut parser, huge.as_bytes()).unwrap_err(),
            ParseError::BulkTooLong
        );
        let overflow = format!("*{}0\r\n", usize::MAX);
        assert_eq!(
            parse_all(&mut parser, overflow.as_bytes()).unwrap_err(),
            ParseError::TooManyArgs
        );
    }

    #[test]
    fn inline_length_limit() {
        let mut parser = Parser::with_limits(SMALL);
        // Exactly 16 bytes, with either terminator.
        assert!(parse_all(&mut parser, b"0123456789abcdef\r\n").is_ok());
        assert!(parse_all(&mut parser, b"0123456789abcdef\n").is_ok());
        assert_eq!(
            parse_err_with(SMALL, b"0123456789abcdefg\r\n"),
            ParseError::InlineTooLong
        );
        assert_eq!(
            parse_err_with(SMALL, b"0123456789abcdefg\n"),
            ParseError::InlineTooLong
        );
        // Without a line terminator: incomplete while the line could still fit, then
        // rejected without waiting for more input.
        assert!(matches!(
            parser.parse(b"0123456789abcdef"),
            Ok(Parsed::Incomplete { .. })
        ));
        assert!(matches!(
            parser.parse(b"0123456789abcdef\r"),
            Ok(Parsed::Incomplete { .. })
        ));
        assert_eq!(
            parse_err_with(SMALL, b"0123456789abcdefgh"),
            ParseError::InlineTooLong
        );
        assert_eq!(
            parse_err(&vec![b'a'; 64 * 1024 + 2]),
            ParseError::InlineTooLong
        );
    }

    #[test]
    fn declared_lengths_do_not_allocate() {
        let mut parser = Parser::new();
        assert!(matches!(
            parser.parse(b"*1048576\r\n$536870912\r\nabc"),
            Ok(Parsed::Incomplete {
                at_least: 536870911
            })
        ));
        assert_eq!(parser.spans.capacity(), 0);
    }

    #[test]
    fn parser_is_reusable_after_an_error() {
        let mut parser = Parser::new();
        assert!(parser.parse(b"*2\r\n$1\r\na\r\n$x").is_err());
        let request = parser.parse(b"PING\r\n").unwrap().request().unwrap();
        assert_eq!(request.len(), 1);
    }

    #[test]
    fn error_messages() {
        let messages = [
            (ParseError::InvalidArrayLength, "invalid multibulk length"),
            (ParseError::TooManyArgs, "too many arguments in request"),
            (
                ParseError::ExpectedBulk { found: b'+' },
                "expected '$', got '+'",
            ),
            (
                ParseError::ExpectedBulk { found: b'\r' },
                "expected '$', got '\\r'",
            ),
            (
                ParseError::ExpectedBulk { found: 0xff },
                "expected '$', got '\\xff'",
            ),
            (ParseError::InvalidBulkLength, "invalid bulk length"),
            (ParseError::BulkTooLong, "bulk string too long"),
            (
                ParseError::MissingCrlf,
                "bulk string not terminated by CRLF",
            ),
            (ParseError::InlineTooLong, "too big inline request"),
            (ParseError::UnbalancedQuotes, "unbalanced quotes in request"),
            (
                ParseError::UnsupportedInlineQuoting,
                "inline requests support quotes only around a whole argument, without escapes",
            ),
        ];
        for (error, message) in messages {
            let text = error.to_string();
            assert_eq!(text, format!("Protocol error: {message}"));
            assert!(!text.contains(['\r', '\n']));
        }
    }
}
