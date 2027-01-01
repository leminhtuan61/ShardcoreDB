//! Per-connection protocol state: turns received bytes into requests.
//!
//! A [`Session`] is independent of how bytes arrive and of how requests are
//! executed, so the handling of pipelined requests and of requests split
//! across reads is tested here without any I/O.
//!
//! The caller can stop in the middle of the input it has received
//! ([`Flow::Stop`]) and go on later. That is how a connection whose replies
//! are not being read is held back: its remaining requests stay here,
//! unparsed, until there is room for their replies again.

use shardcoredb_resp::{ParseError, Parsed, Parser, Progress, Request};

use crate::dispatch::PREFETCH_BATCH;

/// Upper bound on buffered, not yet executable input per connection, matching
/// Redis' default `client-query-buffer-limit`.
const MAX_PENDING_INPUT: usize = 1024 * 1024 * 1024;
/// A session without buffered input does not keep a buffer larger than this.
const MAX_IDLE_CAPACITY: usize = 64 * 1024;

/// The input was invalid and the stream cannot be resynchronised: send this
/// error reply after the replies to the requests before it, then close the
/// connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtocolError(pub String);

/// What [`Session::feed`] does after a request has been handled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flow {
    /// Go on with the next request.
    Continue,
    /// Stop: keep the rest of the input, unparsed, for a later call.
    Stop,
    /// Stop like [`Stop`](Self::Stop), and keep this request too: the
    /// later call begins with it.
    Again,
}

/// What [`Session::feed_ahead`] passes to its caller.
pub enum Input<'a, 'p, 'b> {
    /// A complete request to handle, and the bytes it was parsed from.
    Request(Request<'p, 'b>, &'b [u8]),
    /// Argument 1 (the key, for most commands) of each of the next requests
    /// that has one, in order: a hint of what they will read.
    Ahead(&'a [&'b [u8]]),
}

#[derive(Debug, Default)]
pub struct Session {
    /// Input that has been received and not handled: `pending[head..]`. It
    /// is an incomplete request left over from earlier reads, or whatever
    /// followed the request at which the caller stopped.
    pending: Vec<u8>,
    /// Start of the unhandled input in `pending`. Requests are taken from
    /// the front without moving the rest each time.
    head: usize,
    /// Length the unhandled input must reach before its first request can be
    /// complete, as reported by the parser. Until then parsing is not
    /// attempted, so a large value arriving in many reads is not re-parsed
    /// on each of them.
    needed: usize,
    /// How much of that request has been looked at, if it is known to be
    /// incomplete: a command of many arguments that arrives in many reads
    /// is not parsed from its first byte on each of them either.
    progress: Progress,
}

impl Session {
    pub fn new() -> Self {
        Self::default()
    }

    /// Bytes of input received and not handled yet.
    pub fn buffered(&self) -> usize {
        self.pending.len() - self.head
    }

    /// How many bytes have to be buffered before the input is looked at
    /// again.
    pub fn needed(&self) -> usize {
        self.needed
    }

    /// Consumes newly received bytes and calls `on_request` for every
    /// complete request, in order, for as long as it returns
    /// [`Flow::Continue`]. The second argument of `on_request` is the
    /// request exactly as it was received (the bytes the first argument was
    /// parsed from).
    ///
    /// Once `on_request` returns [`Flow::Stop`], the rest of the input is
    /// kept as it is. A later call, with more input or with none, picks up
    /// at the request after the one that stopped: no request is skipped,
    /// repeated or reordered.
    ///
    /// When no input is buffered, requests are parsed straight from `data`
    /// with no copy; only what is left over is copied into the session.
    ///
    /// The parser holds no per-connection state, so one `parser` serves all
    /// sessions of a thread. How far it got with a request that is not
    /// complete is kept here.
    ///
    /// # Errors
    ///
    /// On invalid input. The requests before it have been passed to
    /// `on_request`.
    pub fn feed(
        &mut self,
        data: &[u8],
        parser: &mut Parser,
        on_request: impl FnMut(Request<'_, '_>, &[u8]) -> Flow,
    ) -> Result<(), ProtocolError> {
        let mut on_request = on_request;
        self.feed_once(data, parser, |input| match input {
            Input::Request(request, raw) => on_request(request, raw),
            Input::Ahead(_) => Flow::Continue,
        })
    }

    /// The same as [`feed_ahead`](Self::feed_ahead) for a caller that has
    /// no use for the keys of the requests to come: nothing is looked
    /// ahead at, there is no [`Input::Ahead`], and every request is parsed
    /// once.
    pub fn feed_once(
        &mut self,
        data: &[u8],
        parser: &mut Parser,
        handle: impl FnMut(Input<'_, '_, '_>) -> Flow,
    ) -> Result<(), ProtocolError> {
        self.feed_each::<false>(data, parser, handle)
    }

    /// The same as [`feed`](Self::feed), with one more kind of call: before
    /// the requests of a pipeline are handled, the keys of up to
    /// [`PREFETCH_BATCH`] of them are passed in one [`Input::Ahead`]. That
    /// is where the caller can start loading what the requests will read,
    /// so that their cache misses overlap. What `handle` returns for it is
    /// ignored.
    ///
    /// Keys are only passed ahead when more than one complete request is
    /// buffered; a lone request is handled as by `feed`, parsed once. The
    /// requests of a pipeline are parsed twice: once to look ahead, once to
    /// be handled.
    pub fn feed_ahead(
        &mut self,
        data: &[u8],
        parser: &mut Parser,
        handle: impl FnMut(Input<'_, '_, '_>) -> Flow,
    ) -> Result<(), ProtocolError> {
        self.feed_each::<true>(data, parser, handle)
    }

    /// [`feed_ahead`](Self::feed_ahead) if `AHEAD`, else
    /// [`feed_once`](Self::feed_once).
    #[inline(always)]
    fn feed_each<const AHEAD: bool>(
        &mut self,
        data: &[u8],
        parser: &mut Parser,
        mut handle: impl FnMut(Input<'_, '_, '_>) -> Flow,
    ) -> Result<(), ProtocolError> {
        let result = if self.buffered() == 0 {
            self.release();
            drain::<AHEAD>(data, parser, &mut handle).map(|(consumed, missing)| {
                self.pending.extend_from_slice(&data[consumed..]);
                missing
            })
        } else {
            self.append(data);
            if self.buffered() < self.needed {
                return self.check_limit();
            }
            let input = &self.pending[self.head..];
            match parser.missing(input, &mut self.progress) {
                Ok(None) => {
                    self.progress = Progress::default();
                    drain::<AHEAD>(input, parser, &mut handle).map(|(consumed, missing)| {
                        self.head += consumed;
                        missing
                    })
                }
                Ok(Some(missing)) => Ok(missing),
                Err(error) => Err(error),
            }
        };
        match result {
            Ok(missing) => {
                self.needed = self.buffered().saturating_add(missing);
                if self.buffered() == 0 {
                    self.release();
                }
                self.check_limit()
            }
            Err(error) => Err(self.fail(format!("ERR {error}"))),
        }
    }

    /// Keeps newly received bytes without parsing them, behind the input
    /// already buffered. They are handled by the next call of
    /// [`feed`](Self::feed).
    ///
    /// # Errors
    ///
    /// If more input is buffered than a connection may have.
    pub fn hold(&mut self, data: &[u8]) -> Result<(), ProtocolError> {
        self.append(data);
        self.check_limit()
    }

    /// Drops the buffered input.
    pub fn clear(&mut self) {
        self.pending = Vec::new();
        self.head = 0;
        self.needed = 0;
        self.progress = Progress::default();
    }

    fn append(&mut self, data: &[u8]) {
        // Reclaim the handled part before growing, once it is at least half
        // of the buffer: each byte is then moved a bounded number of times.
        if self.head > 0 && self.head >= self.pending.len() / 2 {
            self.pending.drain(..self.head);
            self.head = 0;
        }
        self.pending.extend_from_slice(data);
    }

    /// Empties the buffer once all of it has been handled.
    fn release(&mut self) {
        debug_assert_eq!(self.buffered(), 0);
        self.head = 0;
        if self.pending.capacity() > MAX_IDLE_CAPACITY {
            self.pending = Vec::new();
        } else {
            self.pending.clear();
        }
    }

    fn check_limit(&mut self) -> Result<(), ProtocolError> {
        if self.buffered() <= MAX_PENDING_INPUT {
            Ok(())
        } else {
            Err(self.fail("ERR Protocol error: request too large".to_owned()))
        }
    }

    fn fail(&mut self, message: String) -> ProtocolError {
        self.clear();
        ProtocolError(message)
    }
}

/// Passes the complete requests at the front of `buf` to `on_request`, until
/// it asks to stop. Returns how many bytes the handled requests occupy and a
/// lower bound on how many more bytes the request after them needs (0 if
/// that is not known because `on_request` stopped). With `AHEAD`, the keys
/// of the requests of a pipeline are passed on before the requests.
fn drain<const AHEAD: bool>(
    buf: &[u8],
    parser: &mut Parser,
    handle: &mut impl FnMut(Input<'_, '_, '_>) -> Flow,
) -> Result<(usize, usize), ParseError> {
    let mut pos = 0;
    // End of the requests whose keys have been passed ahead.
    let mut looked_at = 0;
    loop {
        let mut parsed = parser.parse(&buf[pos..])?;
        if AHEAD
            && let Parsed::Request(request) = &parsed
            && pos >= looked_at
            && pos + request.consumed() < buf.len()
        {
            // More input follows this request: look ahead, then parse this
            // one again (the parser's argument table was reused).
            looked_at = look_ahead(&buf[pos..], parser, handle) + pos;
            parsed = parser.parse(&buf[pos..])?;
        }
        match parsed {
            Parsed::Request(request) => {
                let end = pos + request.consumed();
                match handle(Input::Request(request, &buf[pos..end])) {
                    Flow::Continue => pos = end,
                    Flow::Stop => return Ok((end, 0)),
                    Flow::Again => return Ok((pos, 0)),
                }
            }
            Parsed::Incomplete { at_least } => return Ok((pos, at_least)),
        }
    }
}

/// Parses up to [`PREFETCH_BATCH`] complete requests at the front of `buf`
/// and passes their keys to `ahead` if there are at least two. Returns the
/// length of the requests looked at. Invalid input ends the look ahead; it
/// is reported when it is reached by `drain`.
fn look_ahead(
    buf: &[u8],
    parser: &mut Parser,
    handle: &mut impl FnMut(Input<'_, '_, '_>) -> Flow,
) -> usize {
    let mut keys: [&[u8]; PREFETCH_BATCH] = [&[]; PREFETCH_BATCH];
    let (mut pos, mut requests, mut n) = (0, 0, 0);
    while requests < PREFETCH_BATCH {
        let Ok(Parsed::Request(request)) = parser.parse(&buf[pos..]) else {
            break;
        };
        if let Some(key) = request.get(1) {
            keys[n] = key;
            n += 1;
        }
        pos += request.consumed();
        requests += 1;
    }
    if requests > 1 {
        handle(Input::Ahead(&keys[..n]));
    }
    pos
}

#[cfg(test)]
mod tests {
    use shardcoredb_resp::encode;
    use shardcoredb_storage::HashMapStore;

    use super::*;
    use crate::command::Engine;

    const PIPELINE: &[u8] = b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n\
        *2\r\n$3\r\nGET\r\n$3\r\nkey\r\n\
        PING\r\n\
        *3\r\n$3\r\nDEL\r\n$3\r\nkey\r\n$5\r\nother\r\n\
        *2\r\n$3\r\nGET\r\n$3\r\nkey\r\n\
        *2\r\n$4\r\nPING\r\n$2\r\n\r\n\r\n";
    const REPLIES: &[u8] = b"+OK\r\n$5\r\nvalue\r\n+PONG\r\n:1\r\n$-1\r\n$2\r\n\r\n\r\n";

    /// What the connection does after its input was fed.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Feed {
        Continue,
        Close,
    }

    /// Feeds one chunk, executing its requests on `engine`. A protocol error
    /// is appended to the replies, as the server does.
    fn feed(
        session: &mut Session,
        chunk: &[u8],
        parser: &mut Parser,
        engine: &mut Engine<HashMapStore>,
        out: &mut Vec<u8>,
    ) -> Feed {
        let mut raw_matches = true;
        let result = session.feed(chunk, parser, |request, raw| {
            raw_matches &= raw.len() == request.consumed();
            engine.execute(request, out);
            Flow::Continue
        });
        assert!(raw_matches, "the raw request is not what was parsed");
        match result {
            Ok(()) => Feed::Continue,
            Err(ProtocolError(message)) => {
                encode::error(out, &message);
                Feed::Close
            }
        }
    }

    /// Feeds `chunks` to a fresh session; returns the replies.
    fn feed_all(chunks: &[&[u8]]) -> (Vec<u8>, Feed) {
        let mut session = Session::new();
        let mut parser = Parser::new();
        let mut engine = Engine::new(HashMapStore::new());
        let mut out = Vec::new();
        for chunk in chunks {
            if feed(&mut session, chunk, &mut parser, &mut engine, &mut out) == Feed::Close {
                return (out, Feed::Close);
            }
        }
        assert_eq!(session.buffered(), 0, "input left unexecuted");
        (out, Feed::Continue)
    }

    #[test]
    fn pipeline_in_one_read() {
        assert_eq!(feed_all(&[PIPELINE]), (REPLIES.to_vec(), Feed::Continue));
    }

    #[test]
    fn pipeline_one_byte_at_a_time() {
        let chunks: Vec<&[u8]> = PIPELINE.chunks(1).collect();
        assert_eq!(feed_all(&chunks), (REPLIES.to_vec(), Feed::Continue));
    }

    #[test]
    fn pipeline_split_at_every_pair_of_offsets() {
        for first in 0..=PIPELINE.len() {
            for second in first..=PIPELINE.len() {
                let chunks = [
                    &PIPELINE[..first],
                    &PIPELINE[first..second],
                    &PIPELINE[second..],
                ];
                assert_eq!(
                    feed_all(&chunks),
                    (REPLIES.to_vec(), Feed::Continue),
                    "split at {first} and {second}"
                );
            }
        }
    }

    #[test]
    fn a_large_value_is_not_parsed_until_it_has_arrived() {
        let value = vec![b'v'; 10_000];
        let mut request = Vec::new();
        encode::command(&mut request, [&b"SET"[..], b"big", &value]);
        request.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$3\r\nbig\r\n");

        let mut session = Session::new();
        let mut parser = Parser::new();
        let mut engine = Engine::new(HashMapStore::new());
        let mut out = Vec::new();
        let (head, body) = request.split_at(40);
        assert_eq!(
            feed(&mut session, head, &mut parser, &mut engine, &mut out),
            Feed::Continue
        );
        // The parser said exactly how much of the value is missing.
        let set_len = request.len() - 22;
        assert_eq!(session.needed, set_len);
        for chunk in body.chunks(7) {
            assert_eq!(
                feed(&mut session, chunk, &mut parser, &mut engine, &mut out),
                Feed::Continue
            );
        }
        assert_eq!(session.buffered(), 0);
        let mut expected = b"+OK\r\n".to_vec();
        encode::bulk_string(&mut expected, &value);
        assert_eq!(out, expected);
    }

    /// A command of many arguments costs the same however many reads it
    /// arrives in: what has been looked at is not looked at again. Here it
    /// is destroyed in between, and put back for when the command is parsed.
    #[test]
    fn a_long_command_is_not_parsed_from_the_start_on_each_read() {
        let mut request = Vec::new();
        let args: Vec<Vec<u8>> = (0..5_000).map(|i| vec![b'k'; i % 9]).collect();
        encode::command(
            &mut request,
            [vec![b"PING".to_vec()], args.clone()].concat(),
        );
        // In front of it a request that is complete, behind it another.
        let input = [b"PING first\r\n", &request[..], b"PING last\r\n"].concat();

        let (mut session, mut parser) = (Session::new(), Parser::new());
        let mut seen = Vec::new();
        for chunk in input.chunks(100) {
            let mut handled = false;
            session
                .feed(chunk, &mut parser, |request, _| {
                    handled = true;
                    seen.push(
                        request
                            .args()
                            .skip(1)
                            .map(<[u8]>::to_vec)
                            .collect::<Vec<_>>(),
                    );
                    Flow::Continue
                })
                .unwrap();
            if !handled && session.buffered() > 200 && session.buffered() < request.len() - 200 {
                let head = session.head;
                let all = session.pending[head..].to_vec();
                // Two arguments at the end at most are not done with.
                session.pending[head + 1..][..all.len() - 30].fill(b'!');
                session
                    .feed(b"", &mut parser, |_, _| Flow::Continue)
                    .unwrap();
                session.pending[head..].copy_from_slice(&all);
            }
        }
        assert_eq!(
            seen,
            [vec![b"first".to_vec()], args, vec![b"last".to_vec()]]
        );
        assert_eq!(session.progress, Progress::default());
    }

    #[test]
    fn replies_before_a_protocol_error_are_kept() {
        let (out, feed) = feed_all(&[b"PING\r\n*1\r\n", b"$x\r\n", b"PING\r\n"]);
        assert_eq!(feed, Feed::Close);
        assert_eq!(
            out,
            b"+PONG\r\n-ERR Protocol error: invalid bulk length\r\n"
        );
    }

    #[test]
    fn empty_requests_produce_no_reply() {
        assert_eq!(
            feed_all(&[b"\r\n*0\r\n\r\nPING\r\n"]),
            (b"+PONG\r\n".to_vec(), Feed::Continue)
        );
    }

    /// Feeds `chunks`, stopping after every `stop_every`-th request and
    /// holding what arrives while stopped; `resume_after` chunks later the
    /// held input is taken up again.
    fn feed_with_stops(chunks: &[&[u8]], stop_every: usize, resume_after: usize) -> Vec<u8> {
        let mut session = Session::new();
        let mut parser = Parser::new();
        let mut engine = Engine::new(HashMapStore::new());
        let mut out = Vec::new();
        let mut handled = 0;
        let mut stopped_for = None;
        let mut step = |session: &mut Session, chunk: &[u8], out: &mut Vec<u8>| {
            let mut stopped = false;
            session
                .feed(chunk, &mut parser, |request, _| {
                    engine.execute(request, out);
                    handled += 1;
                    stopped = handled % stop_every == 0;
                    if stopped { Flow::Stop } else { Flow::Continue }
                })
                .unwrap();
            stopped
        };
        for chunk in chunks {
            match stopped_for {
                Some(chunks) if chunks < resume_after => {
                    session.hold(chunk).unwrap();
                    stopped_for = Some(chunks + 1);
                }
                _ => stopped_for = step(&mut session, chunk, &mut out).then_some(0),
            }
        }
        // Whatever is still held.
        while session.buffered() > 0 {
            step(&mut session, b"", &mut out);
        }
        out
    }

    #[test]
    fn stopping_and_resuming_loses_and_reorders_nothing() {
        for chunk_size in [1, 3, 17, 64, PIPELINE.len()] {
            let chunks: Vec<&[u8]> = PIPELINE.chunks(chunk_size).collect();
            for stop_every in 1..=7 {
                for resume_after in 0..=4 {
                    assert_eq!(
                        feed_with_stops(&chunks, stop_every, resume_after),
                        REPLIES,
                        "chunks of {chunk_size}, stop every {stop_every}, resume after \
                         {resume_after}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_stop_keeps_the_rest_of_the_input() {
        let mut session = Session::new();
        let mut parser = Parser::new();
        let mut seen = Vec::new();
        let input = b"PING a\r\nPING b\r\nPING c\r\nPING";
        session
            .feed(input, &mut parser, |request, _| {
                seen.push(request.get(1).unwrap().to_vec());
                Flow::Stop
            })
            .unwrap();
        assert_eq!(seen, [b"a"]);
        assert_eq!(session.buffered(), input.len() - 8);

        // No new input: the next request, and only that one.
        session
            .feed(b"", &mut parser, |request, _| {
                seen.push(request.get(1).unwrap().to_vec());
                Flow::Stop
            })
            .unwrap();
        assert_eq!(seen, [b"a", b"b"]);

        // Input held in the meantime is behind what was there before.
        session.hold(b" d\r\nPING e\r\n").unwrap();
        session
            .feed(b"", &mut parser, |request, _| {
                seen.push(request.get(1).unwrap().to_vec());
                Flow::Continue
            })
            .unwrap();
        assert_eq!(seen, [b"a", b"b", b"c", b"d", b"e"]);
        assert_eq!(session.buffered(), 0);
    }

    #[test]
    fn a_request_can_be_kept_and_handled_again() {
        let input = b"PING a\r\nPING b\r\nPING c\r\n";
        for chunk_size in [1, 5, input.len()] {
            let mut session = Session::new();
            let mut parser = Parser::new();
            let mut seen = Vec::new();
            let mut again = 0;
            let mut feed = |session: &mut Session, data: &[u8]| {
                let result = session.feed(data, &mut parser, |request, _| {
                    seen.extend_from_slice(request.get(1).unwrap());
                    if seen.ends_with(b"b") && again < 2 {
                        again += 1;
                        return Flow::Again;
                    }
                    Flow::Continue
                });
                result.unwrap();
            };
            for chunk in input.chunks(chunk_size) {
                feed(&mut session, chunk);
            }
            while session.buffered() > 0 {
                feed(&mut session, b"");
            }
            assert_eq!(seen, b"abbbc", "chunks of {chunk_size}");
        }
    }

    #[test]
    fn handled_input_is_reclaimed() {
        let mut session = Session::new();
        let mut parser = Parser::new();
        let request = b"PING\r\n";
        let mut handled = 0;
        session
            .feed(&request.repeat(10_000), &mut parser, |_, _| {
                handled += 1;
                Flow::Stop
            })
            .unwrap();
        // One request per call, with as much new input held each time: the
        // buffer must not keep what has been handled.
        while session.buffered() > 0 {
            if handled < 30_000 {
                session.hold(request).unwrap();
            }
            session
                .feed(b"", &mut parser, |_, _| {
                    handled += 1;
                    Flow::Stop
                })
                .unwrap();
            assert!(session.pending.len() <= 2 * session.buffered() + request.len());
        }
        assert_eq!(handled, 10_000 + 29_999);
        assert!(session.pending.capacity() <= MAX_IDLE_CAPACITY);
    }

    /// Feeds `chunks` with `feed_ahead` and records, in order, what was
    /// passed: `ahead:k1,k2` for keys passed ahead, the command and key for
    /// a request.
    fn feed_ahead_all(chunks: &[&[u8]], stop_every: usize) -> Vec<String> {
        let mut session = Session::new();
        let mut parser = Parser::new();
        let mut events = Vec::new();
        let mut handled = 0;
        let mut feed = |session: &mut Session, chunk: &[u8]| {
            session
                .feed_ahead(chunk, &mut parser, |input| match input {
                    Input::Request(request, _) => {
                        let args: Vec<_> = request
                            .args()
                            .map(|arg| String::from_utf8_lossy(arg).into_owned())
                            .collect();
                        events.push(args.join(" "));
                        handled += 1;
                        if handled % stop_every == 0 {
                            Flow::Stop
                        } else {
                            Flow::Continue
                        }
                    }
                    Input::Ahead(keys) => {
                        let keys: Vec<_> = keys
                            .iter()
                            .map(|key| String::from_utf8_lossy(key).into_owned())
                            .collect();
                        events.push(format!("ahead:{}", keys.join(",")));
                        Flow::Continue
                    }
                })
                .unwrap();
        };
        for chunk in chunks {
            feed(&mut session, chunk);
        }
        while session.buffered() > 0 {
            feed(&mut session, b"");
        }
        events
    }

    fn get(key: &str) -> Vec<u8> {
        format!("*2\r\n$3\r\nGET\r\n${}\r\n{key}\r\n", key.len()).into_bytes()
    }

    #[test]
    fn a_lone_request_is_not_looked_ahead_of() {
        let events = feed_ahead_all(&[&get("a"), &get("b")], usize::MAX);
        assert_eq!(events, ["GET a", "GET b"]);
    }

    #[test]
    fn keys_of_a_pipeline_are_passed_ahead_in_batches() {
        let keys: Vec<String> = (0..40).map(|i| format!("k{i}")).collect();
        let mut input: Vec<u8> = keys.iter().flat_map(|key| get(key)).collect();
        // A request without a key and an incomplete one at the end.
        input.extend_from_slice(b"PING\r\n*2\r\n$3\r\nGET\r\n$2\r\nk");
        let events = feed_ahead_all(&[&input, b"x\r\n"], usize::MAX);

        let mut expected = Vec::new();
        // The last batch looked at also holds PING, which has no key, and
        // stops at the incomplete request.
        for chunk in keys.chunks(PREFETCH_BATCH) {
            expected.push(format!("ahead:{}", chunk.join(",")));
            expected.extend(chunk.iter().map(|key| format!("GET {key}")));
        }
        expected.push("PING".into());
        // Completed by the second read, alone: not looked ahead of.
        expected.push("GET kx".into());
        assert_eq!(events, expected);
    }

    #[test]
    fn feed_once_passes_the_same_requests_and_nothing_ahead() {
        let input: Vec<u8> = (0..50).flat_map(|i| get(&format!("key{i}"))).collect();
        let requests: Vec<String> = (0..50).map(|i| format!("GET key{i}")).collect();
        for split in [1, 7, 23, 100, input.len()] {
            for stop_every in [1, 3, 16, usize::MAX] {
                let mut session = Session::new();
                let mut parser = Parser::new();
                let (mut events, mut handled) = (Vec::new(), 0);
                let mut chunks: Vec<&[u8]> = input.chunks(split).collect();
                // A stop leaves input behind: fed nothing, the session
                // goes on with it.
                chunks.extend(std::iter::repeat_n(&[][..], 50));
                for chunk in chunks {
                    session
                        .feed_once(chunk, &mut parser, |input| match input {
                            Input::Request(request, raw) => {
                                assert_eq!(raw.len(), request.consumed());
                                let args: Vec<_> = request
                                    .args()
                                    .map(|arg| String::from_utf8_lossy(arg).into_owned())
                                    .collect();
                                events.push(args.join(" "));
                                handled += 1;
                                if handled % stop_every == 0 {
                                    Flow::Stop
                                } else {
                                    Flow::Continue
                                }
                            }
                            Input::Ahead(_) => panic!("nothing is looked ahead at"),
                        })
                        .unwrap();
                }
                assert_eq!(events, requests, "split {split}, stop every {stop_every}");
            }
        }
    }

    #[test]
    fn looking_ahead_changes_nothing_with_stops_and_any_split() {
        let input: Vec<u8> = (0..50).flat_map(|i| get(&format!("key{i}"))).collect();
        let requests: Vec<String> = (0..50).map(|i| format!("GET key{i}")).collect();
        for split in [1, 7, 23, 100, input.len()] {
            for stop_every in [1, 3, 16, usize::MAX] {
                let chunks: Vec<&[u8]> = input.chunks(split).collect();
                let events = feed_ahead_all(&chunks, stop_every);
                let handled: Vec<&String> =
                    events.iter().filter(|e| !e.starts_with("ahead:")).collect();
                assert_eq!(handled, requests.iter().collect::<Vec<_>>());
                // Every key passed ahead is that of a request not yet handled.
                for (at, event) in events.iter().enumerate() {
                    if let Some(keys) = event.strip_prefix("ahead:") {
                        let next: Vec<&str> = events[at + 1..]
                            .iter()
                            .filter(|e| !e.starts_with("ahead:"))
                            .take(keys.split(',').count())
                            .map(|e| e.strip_prefix("GET ").unwrap())
                            .collect();
                        assert_eq!(keys.split(',').collect::<Vec<_>>(), next);
                    }
                }
            }
        }
    }
}
