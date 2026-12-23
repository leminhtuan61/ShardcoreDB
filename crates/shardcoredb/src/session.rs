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

use shardcoredb_resp::{ParseError, Parsed, Parser, Request};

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
}

impl Session {
    pub fn new() -> Self {
        Self::default()
    }

    /// Bytes of input received and not handled yet.
    pub fn buffered(&self) -> usize {
        self.pending.len() - self.head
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
    /// sessions of a thread.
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
        let result = if self.buffered() == 0 {
            self.release();
            drain(data, parser, on_request).map(|(consumed, missing)| {
                self.pending.extend_from_slice(&data[consumed..]);
                missing
            })
        } else {
            self.append(data);
            if self.buffered() < self.needed {
                return self.check_limit();
            }
            drain(&self.pending[self.head..], parser, on_request).map(|(consumed, missing)| {
                self.head += consumed;
                missing
            })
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
/// that is not known because `on_request` stopped).
fn drain(
    buf: &[u8],
    parser: &mut Parser,
    mut on_request: impl FnMut(Request<'_, '_>, &[u8]) -> Flow,
) -> Result<(usize, usize), ParseError> {
    let mut pos = 0;
    loop {
        match parser.parse(&buf[pos..])? {
            Parsed::Request(request) => {
                let end = pos + request.consumed();
                let flow = on_request(request, &buf[pos..end]);
                pos = end;
                if flow == Flow::Stop {
                    return Ok((pos, 0));
                }
            }
            Parsed::Incomplete { at_least } => return Ok((pos, at_least)),
        }
    }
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
}
