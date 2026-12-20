//! Per-connection protocol state: turns received bytes into replies.
//!
//! A [`Session`] is independent of how bytes arrive, so the handling of
//! pipelined requests and of requests split across reads is tested here
//! without any I/O.

use overkilldb_resp::{ParseError, Parsed, Parser, encode};
use overkilldb_storage::ShardStore;

use crate::command::Engine;

/// Upper bound on buffered, not yet executable input per connection, matching
/// Redis' default `client-query-buffer-limit`.
const MAX_PENDING_INPUT: usize = 1024 * 1024 * 1024;

/// What the connection should do after [`Session::feed`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Feed {
    /// Keep reading.
    Continue,
    /// The input was invalid: an error reply has been queued; send it and
    /// close the connection.
    Close,
}

#[derive(Debug, Default)]
pub struct Session {
    /// The incomplete request left over from earlier reads, if any.
    pending: Vec<u8>,
    /// Length `pending` must reach before its request can be complete, as
    /// reported by the parser. Until then parsing is not attempted, so a
    /// large value arriving in many reads is not re-parsed on each of them.
    needed: usize,
}

impl Session {
    pub fn new() -> Self {
        Self::default()
    }

    /// Consumes newly received bytes, executes every complete request and
    /// appends the replies, in order, to `out`.
    ///
    /// When no partial request is pending, requests are parsed and executed
    /// straight from `data` with no copy; only an incomplete tail is copied
    /// into the session.
    ///
    /// The parser holds no per-connection state, so one `parser` serves all
    /// sessions of a thread.
    pub fn feed<S: ShardStore>(
        &mut self,
        data: &[u8],
        parser: &mut Parser,
        engine: &mut Engine<S>,
        out: &mut Vec<u8>,
    ) -> Feed {
        let result = if self.pending.is_empty() {
            drain(data, parser, engine, out).map(|(consumed, missing)| {
                self.pending.extend_from_slice(&data[consumed..]);
                missing
            })
        } else {
            self.pending.extend_from_slice(data);
            if self.pending.len() < self.needed {
                return self.check_limit(out);
            }
            drain(&self.pending, parser, engine, out).map(|(consumed, missing)| {
                self.pending.drain(..consumed);
                missing
            })
        };
        match result {
            Ok(missing) => {
                self.needed = self.pending.len().saturating_add(missing);
                self.check_limit(out)
            }
            Err(error) => self.fail(out, &format!("ERR {error}")),
        }
    }

    fn check_limit(&mut self, out: &mut Vec<u8>) -> Feed {
        if self.pending.len() <= MAX_PENDING_INPUT {
            Feed::Continue
        } else {
            self.fail(out, "ERR Protocol error: request too large")
        }
    }

    fn fail(&mut self, out: &mut Vec<u8>, message: &str) -> Feed {
        self.pending = Vec::new();
        self.needed = 0;
        encode::error(out, message);
        Feed::Close
    }
}

/// Executes every complete request at the front of `buf`. Returns how many
/// bytes they occupy and a lower bound on how many more bytes the request
/// after them needs.
fn drain<S: ShardStore>(
    buf: &[u8],
    parser: &mut Parser,
    engine: &mut Engine<S>,
    out: &mut Vec<u8>,
) -> Result<(usize, usize), ParseError> {
    let mut pos = 0;
    loop {
        match parser.parse(&buf[pos..])? {
            Parsed::Request(request) => {
                pos += request.consumed();
                engine.execute(request, out);
            }
            Parsed::Incomplete { at_least } => return Ok((pos, at_least)),
        }
    }
}

#[cfg(test)]
mod tests {
    use overkilldb_storage::HashMapStore;

    use super::*;

    const PIPELINE: &[u8] = b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n\
        *2\r\n$3\r\nGET\r\n$3\r\nkey\r\n\
        PING\r\n\
        *3\r\n$3\r\nDEL\r\n$3\r\nkey\r\n$5\r\nother\r\n\
        *2\r\n$3\r\nGET\r\n$3\r\nkey\r\n\
        *2\r\n$4\r\nPING\r\n$2\r\n\r\n\r\n";
    const REPLIES: &[u8] = b"+OK\r\n$5\r\nvalue\r\n+PONG\r\n:1\r\n$-1\r\n$2\r\n\r\n\r\n";

    /// Feeds `chunks` to a fresh session; returns the replies.
    fn feed_all(chunks: &[&[u8]]) -> (Vec<u8>, Feed) {
        let mut session = Session::new();
        let mut parser = Parser::new();
        let mut engine = Engine::new(HashMapStore::new());
        let mut out = Vec::new();
        for chunk in chunks {
            if session.feed(chunk, &mut parser, &mut engine, &mut out) == Feed::Close {
                return (out, Feed::Close);
            }
        }
        assert!(session.pending.is_empty(), "input left unexecuted");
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
            session.feed(head, &mut parser, &mut engine, &mut out),
            Feed::Continue
        );
        // The parser said exactly how much of the value is missing.
        let set_len = request.len() - 22;
        assert_eq!(session.needed, set_len);
        for chunk in body.chunks(7) {
            assert_eq!(
                session.feed(chunk, &mut parser, &mut engine, &mut out),
                Feed::Continue
            );
        }
        assert!(session.pending.is_empty());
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
}
