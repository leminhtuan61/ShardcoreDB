//! Per-connection protocol state: turns received bytes into replies.
//!
//! A [`Session`] is independent of how bytes arrive, so the handling of
//! pipelined requests and of requests split across reads is tested here
//! without any I/O.

use std::ops::Range;

use crate::command;
use crate::db::Db;
use crate::protocol::{self, ProtocolError};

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
    /// Scratch space for the argument ranges of the request being executed.
    args: Vec<Range<usize>>,
}

impl Session {
    pub fn new() -> Self {
        Self::default()
    }

    /// Consumes newly received bytes, executes every complete request against
    /// `db` and appends the replies, in order, to `out`.
    ///
    /// When no partial request is pending, requests are parsed and executed
    /// straight from `data` with no copy; only an incomplete tail is copied
    /// into the session.
    pub fn feed(&mut self, data: &[u8], db: &mut Db, out: &mut Vec<u8>) -> Feed {
        let result = if self.pending.is_empty() {
            drain(data, &mut self.args, db, out).map(|consumed| {
                self.pending.extend_from_slice(&data[consumed..]);
            })
        } else {
            self.pending.extend_from_slice(data);
            drain(&self.pending, &mut self.args, db, out).map(|consumed| {
                self.pending.drain(..consumed);
            })
        };
        match result {
            Ok(()) if self.pending.len() <= MAX_PENDING_INPUT => Feed::Continue,
            Ok(()) => self.fail(out, ProtocolError::InvalidBulkLength),
            Err(error) => self.fail(out, error),
        }
    }

    fn fail(&mut self, out: &mut Vec<u8>, error: ProtocolError) -> Feed {
        self.pending = Vec::new();
        command::protocol_error(out, error);
        Feed::Close
    }
}

/// Executes every complete request at the front of `buf`; returns how many
/// bytes they occupy.
fn drain(
    buf: &[u8],
    args: &mut Vec<Range<usize>>,
    db: &mut Db,
    out: &mut Vec<u8>,
) -> Result<usize, ProtocolError> {
    let mut pos = 0;
    while let Some(consumed) = protocol::parse_request(&buf[pos..], args)? {
        if !args.is_empty() {
            command::execute(db, &buf[pos..], args, out);
        }
        pos += consumed;
    }
    Ok(pos)
}

#[cfg(test)]
mod tests {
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
        let mut db = Db::new();
        let mut out = Vec::new();
        for chunk in chunks {
            if session.feed(chunk, &mut db, &mut out) == Feed::Close {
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
