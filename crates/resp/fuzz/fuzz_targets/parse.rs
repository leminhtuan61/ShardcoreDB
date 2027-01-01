//! Arbitrary bytes into the parser.
//!
//! Checks that the parser never panics, that what it reports is within bounds, and that the
//! outcome (requests parsed, then a clean end, an incomplete request or a specific error) is
//! the same whether the input arrives in one read, in two reads split at an arbitrary point,
//! or one byte at a time. In each of these, `Parser::missing` goes on with an incomplete
//! request where the last read ended and has to say what a parser says that starts from its
//! first byte.
//!
//! The first two input bytes choose the limits and the split point; the rest is the stream.

#![no_main]

use libfuzzer_sys::fuzz_target;
use shardcoredb_resp::{Limits, ParseError, Parsed, Parser, Progress};

/// Small enough for the fuzzer to reach every limit quickly.
const SMALL_LIMITS: Limits = Limits {
    max_args: 4,
    max_bulk_len: 16,
    max_inline_len: 24,
};

#[derive(Debug, PartialEq, Eq)]
enum End {
    Clean,
    Incomplete,
    Error(ParseError),
}

/// Drives the parser the way a server does: append each read to a buffer, parse as many
/// requests as it holds, then drop the consumed bytes and keep the rest for the next read.
fn run<'a>(
    parser: &mut Parser,
    reads: impl IntoIterator<Item = &'a [u8]>,
) -> (Vec<Vec<Vec<u8>>>, End) {
    let max_args = parser.limits().max_args;
    let mut commands = Vec::new();
    let mut buf: Vec<u8> = Vec::new();
    let mut progress = Progress::default();
    for read in reads {
        buf.extend_from_slice(read);
        let mut pos = 0;
        while pos < buf.len() {
            let rest = &buf[pos..];
            let missing = parser.missing(rest, &mut progress);
            let parsed = parser.parse(rest);
            match (&missing, &parsed) {
                (Ok(None), Ok(Parsed::Request(_))) => progress = Progress::default(),
                (Ok(Some(missing)), Ok(Parsed::Incomplete { at_least })) => {
                    assert_eq!(missing, at_least);
                }
                // What is wrong with a complete line is found when it is parsed.
                (Ok(None), Err(_)) => assert_ne!(rest[0], b'*'),
                (Err(missing), Err(error)) => assert_eq!(missing, error),
                _ => panic!("{missing:?} missing, but {parsed:?}"),
            }
            match parsed {
                Ok(Parsed::Request(request)) => {
                    let consumed = request.consumed();
                    assert!((1..=rest.len()).contains(&consumed));
                    assert!(request.len() <= max_args);
                    assert_eq!(request.len(), request.spans().len());
                    for (index, span) in request.spans().iter().enumerate() {
                        assert!(span.start <= span.end && span.end <= consumed);
                        assert_eq!(request.get(index), Some(&rest[span.clone()]));
                    }
                    commands.push(request.args().map(<[u8]>::to_vec).collect());
                    pos += consumed;
                }
                Ok(Parsed::Incomplete { at_least }) => {
                    assert!(at_least >= 1);
                    break;
                }
                Err(error) => {
                    // Must not panic and must stay on one line.
                    assert!(!error.to_string().contains(['\r', '\n']));
                    return (commands, End::Error(error));
                }
            }
        }
        buf.drain(..pos);
    }
    let end = if buf.is_empty() {
        End::Clean
    } else {
        End::Incomplete
    };
    (commands, end)
}

fuzz_target!(|data: &[u8]| {
    let [selector, cut, stream @ ..] = data else {
        return;
    };
    let limits = if selector & 1 == 0 {
        Limits::DEFAULT
    } else {
        SMALL_LIMITS
    };
    let mut parser = Parser::with_limits(limits);

    let whole = run(&mut parser, [stream]);

    let cut = usize::from(*cut) % (stream.len() + 1);
    let (head, tail) = stream.split_at(cut);
    assert_eq!(run(&mut parser, [head, tail]), whole, "split at {cut}");

    assert_eq!(run(&mut parser, stream.chunks(1)), whole, "byte by byte");
});
