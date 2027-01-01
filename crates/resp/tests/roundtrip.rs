//! Property tests: requests survive encoding, arbitrary fragmentation and parsing, and the
//! parser's answer never depends on how the input was split into reads.

use proptest::collection::vec;
use proptest::prelude::*;
use proptest::sample::Index;
use shardcoredb_resp::{Limits, ParseError, Parsed, Parser, Progress, encode};

type Command = Vec<Vec<u8>>;

/// How a stream of reads ended.
#[derive(Debug, PartialEq, Eq)]
enum End {
    /// Every byte belonged to a complete request.
    Clean,
    /// The stream stopped in the middle of a request.
    Incomplete,
    /// The parser rejected the input.
    Error(ParseError),
}

/// Drives the parser the way a server does: append each read to a buffer, parse as many
/// requests as it holds, then drop the consumed bytes and keep the rest for the next read.
/// `Parser::missing`, which goes on where the last read ended, must say what a parser says
/// that starts from the first byte.
fn run(parser: &mut Parser, reads: &[&[u8]]) -> (Vec<Command>, End) {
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
                    for span in request.spans() {
                        assert!(span.start <= span.end && span.end <= consumed);
                    }
                    assert!(request.len() <= max_args);
                    commands.push(request.args().map(<[u8]>::to_vec).collect());
                    pos += consumed;
                }
                Ok(Parsed::Incomplete { at_least }) => {
                    assert!(at_least >= 1);
                    break;
                }
                Err(error) => return (commands, End::Error(error)),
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

/// Splits `bytes` into consecutive reads at the given cut points.
fn split<'a>(bytes: &'a [u8], cuts: &[Index]) -> Vec<&'a [u8]> {
    let mut offsets: Vec<usize> = cuts.iter().map(|cut| cut.index(bytes.len() + 1)).collect();
    offsets.push(bytes.len());
    offsets.sort_unstable();
    let mut reads = Vec::new();
    let mut start = 0;
    for offset in offsets {
        reads.push(&bytes[start..offset]);
        start = offset;
    }
    reads
}

/// A command with arbitrary binary arguments, encoded as an array of bulk strings.
fn array_command() -> impl Strategy<Value = (Command, Vec<u8>)> {
    vec(vec(any::<u8>(), 0..48), 0..8).prop_map(|args| {
        let mut bytes = Vec::new();
        encode::command(&mut bytes, &args);
        (args, bytes)
    })
}

/// A command written as an inline line: bare and quoted arguments separated by blanks.
fn inline_command() -> impl Strategy<Value = (Command, Vec<u8>)> {
    let bare = "[!-~&&[^'\"]]{1,12}".prop_map(|arg| (arg.clone().into_bytes(), arg));
    let double =
        "[ -~&&[^\"\\\\]]{0,12}".prop_map(|arg| (arg.clone().into_bytes(), format!("\"{arg}\"")));
    let single = "[ -~&&[^']]{0,12}"
        .prop_filter("no escaped quote", |arg| !arg.ends_with('\\'))
        .prop_map(|arg| (arg.clone().into_bytes(), format!("'{arg}'")));
    let arg = prop_oneof![3 => bare, 1 => double, 1 => single];
    (vec((arg, "[ \t]{1,3}"), 0..8), "[ \t]{0,2}", any::<bool>()).prop_map(
        |(args, leading, crlf)| {
            let mut line = leading;
            let mut command = Vec::new();
            for ((arg, written), separator) in args {
                command.push(arg);
                line.push_str(&written);
                line.push_str(&separator);
            }
            // A line that starts with `*` is an array header, not an inline command.
            if line.starts_with('*') {
                line.insert(0, ' ');
            }
            line.push_str(if crlf { "\r\n" } else { "\n" });
            (command, line.into_bytes())
        },
    )
}

/// A pipeline of commands in both formats: the expected commands and their encoding.
fn pipeline() -> impl Strategy<Value = (Vec<Command>, Vec<u8>)> {
    vec(
        prop_oneof![3 => array_command(), 1 => inline_command()],
        0..10,
    )
    .prop_map(|commands| {
        let (expected, encoded): (Vec<_>, Vec<_>) = commands.into_iter().unzip();
        (expected, encoded.concat())
    })
}

/// Bytes that look enough like RESP to get past the first few checks of the parser.
fn resp_like_bytes() -> impl Strategy<Value = Vec<u8>> {
    let fragment = prop_oneof![
        4 => array_command().prop_map(|(_, bytes)| bytes),
        2 => inline_command().prop_map(|(_, bytes)| bytes),
        2 => vec(any::<u8>(), 0..6),
        1 => "[0-9]{1,3}".prop_map(String::into_bytes),
        4 => prop::sample::select(TOKENS)
        .prop_map(<[u8]>::to_vec),
    ];
    vec(fragment, 0..12).prop_map(|fragments| fragments.concat())
}

/// Pieces of protocol syntax, to be glued together in invalid ways.
const TOKENS: &[&[u8]] = &[
    b"*",
    b"$",
    b"\r\n",
    b"\r",
    b"\n",
    b" ",
    b"'",
    b"\"",
    b"\\",
    b"-1",
    b"0",
    b"*1\r\n",
    b"*2\r\n",
    b"$1\r\n",
    b"$3\r\n",
    b"$0\r\n\r\n",
];

const SMALL_LIMITS: Limits = Limits {
    max_args: 4,
    max_bulk_len: 16,
    max_inline_len: 24,
};

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    /// Encode random commands, split the bytes at random points, parse: the same commands
    /// come back, whatever the split.
    #[test]
    fn commands_round_trip_through_any_split(
        (expected, bytes) in pipeline(),
        cuts in vec(any::<Index>(), 0..8),
    ) {
        let mut parser = Parser::new();
        let (commands, end) = run(&mut parser, &split(&bytes, &cuts));
        prop_assert_eq!(end, End::Clean);
        prop_assert_eq!(commands, expected);
    }

    /// The same, one byte per read: the worst fragmentation possible.
    #[test]
    fn commands_round_trip_byte_by_byte((expected, bytes) in pipeline()) {
        let mut parser = Parser::new();
        let reads: Vec<&[u8]> = bytes.chunks(1).collect();
        let (commands, end) = run(&mut parser, &reads);
        prop_assert_eq!(end, End::Clean);
        prop_assert_eq!(commands, expected);
    }

    /// A truncated pipeline yields exactly the commands that are complete, never an error.
    #[test]
    fn truncated_pipelines_are_incomplete(
        (expected, bytes) in pipeline(),
        cut in any::<Index>(),
    ) {
        let mut parser = Parser::new();
        let cut = cut.index(bytes.len() + 1);
        let (commands, end) = run(&mut parser, &[&bytes[..cut]]);
        prop_assert!(!matches!(end, End::Error(_)), "{:?}", end);
        prop_assert!(commands.len() <= expected.len());
        prop_assert_eq!(&commands[..], &expected[..commands.len()]);
    }

    /// For arbitrary input, valid or not, the outcome (commands parsed, then clean end,
    /// incomplete request or a specific error) does not depend on how the bytes arrive.
    #[test]
    fn outcome_is_independent_of_the_split(
        bytes in resp_like_bytes(),
        cuts in vec(any::<Index>(), 0..8),
        small in any::<bool>(),
    ) {
        let limits = if small { SMALL_LIMITS } else { Limits::DEFAULT };
        let mut parser = Parser::with_limits(limits);
        let whole = run(&mut parser, &[&bytes]);
        let fragmented = run(&mut parser, &split(&bytes, &cuts));
        prop_assert_eq!(&fragmented, &whole);
        let reads: Vec<&[u8]> = bytes.chunks(1).collect();
        let byte_by_byte = run(&mut parser, &reads);
        prop_assert_eq!(&byte_by_byte, &whole);
    }

    /// Purely random bytes never make the parser panic or report nonsense.
    #[test]
    fn random_bytes_do_not_panic(bytes in vec(any::<u8>(), 0..256), small in any::<bool>()) {
        let limits = if small { SMALL_LIMITS } else { Limits::DEFAULT };
        run(&mut Parser::with_limits(limits), &[&bytes]);
    }
}
