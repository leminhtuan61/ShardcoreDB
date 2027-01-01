//! Structured round trip: encode arbitrary commands as arrays of bulk strings, cut the bytes
//! into arbitrary reads, parse, and expect the same commands back. An incomplete command is
//! only parsed once `Parser::missing`, going on where the last read ended, finds it complete.

#![no_main]

use libfuzzer_sys::fuzz_target;
use shardcoredb_resp::{Parsed, Parser, Progress, encode};

fuzz_target!(|input: (Vec<Vec<Vec<u8>>>, Vec<u8>)| {
    let (commands, read_sizes) = input;

    let mut bytes = Vec::new();
    for command in &commands {
        encode::command(&mut bytes, command);
    }

    let mut parser = Parser::new();
    let mut parsed: Vec<Vec<Vec<u8>>> = Vec::new();
    let mut buf: Vec<u8> = Vec::new();
    let mut progress = Progress::default();
    let mut remaining = &bytes[..];
    // Read sizes come from the fuzzer; once they run out, the rest arrives in one read.
    let mut read_sizes = read_sizes.into_iter();
    while !remaining.is_empty() {
        let size = read_sizes.next().map_or(remaining.len(), |size| {
            usize::from(size).clamp(1, remaining.len())
        });
        let (read, rest) = remaining.split_at(size);
        remaining = rest;
        buf.extend_from_slice(read);

        let mut pos = 0;
        while pos < buf.len() {
            let missing = parser
                .missing(&buf[pos..], &mut progress)
                .expect("encoded commands are valid");
            if let Some(at_least) = missing {
                assert!(
                    at_least <= remaining.len(),
                    "asked for {at_least} more bytes but only {} are left",
                    remaining.len()
                );
                break;
            }
            progress = Progress::default();
            match parser
                .parse(&buf[pos..])
                .expect("encoded commands are valid")
            {
                Parsed::Request(request) => {
                    parsed.push(request.args().map(<[u8]>::to_vec).collect());
                    pos += request.consumed();
                }
                Parsed::Incomplete { .. } => panic!("nothing was missing"),
            }
        }
        buf.drain(..pos);
    }

    assert!(buf.is_empty(), "bytes left over after the last command");
    assert_eq!(parsed, commands);
});
