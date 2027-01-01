//! Zero-copy, incremental RESP2 request parser and a small reply encoder.
//!
//! # Parsing requests
//!
//! [`Parser::parse`] looks at the start of a byte buffer and returns one of:
//!
//! - [`Parsed::Request`]: one complete request. Its arguments are slices of the input buffer
//!   (nothing is copied) and [`Request::consumed`] says how many bytes it occupied, so the
//!   caller can parse the next request of a pipeline from `&buf[consumed..]`.
//! - [`Parsed::Incomplete`]: the buffer holds only part of a request. Read more bytes, append
//!   them to the same buffer and call `parse` again from the same position.
//! - `Err(`[`ParseError`]`)`: the input is not a valid request or exceeds a limit in
//!   [`Limits`]. The stream cannot be resynchronised: reply with the error and close the
//!   connection.
//!
//! Two request formats are accepted, as in Redis:
//!
//! - an array of bulk strings, `*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n`, which is what every client
//!   library and `redis-cli` send;
//! - an inline command, `GET key\r\n`, which is what a human types into `nc` or `telnet`:
//!   arguments separated by blanks and ended by `\n` or `\r\n`. An argument may be wrapped
//!   in single or double quotes to include blanks, but escape sequences (`"\n"`, `"\x00"`)
//!   are rejected because decoding them would require copying; binary arguments need the
//!   array format. Any request whose first byte is `*` is read as an array.
//!
//! The parser keeps no state between calls except a reusable argument table, so one `Parser`
//! can serve every connection of a thread. A caller that receives a long request in many
//! pieces keeps a [`Progress`] with them and asks [`Parser::missing`], which goes on where the
//! last piece ended, before it parses.
//!
//! ```
//! use shardcoredb_resp::{Parsed, Parser};
//!
//! let mut parser = Parser::new();
//! // Two pipelined requests and the beginning of a third.
//! let buf = b"*1\r\n$4\r\nPING\r\nGET key\r\n*2\r\n$3\r\nGET";
//! let mut pos = 0;
//! let mut names = Vec::new();
//! loop {
//!     match parser.parse(&buf[pos..])? {
//!         Parsed::Request(request) => {
//!             pos += request.consumed();
//!             // `*0\r\n` and blank inline lines are requests with no arguments: skip them.
//!             if let Some(name) = request.name() {
//!                 names.push(name);
//!             }
//!         }
//!         // Keep `buf[pos..]`, read more and try again.
//!         Parsed::Incomplete { .. } => break,
//!     }
//! }
//! assert_eq!(names, [&b"PING"[..], &b"GET"[..]]);
//! assert_eq!(&buf[pos..], b"*2\r\n$3\r\nGET");
//! # Ok::<(), shardcoredb_resp::ParseError>(())
//! ```
//!
//! # Encoding replies
//!
//! The functions in [`encode`] append RESP2 replies to a `Vec<u8>`.
//!
//! ```
//! use shardcoredb_resp::encode;
//!
//! let mut out = Vec::new();
//! encode::simple_string(&mut out, "OK");
//! encode::bulk_string(&mut out, b"value");
//! encode::null(&mut out);
//! assert_eq!(out, b"+OK\r\n$5\r\nvalue\r\n$-1\r\n");
//! ```

#![forbid(unsafe_code)]

pub mod encode;
mod parse;

pub use parse::{Args, Limits, ParseError, Parsed, Parser, Progress, Request};
