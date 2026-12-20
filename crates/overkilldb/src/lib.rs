//! OverkillDB server: a single-threaded RESP server on an io_uring event loop.
//!
//! Layout:
//!
//! - [`protocol`]: request framing (a minimal RESP request parser).
//! - [`db`]: the keyspace (a plain `HashMap` for now).
//! - [`command`]: command execution and reply encoding.
//! - [`session`]: per-connection input buffering; turns received bytes into replies.
//! - [`bufring`]: memory for the io_uring provided buffer ring.
//! - `server` (Linux only): the io_uring event loop.
//!
//! Everything except `server` is portable, so its unit tests run on any host.
//! `unsafe` is confined to [`bufring`] and `server`.

pub mod bufring;
pub mod command;
pub mod db;
pub mod protocol;
#[cfg(target_os = "linux")]
pub mod server;
pub mod session;
