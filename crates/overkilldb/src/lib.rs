//! OverkillDB server: a single-threaded RESP server on an io_uring event loop.
//!
//! Layout:
//!
//! - [`command`]: command execution against one shard's store.
//! - [`session`]: per-connection input buffering; turns received bytes into replies.
//! - [`bufring`]: memory for the io_uring provided buffer ring.
//! - `server` (Linux only): the io_uring event loop.
//!
//! Request parsing and reply encoding come from `overkilldb-resp`; the keyspace
//! is a [`ShardStore`](overkilldb_storage::ShardStore) from `overkilldb-storage`.
//!
//! Everything except `server` is portable, so its unit tests run on any host.
//! `unsafe` is confined to [`bufring`] and `server`.

pub mod bufring;
pub mod command;
#[cfg(target_os = "linux")]
pub mod server;
pub mod session;
