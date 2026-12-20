//! OverkillDB server: a shared-nothing, thread-per-core RESP server on
//! io_uring.
//!
//! Every thread runs its own event loop on its own io_uring, accepts its own
//! connections and owns one shard of the keyspace. A request for a key of
//! another shard is handed to the owning thread through a
//! single-producer/single-consumer ring and its reply comes back the same
//! way; no lock is taken on the data path.
//!
//! Layout:
//!
//! - [`command`]: command execution against one shard's store.
//! - [`session`]: per-connection input buffering; turns received bytes into
//!   requests.
//! - [`replies`]: per-connection reply slots; keeps replies in request order
//!   when they complete out of order.
//! - [`dispatch`]: decides which shard executes a request, batches what is
//!   bound for other threads, and splits multi-key commands.
//! - [`bufring`]: memory for the io_uring provided buffer ring.
//! - `server` (Linux only): starts and stops the threads.
//! - `worker` (Linux only): the io_uring event loop of one thread.
//! - `sys` (Linux only): the few system calls made directly.
//!
//! Request parsing and reply encoding come from `overkilldb-resp`, the rings
//! from `overkilldb-spsc`, and each shard is a
//! [`ShardStore`](overkilldb_storage::ShardStore) from `overkilldb-storage`.
//!
//! Everything except `server`, `worker` and `sys` is portable, so its tests
//! run on any host. `unsafe` is confined to [`bufring`], `worker` and `sys`
//! (and, outside this crate, to the ring in `overkilldb-spsc`).

pub mod bufring;
pub mod command;
pub mod dispatch;
pub mod replies;
#[cfg(target_os = "linux")]
pub mod server;
pub mod session;
#[cfg(target_os = "linux")]
mod sys;
#[cfg(target_os = "linux")]
mod worker;
