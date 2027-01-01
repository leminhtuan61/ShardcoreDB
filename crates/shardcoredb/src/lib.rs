//! ShardcoreDB server: a shared-nothing, thread-per-core RESP server on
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
//!   requests, and holds them back while the connection is paused.
//! - [`replies`]: per-connection reply slots; keeps replies in request order
//!   when they complete out of order, and decides when a connection whose
//!   client does not read is paused or closed.
//! - [`dispatch`]: decides which shard executes a request, batches what is
//!   bound for other threads, and splits multi-key commands.
//! - [`eviction`]: the names of the policies for a full server, and what
//!   they need.
//! - [`info`]: the state all threads share for `INFO`, `DBSIZE`, `LASTSAVE`
//!   and the snapshot commands.
//! - [`snapshot`]: the format of snapshot files, and loading them.
//! - [`shardsnap`]: the snapshot files of a shard that snapshots on its own:
//!   their names, the choice among them at start, and the limit on how many
//!   shards write one at the same time.
//! - [`bufring`]: memory for the io_uring provided buffer ring.
//! - [`cluster`]: the settings of a replicated server, and the file that
//!   ties a data directory to them.
//! - `server` (Linux only): starts and stops the threads.
//! - `worker` (Linux only): the io_uring event loop of one thread.
//! - `filejob` (Linux only): file operations as requests on a thread's
//!   io_uring.
//! - `persist` (Linux only): a thread's shard together with its io_uring,
//!   and the writing of snapshot files through it.
//! - `sys` (Linux only): the few system calls made directly.
//! - `killpoint` (Linux only): places at which a test has the server end
//!   as if it had been killed.
//! - `peer` (Linux only, with the `replication` feature): the connections
//!   of a thread to the same thread of the other nodes.
//! - `walfile` (Linux only, with the feature `replication`): the write-ahead
//!   log files of a replicated shard, written through the thread's io_uring.
//!
//! Request parsing and reply encoding come from `shardcoredb-resp`, the rings
//! from `shardcoredb-spsc`, and each shard is a
//! [`ShardStore`](shardcoredb_storage::ShardStore) from `shardcoredb-storage`.
//!
//! Everything except `server`, `worker`, `filejob`, `persist`, `sys`, `peer`
//! and `walfile` is portable, so its tests run on any host. `unsafe` is
//! confined to [`bufring`], `worker`, `filejob`, `persist`, `sys` and `peer`
//! (and, outside this crate, to the ring in `shardcoredb-spsc`).

pub mod bufring;
pub mod cluster;
mod collections;
pub mod command;
pub mod dispatch;
pub mod eviction;
#[cfg(target_os = "linux")]
mod filejob;
pub mod hot;
pub mod info;
#[cfg(target_os = "linux")]
mod killpoint;
#[cfg(all(target_os = "linux", feature = "replication"))]
pub mod peer;
#[cfg(target_os = "linux")]
mod persist;
pub mod replies;
#[cfg(target_os = "linux")]
pub mod server;
pub mod session;
pub mod shardsnap;
pub mod snapshot;
#[cfg(target_os = "linux")]
mod sys;
mod transaction;
#[cfg(all(target_os = "linux", feature = "replication"))]
mod walfile;
#[cfg(target_os = "linux")]
mod worker;
