//! Helpers shared by the integration tests.
//!
//! - [`script`]: random command sequences with the replies a single-threaded
//!   model gives to them. Portable.
//! - [`collections`]: the commands on collections for a store that wraps an
//!   engine. Portable.
//! - [`process`]: starting the server binary and talking to it over TCP.
//!   Linux only, like the server.
//! - [`inside`]: a server inside the test process. Linux only as well.
//! - [`silence`]: what a server is doing that does not answer in time. Linux
//!   only as well.
//! - [`replicated`]: members of replication groups for dispatchers of
//!   replicated shards. Portable; only with the `replication` feature.

// Each test binary uses its own part of this module.
#![allow(dead_code, unused_imports, unused_macros)]

pub mod collections;
#[cfg(target_os = "linux")]
pub mod inside;
#[cfg(target_os = "linux")]
pub mod process;
#[cfg(feature = "replication")]
pub mod replicated;
pub mod script;
#[cfg(target_os = "linux")]
pub mod silence;

/// Thread counts far above the handful most tests use, which the tests of
/// the multi-threaded server run with as well: one ring per ordered pair of
/// threads makes 240 rings at 16 threads and 4,032 at 64.
///
/// `SHARDCOREDB_TEST_THREADS` is a comma-separated list of them, for example
/// `16,32,64`; the default is 16. The machine need not have that many
/// cores.
pub fn many_threads() -> Vec<usize> {
    let list = std::env::var("SHARDCOREDB_TEST_THREADS").unwrap_or_else(|_| "16".to_owned());
    list.split(',')
        .filter(|count| !count.trim().is_empty())
        .map(|count| {
            count
                .trim()
                .parse()
                .unwrap_or_else(|_| panic!("SHARDCOREDB_TEST_THREADS: {count:?} is not a number"))
        })
        .collect()
}
