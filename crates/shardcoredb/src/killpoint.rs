//! Places at which a test has the server end as if it had been killed.
//!
//! What a snapshot and the cutting of a log promise is about the moments
//! between two file operations: a snapshot file that has its name and whose
//! directory is not synced yet, a new log segment that exists while the old
//! ones do too. A signal sent from outside does not hit such a moment on
//! purpose. So the code that starts those file operations names the place
//! it is at ([`reached`]) before each of them, and a server started with
//!
//! ```text
//! SHARDCOREDB_KILL_AT=<place>[:<n>]
//! ```
//!
//! in its environment sends itself `SIGKILL` when the place is reached for
//! the `n`th time (the first, without `n`), on whichever thread gets there:
//! the operation named is never started, and nothing else of the process
//! runs either. Without the variable this does nothing; the variable is
//! read once.
//!
//! With `SHARDCOREDB_STOP_AT` in its place the server stands still there
//! (`SIGSTOP`), for a test that has to wait for something before it ends
//! the server: what the server has sent by then arrives. It goes on if it
//! is told to (`SIGCONT`).
//!
//! The places are named `<what>-<operation>`:
//!
//! * `snapshot-create`, `snapshot-write`, `snapshot-sync`, `snapshot-rename`,
//!   `snapshot-syncdir` and `snapshot-remove`: the file operations of a
//!   snapshot of a replicated shard, the last being the removal of the
//!   files before it;
//! * `log-cut-<operation>`: those that begin a new segment of a shard's log
//!   behind a snapshot (`syncdata` of the segment before, `create`,
//!   `fallocate`, `write`, `sync`, `syncdir`);
//! * `log-remove-<operation>`: those that remove the segments before it
//!   (`remove`, `syncdir`);
//! * `log-append-<operation>` and `log-start-<operation>`: the others of
//!   the log.
//! * `send-chunk`: a piece of a snapshot was read and is about to be
//!   handed to the shard's member for another node;
//! * `install-chunk`, `install-sync`, `install-rename` and
//!   `install-syncdir`: a piece of a snapshot that another node sends is
//!   about to be written and loaded, and the file operations that make the
//!   snapshot durable once it has arrived;
//! * `meta-write` and `meta-rename`: `node.meta` is about to be written
//!   under its temporary name with the members of today, and to be put in
//!   place; also when a shard has caught up that had not since the node
//!   was empty, and at the start of a server on a directory whose
//!   `node.meta` is of an earlier version;
//! * `logs-write` and `logs-rename`: the same if only the `logs` line
//!   changes: when the first start has made the logs, and when a shard has
//!   begun another log file or has its first record;
//! * `founding-write` and `founding-rename`: the same with a step of the
//!   founding of the cluster, which a node waits for. A founder comes here
//!   twice, for the numbers of all founders and for the mark;
//! * `member-propose`: the thread of the first shard is about to propose
//!   a change of the members that a `MEMBER` command asked for;
//! * `member-applied`: the first shard has applied that change, and the
//!   command still waits for the other shards;
//! * `member-follow`: a shard that is not the first is about to propose
//!   the change that brings its members to those of the first.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

struct Armed {
    place: String,
    /// How many more times the place is reached before the signal is sent.
    left: AtomicU64,
    /// `SIGKILL` or `SIGSTOP`.
    signal: libc::c_int,
}

fn armed_at() -> Option<&'static Armed> {
    static ARMED: OnceLock<Option<Armed>> = OnceLock::new();
    ARMED
        .get_or_init(|| {
            let (value, signal) = match std::env::var("SHARDCOREDB_KILL_AT") {
                Ok(value) => (value, libc::SIGKILL),
                Err(_) => (std::env::var("SHARDCOREDB_STOP_AT").ok()?, libc::SIGSTOP),
            };
            let (place, times) = match value.split_once(':') {
                Some((place, times)) => (place, times.parse().ok()?),
                None => (value.as_str(), 1),
            };
            Some(Armed {
                place: place.to_owned(),
                left: AtomicU64::new(times),
                signal,
            })
        })
        .as_ref()
}

/// `true` if the server was started with a place to end at: only then is
/// it worth putting the name of a place together.
pub(crate) fn armed() -> bool {
    armed_at().is_some()
}

/// The server is at `place`. Does not return if this is where it ends, and
/// returns late if it is where it stands still.
pub(crate) fn reached(place: &str) {
    let Some(armed) = armed_at() else {
        return;
    };
    if armed.place == place && armed.left.fetch_sub(1, Ordering::SeqCst) == 1 {
        // SAFETY: no pointers; the signal goes to this process, which does
        // not handle it.
        unsafe {
            libc::kill(libc::getpid(), armed.signal);
        }
        if armed.signal == libc::SIGSTOP {
            return;
        }
        // The signal ends the process before or shortly after `kill`
        // returns; nothing of it may run on.
        loop {
            std::thread::park();
        }
    }
}
