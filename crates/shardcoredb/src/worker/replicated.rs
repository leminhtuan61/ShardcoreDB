//! The event loop of a thread whose shard is replicated.
//!
//! On a server started with `--peers`, a command on a key is not executed
//! when it arrives. The dispatcher hands it to the shard's member of its
//! replication group ([`dispatch::replicated`](crate::dispatch::replicated)),
//! which says when it runs: a write once its log entry is in the shard's
//! log file, synced, and committed; a read once the member has confirmed
//! that it still leads. This module is the part of the loop that keeps the
//! member going. The member does no I/O and reads no clock, so every
//! iteration of the loop does this for it, around what the loop does
//! anyway:
//!
//! ```text
//! reap                    completions of the log file are recorded by the file
//! begin_replicated        the member is told how far its log is written and
//!                         synced; a log that failed ends the server here.
//!                         Then one tick if the tick interval has passed, for
//!                         the member and for the connections to other nodes
//!                         (a thread that is late gives it in end_replicated)
//! bytes of other nodes    on_peer: what arrives on a connection to another node
//!                         goes through its link into the member, frame by frame
//! requests of clients     dispatch_replicated: writes and reads are handed in
//!                         (not executed)
//! batches of other threads    the same, for the keys of this shard
//! end_replicated          once: the member puts together what follows from all
//!                         of it. Committed writes are executed and reads run,
//!                         their replies complete reply slots or go into the
//!                         batches for other threads; refusals are answered.
//!                         The frames for other nodes are appended to the output
//!                         of their connections. The bytes for the log are
//!                         queued on the log file's job, one write and at most
//!                         one sync per iteration.
//!                         The member hands out a bounded part of what is
//!                         committed; if more is left, the loop does not sleep
//!                         before the next iteration
//! sweep, cleaner          by the time the log has been applied up to
//! send                    the replies of this iteration leave with the one
//!                         submit that also starts the write of the log
//! ```
//!
//! A write is therefore acknowledged at the earliest in the iteration after
//! the one that took it: the completion of its log write (and sync) ends
//! the wait of the loop, the member is told, and the same
//! [`end_replicated`](Worker::end_replicated) commits and executes it. While
//! a write of the log is in the kernel, what further iterations want
//! written queues up behind it and goes out as one write when it completes
//! ([`WalFile`]); that is all the batching there is, and it needs no timer.
//!
//! # Nodes
//!
//! `--peers` names every node of the cluster. Each shard is a group with
//! one member per node, and the thread of a shard talks to the same thread
//! of every other node over connections of its own ([`peer`](crate::peer)):
//! it listens on the node's peer port plus its own number, on the address
//! the server is bound to. What the member has for other nodes
//! ([`Output::frames`]) is routed to those connections by the shard's
//! [`Links`], which also take the handshake and the frames out of what
//! arrives; a frame for a node that is not connected is dropped, and the
//! protocol sends again what matters.
//!
//! The leaders of all shards are brought to one node by the policy of the
//! members, which see each other through the [`NodeStatus`] that the
//! threads of the node share. The thread publishes the state of its shard
//! there at every tick and after every iteration, and figures for `INFO`
//! at every tick.
//!
//! A node whose handshake is not accepted (another cluster id, another
//! number of threads, another layout of the shards) is refused: the
//! connection is closed and the difference is written to the error output
//! with the value of either side, once per difference and thread. If that
//! happens on a node of which no thread has accepted the handshake of any
//! other node since it started, the node takes itself for the one that is
//! set up wrongly and stops with that message. (Of two nodes that meet
//! first and differ, both stop: neither can tell which of them is right.)
//!
//! On a server that is alone in its cluster every shard is a group of one
//! member, and the frames it has are for nobody. It listens for other
//! nodes all the same: one may come that knows this node from a cluster
//! it was a member of before (see *The founding*). Everything else is the
//! same: a write is acknowledged only after
//! it is in the log file (and synced, see below), and a restart rebuilds
//! each shard from its newest snapshot and the log behind it.
//!
//! # Members
//!
//! The members of a shard's group change, by entries of its log
//! ([`shardcoredb_replication::members`]). The thread follows the members
//! of **its own shard**, whatever the other shards of the node have got
//! to: whenever they have changed ([`Replica::members_version`]),
//!
//! * the transport connects to the members as they are now, and to the
//!   nodes that `--peers` or `node.meta` name and that the group has not
//!   left behind ([`Roster::others`](crate::cluster::Roster::others)); a
//!   node that is no longer among them is not dialled any more, what was
//!   being read of a snapshot for it is given up, and its connection is
//!   closed once it has been sent the members
//!   ([`Output::closes`]), from which it learns that it was removed;
//! * a member is reached at the address the members have for it. While
//!   the thread is not connected to it, every [`SEEK_TICKS`] the name of
//!   that address is looked up again if the answer is old, and the next
//!   connection is made to where the name points now: a node that was
//!   started again at another address behind the same name is found
//!   without a restart of this one. Where `--peers` of this start names
//!   another address for the member, the two are tried in turns, and
//!   that one alone while the name of the members does not resolve
//!   ([`seek_members`], [`reach`](crate::cluster::reach)). A member that
//!   is connected is left alone. Where this node listens is never taken
//!   from the members: it is its own entry in `--peers`, or
//!   `--peer-listen`;
//! * the thread of the first shard, whose group is where a change of the
//!   cluster is recorded, tells the node ([`NodeStatus::set_members`]) and
//!   has `node.meta` written anew with the members of today, on a thread
//!   of its own so that the loop does not wait for the disk. The members
//!   the node began with stay in the file as they are: a shard without a
//!   snapshot begins with them again at every start.
//!
//! **A node that was removed stops, once every shard has removed it.** A
//! change of the cluster begins in the group of the first shard, and the
//! other groups follow one by one; until a group has, the node is a member
//! of it, with a vote that the group may need to get there at all (two
//! nodes of which one is removed need both). So when the member of a
//! shard finds that its node is no longer a member, by applying the change
//! or by being told by another node, its thread waits for an election
//! timeout, in which a leader that was removed hands the shard over, and
//! for a node that stays to have the removal
//! ([`Replica::removal_confirmed`]): a member that applied the removal
//! itself may be the only one that knows it is committed, and the node
//! that stays, of two, cannot go on until it has heard so. A member that
//! was told has that from the node that told it. While no node that stays
//! says so, the thread goes on, answers the others and says now and then
//! what it waits for. Then it lets go of the other nodes and says so to
//! the node ([`NodeStatus::set_removed`]). When every shard has, the
//! thread of the first shard has `node.meta` say that the node was removed
//! and ends the server with a message. The data directory is then of no
//! further use: a start on it is refused. A node that is stopped earlier,
//! with some shards removed and some not, or while a shard waits, starts
//! again: a shard that had removed the node opens and stands back, from
//! its log or its snapshot, the others are the members they still are,
//! and the node finishes as it would have.
//!
//! The members are changed with the `MEMBER` commands
//! ([`dispatch::replicated`](crate::dispatch::replicated)); what a thread
//! knows of the members of its shard, it says at every tick
//! ([`NodeStatus::publish_members`]). The tests of the transport also ask
//! for a change through a file: see [`TEST_CHANGES`].
//!
//! # The founding
//!
//! A node whose data directory is empty may be new, or it may be a node
//! that was a member under the same id and has lost its disk: it then
//! has forgotten what it acknowledged and whom it voted for, and the
//! others still count on both. Nothing in the directory tells the two
//! apart. So the nodes that begin a cluster *found* it before any of them
//! votes, which needs all of them up at the same time once and leaves
//! every one with the mark of the cluster on its disk
//! ([`founding`](shardcoredb_replication::founding)):
//!
//! * The thread of the first shard has the part of this node in it
//!   ([`Founding`]). Its connections say what the other nodes have on
//!   their disks, it writes each step to `node.meta` and waits for that,
//!   and then tells the thread of every shard through the [`NodeStatus`]
//!   ([`NodeStatus::set_founding`]), which tells the nodes it is
//!   connected to.
//! * The shards are held until then ([`Replica::held`]): they open their
//!   logs, and take no part in anything. The thread of each lets its shard
//!   go when it finds that the cluster is founded ([`Replica::founded`]).
//! * Until then `INFO` has `founded:0` and names the nodes that the
//!   founding waits for (`founding_waits_for`), and the thread of the
//!   first shard says so on standard error every [`FOUNDING_SAY_TICKS`].
//!
//! A founder has voted for nobody before, so it is a member like any other
//! from then on, over restarts too. A node that was started as one of the
//! first nodes of a cluster and hears from any other node that the cluster
//! is founded already, with another number for this node than the one it
//! has just drawn, has lost its disk. It takes the mark, and `node.meta`
//! names every shard as not caught up in the same write. So does that of a
//! node that joins, from its first start. Until a shard has caught up with
//! a leader of its group it grants no vote and asks for none
//! ([`ShardConfig::began`]): it cannot help a node that lacks committed
//! entries to a majority, nor vote a second time in a term. When the shard
//! holds what its leader has committed, the thread of the first shard
//! takes the shard off the list in `node.meta`, in a write that does not
//! hold up either thread; when the file is on the disk, the thread of the
//! shard is told ([`Replica::caught_up_recorded`]), says so on standard
//! error, and the shard votes and writes the commit index that it had held
//! back. Until then the shard is not ready and `INFO` names it
//! (`catching_up`).
//!
//! Nodes with different marks are of different clusters that were given
//! the same id. They take nothing from each other. If the other one counts
//! this node as a member, this node was one of that cluster, came back
//! empty and founded another cluster because no node of the first was
//! there to say so, which takes an only founder or the loss of all of
//! them: it stops with a message as soon as the two meet
//! ([`LinkNews::Displaced`]). For that a node that is alone listens for
//! others too.
//!
//! A node that joins and is told by a member that it is a voter of the
//! group already stops, as one that has lost entries does: it was a
//! member before.
//!
//! # Syncing
//!
//! With `--wal-sync always` the file is synced whenever the member says so
//! ([`Output::sync`]), which is after every write of entries: a write of a
//! client is answered when its entry is on the disk. With `never` the
//! member counts entries as safe once they are written
//! ([`ShardConfig::sync_entries`] off) and the file is synced only for what
//! the member waits for under every setting ([`Output::must_sync`]: a new
//! term or vote, a new segment). Entries reach the disk when the kernel
//! writes them out: an answered write survives the end of the process, and
//! not a loss of power or a crash of the machine.
//!
//! # Starting
//!
//! [`Worker::replicate`] runs on the thread, before it serves anything,
//! with blocking calls:
//!
//! 1. reads the files of the shard's log ([`WalFile::open`]) and opens the
//!    member from them and from what the snapshot stands for that the
//!    store was loaded from ([`Replica::open`]; see *Snapshots*), which
//!    says where the log ends and what to do with the files first;
//! 2. does that (cuts off what a crash left behind the last whole record,
//!    or begins the first file) and waits for the sync;
//! 3. on a node that is alone in its cluster, lets the member elect
//!    itself, without waiting for the election timeout to pass in real
//!    time: it has nobody to wait for. On the way the member hands out
//!    every entry of the log behind the snapshot, a bounded number at a
//!    time, and they are executed like any committed write, each at the
//!    time its entry carries, so the store is what it was when the last
//!    acknowledged write was executed;
//! 4. begins to listen for the other nodes and to dial those it knows of.
//!    On a node of a cluster, how much of the log is committed is for the
//!    group to say, so nothing of it is executed before the node has heard from a
//!    leader or become one; until then its clients are told to try again.
//!
//! Only then does the thread report that it is ready, and the server starts
//! to accept connections when all threads are.
//!
//! # Time
//!
//! A write is executed at the time of its log entry, which is the time of
//! the iteration that proposed it, and a read at the member's time for
//! reads: the clock of the iteration, or the time of the log if that is
//! later. A read removes no key that has expired. The expiry sweep and the
//! log cleaner go by the time the log has been applied up to, never by the
//! clock, so that what they remove is the same on every member, and after
//! a restart from the log; when they run still follows the clock. On a
//! shard that gets no writes the leader moves that time with entries of
//! its own. See *Time* in [`dispatch::replicated`](crate::dispatch::replicated).
//!
//! # Memory
//!
//! With `--max-memory` a write is refused (`-OOM`) before it is put into
//! the log, if the shard is not sure to have room for it and for the
//! writes that are on their way. What is in the log is stored by every
//! member, beyond the limit if it must be; a member that gets no memory at
//! all for a write of its log stops the server, like a log that fails. See
//! *Memory* in [`dispatch::replicated`](crate::dispatch::replicated).
//!
//! The ticks of the member are counted on a monotonic clock, read once per
//! iteration and only on a replicated server. The loop does not sleep past
//! the next tick. An iteration gives at most one tick. A thread that finds
//! more than one interval gone (it was kept off the processor, the process
//! was stopped, or an iteration took that long) first takes what the
//! other nodes sent meanwhile and gives its tick after that, at the end
//! of the iteration: the time it was
//! away is not counted as time in which nobody was heard, so a leader
//! whose followers answered all the while stays the leader, a follower
//! reads the heartbeats that wait for it before it asks to be elected, and
//! the handshakes under way are not given up. The ticks that were missed
//! are not made up for; why that costs time and nothing else is said in
//! [`ticks`](shardcoredb_replication::ticks).
//!
//! # Snapshots
//!
//! The log of a shard does not grow for ever. The member asks for a
//! snapshot of the store ([`Do::Snapshot`]) when the segment of the log it
//! writes to has `--raft-snapshot-bytes` bytes, and `BGSAVE` and `SAVE` ask
//! every shard for one. Either way the loop begins it between two
//! iterations, where the store is at the end of a log entry
//! ([`Replica::begin_snapshot`]), and the shard writes its own file
//! (`persist::replicated`, at most two shards of the node at a time). An
//! iteration that cannot begin one (the store is in the middle of an entry,
//! the shard is still removing the files of the snapshot before, both
//! slots of the node are taken) tries again shortly.
//!
//! ```text
//! begin_replicated   the snapshot has ended:  durable -> snapshot_durable
//!                                             failed  -> snapshot_failed
//!                    its backlog is over the limit -> hold_apply
//!                    and under half of it again    -> release_apply
//! end_replicated     finish: a member that was told of a durable snapshot
//!                    begins a new segment of its log with the snapshot's
//!                    mark, and names the segments before it once the new
//!                    one is synced; the log files do both ([`WalFile`])
//!                    a snapshot is wanted -> begin_snapshot, the shard
//!                    begins its file
//! snapshot           the file is written a step per iteration
//! ```
//!
//! **Truncation.** Only after the file is renamed and its directory synced
//! is the member told. It then cuts the log: a new segment file is
//! created, written, synced, and the directory synced; only then are the
//! files of the segments before it removed, and the directory synced
//! again. In memory the member drops the entries before the snapshot
//! except the last `--raft-snapshot-bytes` of them (64 MiB at most). The
//! snapshot files before the new one are removed by the shard once the new
//! one is durable.
//!
//! **The thread does not wait for the disk.** Writing the file is requests
//! on the ring like any other, and the walk through the store takes a
//! bounded step per iteration. What a server that stands alone does when
//! writes change keys faster than the disk takes their old values, which
//! is to wait in the middle of an operation, does not happen here: while
//! more than the limit is waiting to be written, the member is told to
//! hold apply. It goes on taking and committing entries and answering
//! heartbeats and reads; writes are answered when apply goes on, and above
//! [`ShardConfig::max_backlog`] unapplied entries they are refused
//! (`-TRYAGAIN`). The sweep and the cleaner do nothing meanwhile.
//! How long the iterations take meanwhile is measured; see *Bounded
//! iterations*.
//!
//! **`BGSAVE`, `SAVE`, `LASTSAVE`.** The thread that takes `BGSAVE` or
//! `SAVE` asks every shard, as on a server that stands alone, and each
//! answers when a snapshot it began after the question is durable, or at
//! once if its store holds nothing that its last snapshot does not. A shard
//! that has applied a part of the log and not yet the entry that names the
//! members ([`Replica::without_members`]) answers at once that it failed:
//! a snapshot file names them. It is not due for a snapshot of its own
//! accord either, and is as soon as it has members. There is no manifest
//! to write: `SAVE` is answered when every shard has answered. `LASTSAVE`
//! is the oldest of the times at which the shards' last snapshots were
//! begun.
//!
//! **Starting.** A shard is loaded from its newest snapshot file that is
//! intact, with every key it holds whatever the clock says, and the member
//! is opened with what that snapshot stands for: it executes the log
//! behind it. The file and its directory are synced before the member is
//! told that its log is: a process that went down between the rename of a
//! snapshot and the sync of the directory leaves a file that a restart
//! uses and a loss of power could still take.
//!
//! **Other nodes.** A member that is too far behind for the log of the
//! leader, because the leader has cut it short or because the member is
//! new, is sent the leader's snapshot file, and replaces its store by it;
//! see the module `transfer`. Every node snapshots its shards and cuts
//! their logs on its own, whether it leads or not.
//!
//! # Bounded iterations
//!
//! How long an iteration takes does not depend on how much there is to
//! do, only on how much one iteration takes of it:
//!
//! * **Committed entries.** The writes that one iteration hands in are
//!   cut into log entries of about 256 KiB, and an iteration executes the
//!   committed entries that add up to as much (and one entry whatever its
//!   length: a single request can be longer); the member says that more
//!   is left ([`Output::more`]) and the loop goes round again without
//!   sleeping. A member that holds apply for a snapshot therefore stops
//!   changing the store within 256 KiB of writes.
//! * **A snapshot that arrives.** An iteration loads one piece of it,
//!   64 KiB, however many have arrived, and a thread of its own writes the
//!   file; see the module `transfer`.
//! * **A snapshot that is sent.** A piece is read by the kernel while the
//!   loop does other things, and an iteration copies one piece into its
//!   frames.
//! * **A snapshot that is written.** A bounded step of the walk through
//!   the store per iteration, as on a server that stands alone.
//!
//! `INFO persistence` says how long the longest iteration was during
//! which the shard of the thread was writing a snapshot or one was
//! travelling: `snapshot_longest_iteration_usec`, from the completions to
//! the next wait, by the clock; `snapshot_longest_iteration_cpu_usec`, the
//! processor time the thread used in that same iteration; and
//! `snapshot_longest_work_usec`, the most processor time that any such
//! iteration used. The last is what the loop did. Where the first is
//! longer than the second, the thread was not running for the difference:
//! the machine gave its processor to something else, or the thread waited
//! in the kernel.
//!
//! # Ready
//!
//! A node answers `PING` as soon as its threads have started, which on a
//! node of a cluster is before it has heard from the others: a command on
//! a key is then told to try again. `INFO replication` says when that is
//! over. A shard is ready (`ready=1` in its line) when
//!
//! * it knows a leader (on the node that leads it: it serves it),
//! * its store holds the effect of the log up to the entry that was known
//!   to be committed when it first knew a leader after the start of the
//!   server, so what the node had acknowledged before it went down has
//!   been executed again,
//! * its store is not being replaced by a snapshot of another node, and
//! * if the node joined its cluster or came back to it empty, the shard
//!   has caught up and `node.meta` says so (`catching_up=join` or
//!   `catching_up=back` in its line until then, counted in
//!   `shards_catching_up`; such a shard gives no vote, so a cluster that
//!   waits for a leader shows here why).
//!
//! `shards_ready` counts them and `ready:1` says that all are. A shard is
//! no longer ready while it has no leader, and while a snapshot arrives. A
//! node that is behind the others counts as ready once it has executed
//! what it has itself: whether it has everything the leader has is in the
//! `commit` and `applied` of the shard's line on either node, and
//! `loading=1` says that it is being sent a snapshot.
//!
//! # What is not there yet
//!
//! * **`--wal-sync interval`.** Nothing syncs the file on a timer; the
//!   server does not start with it.
//! * **Waiting instead of refusing.** While more than
//!   [`ShardConfig::max_backlog`] entries of the log are not applied, the
//!   member refuses writes (`-TRYAGAIN`). The loop does not stop reading
//!   requests before that point.
//!
//! # Failures
//!
//! A write or a sync of the log file that fails ends the log
//! ([`WalFile::failed`]), and a committed entry that cannot be read or
//! cannot be stored ends the member ([`Stop`]). Either way the shard cannot go on, and the
//! server is no use without it: the loop returns the error, which stops
//! all threads. A restart opens the shard from its files again.

mod transfer;

use std::cell::Cell;
use std::fs::{self, File};
use std::io;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, TryRecvError};
use std::thread;
use std::time::{Duration, Instant};

use io_uring::squeue;
use shardcoredb_replication::founding::{Founding, Record};
use shardcoredb_replication::group::{Began, Role, warnings_to_stderr};
use shardcoredb_replication::members::{Member, MemberChange, MemberRole, MemberTable};
use shardcoredb_replication::node::{NodeConfig, ShardState, ShardStatus};
use shardcoredb_replication::peer::{HandshakeError, InboundError, Mismatch};
use shardcoredb_replication::shard::{
    ChangeError, Do, Fatal, LinkError, LinkNews, Links, Output, ShardConfig, SnapshotMeta,
};
use shardcoredb_replication::ticks::{Due, Ticker};
use shardcoredb_replication::wal::{SEGMENT_HEADER_LEN, SnapshotMark};
use shardcoredb_storage::{Engine, ShardStore};

use self::transfer::Transfers;
use super::{RECV_GROUP, Worker};
use crate::cluster::names::Answer;
use crate::cluster::reach::{Next, Reach, Source};
use crate::cluster::{
    CatchingUp, FoundingStatus, META_NAME, NodeMeta, NodeStatus, Peer, Roster, Settings,
    ShardFigures, WalSync, logs, random, removed_message,
};
use crate::dispatch::replicated::{Replica, Stop, Waiting, describe_members, members_asked};
use crate::dispatch::{SHARD_LAYOUT, ShardOutcome};
use crate::info::unix_time_ms;
use crate::peer::{self, Event, Peers, Why};
use crate::persist::replicated::Refused;
use crate::persist::{Shard, SnapshotDir, WAL_USER_DATA};
use crate::server::StartError;
use crate::shardsnap::{Mark, recover_engine, shard_dir_name};
use crate::snapshot::{
    LastIncluded, MemberDetails, REPLICATED_FORMAT_VERSION, REPLICATED_IDS_FORMAT_VERSION,
    ShardFile,
};
use crate::walfile::{RESERVE_BYTES, WalConfig, WalFile};

/// The policy that brings the leaders of all shards to one node acts on
/// the leader of the first shard once it has been the same for this many
/// ticks.
const SETTLE_TICKS: u32 = 2;

/// A shard whose log took this long to open says so, with what the time
/// went to: on a disk that is busy the files are read, and their end
/// synced, far slower than on one that is not.
const SLOW_START: Duration = Duration::from_secs(1);

/// A shard writes a snapshot when the segment of its log has this many
/// bytes, unless `--raft-snapshot-bytes` says otherwise.
const SNAPSHOT_BYTES: u64 = 64 << 20;

/// After a snapshot, the member keeps at most this many bytes of the
/// entries before it in memory, and no more than a segment of the log
/// holds.
const KEEP_BYTES: u64 = 64 << 20;

/// The writes that one iteration hands in go into log entries of about
/// this many bytes, and an iteration executes the committed entries that
/// add up to this many; see *Bounded iterations* in the [module](self)
/// documentation. A single request that is longer is an entry of its own.
const APPLY_BYTES: usize = 256 * 1024;

/// The space of a log file is reserved at least this many bytes at a time.
const MIN_RESERVE_BYTES: u64 = 1 << 20;

/// A snapshot that could not be begun because the shard was still busy
/// with the one before, or because as many shards as may were writing one,
/// is tried again after this long.
const RETRY_BUSY: Duration = Duration::from_millis(20);

/// A snapshot that could not be written is tried again after this long at
/// the earliest.
const RETRY_FAILED: Duration = Duration::from_secs(1);

/// While a snapshot that arrived is made durable on another thread, more of
/// one waits for the disk than may, or a step of one waits for the shard to
/// let go of its store, the loop looks this often.
const TRANSFER_POLL: Duration = Duration::from_millis(1);

/// The members that the thread is not connected to are looked for every
/// this many ticks; see [`seek_members`].
const SEEK_TICKS: u32 = 10;

/// A shard whose node was removed, and that waits for a node that stays
/// to have the removal, says so every this many ticks.
const REMOVED_SAY_TICKS: usize = 500;

/// A node whose cluster is not founded says which nodes it waits for
/// every this many ticks.
const FOUNDING_SAY_TICKS: u32 = 100;

/// What is to be done with a node that has committed another log than its
/// leader. Which of the two lost something is not known here, and the one
/// that stops may be the one that did not.
const KEEP: &str = "Keep this data directory, and do not start the node again on it for now. One of \
     the two nodes has lost a part of its log, and it may be the other one: this directory can \
     hold the only copy of writes that were answered. Find out which of them it was before you \
     replace either; docs/replication.md says how, under 'Two nodes that have committed \
     different logs'";

/// What to do with a node that cannot come back under its id.
const REPLACE: &str = "Do not start the node again on this directory. Replace it: start a new \
     node under an id the cluster never had with --cluster-state join, add and promote it with \
     MEMBER ADD and MEMBER PROMOTE on the node that leads, and take this one out with MEMBER \
     REMOVE";

/// The name of a variable of the environment with which the thread of the
/// first shard takes changes of the members from a file, for tests that
/// are not about the `MEMBER` commands. With the variable set to anything,
/// the thread looks at every tick for the file [`TEST_CHANGE_FILE`] in the
/// data directory, which holds one line,
///
/// ```text
/// add <id> <host>:<port>
/// promote <id>
/// remove <id>
/// ```
///
/// and hands the change to the member of the first shard
/// ([`Replica::change_members`]). When the member has taken it, the file
/// is removed; that the change has taken effect shows in `INFO
/// replication` (`members_epoch`). A change that the member does not take
/// now (it does not lead, the change before is not applied) is tried
/// again at the next tick. One that does not fit the members is not tried
/// again: the file is replaced by `member-change.refused`, which holds the
/// reason.
pub(super) const TEST_CHANGES: &str = "SHARDCOREDB_TEST_MEMBER_CHANGES";

/// See [`TEST_CHANGES`].
const TEST_CHANGE_FILE: &str = "member-change";

/// What a snapshot file says about the members of the shard's group, as
/// the table of the group. A file that names its members by id alone has
/// the members the node began with, `first`, which is where their
/// addresses are; the error says why if it does not.
pub(super) fn table_of_file(
    last: &LastIncluded,
    first: &MemberTable,
) -> Result<MemberTable, String> {
    let Some(details) = &last.details else {
        if last.voters == first.voters() && last.learners == first.learners() {
            return Ok(first.clone());
        }
        let ids = |ids: &[u64]| {
            let ids: Vec<String> = ids.iter().map(u64::to_string).collect();
            ids.join(", ")
        };
        return Err(format!(
            "the file is of format version {REPLICATED_IDS_FORMAT_VERSION}, which names the \
             members of the shard's group by their ids alone (voters {}; learners {}), and \
             they are not the members this node began with ({first}), whose addresses \
             {META_NAME} has. A server that writes that version does not change its members, \
             so the file is not this node's: it is not read with addresses that are a guess",
            ids(&last.voters),
            ids(&last.learners),
        ));
    };
    let members = details.addresses.iter().map(|(id, address)| Member {
        id: *id,
        role: match last.learners.binary_search(id) {
            Ok(_) => MemberRole::Learner,
            Err(_) => MemberRole::Voter,
        },
        address: address.clone(),
    });
    MemberTable::new(details.epoch, details.highest_id, members.collect())
        .ok_or_else(|| "the file names more members than a group has".to_owned())
}

/// What a snapshot file is to say about the members `table`.
fn details_of(table: &MemberTable) -> MemberDetails {
    let address = |member: &Member| (member.id, member.address.clone());
    MemberDetails {
        epoch: table.epoch(),
        highest_id: table.highest_id(),
        addresses: table.members().iter().map(address).collect(),
    }
}

/// Reads a change of the members as [`TEST_CHANGES`] describes it.
fn parse_change(line: &str) -> Result<MemberChange, String> {
    let mut words = line.split_whitespace();
    let (what, id) = (words.next(), words.next());
    let id = id.and_then(|id| id.parse::<u64>().ok());
    let change = match (what, id, words.next(), words.next()) {
        (Some("add"), Some(id), Some(address), None) => MemberChange::Add {
            id,
            address: Peer::at(id, address)?.address(),
        },
        (Some("promote"), Some(id), None, None) => MemberChange::Promote { id },
        (Some("remove"), Some(id), None, None) => MemberChange::Remove { id },
        _ => return Err(format!("'{line}' is not a change of the members")),
    };
    Ok(change)
}

/// Keeps `node.meta` in step with the members of the cluster; on the
/// thread of the first shard. The file is written on a thread of its own,
/// one write at a time.
#[derive(Debug)]
struct MetaWriter {
    dir: PathBuf,
    /// What the file holds, or will when the write that is under way has
    /// ended.
    meta: NodeMeta,
    /// The write that is under way.
    writing: Option<Receiver<io::Result<()>>>,
    /// The members have changed since that write was begun, or a write
    /// failed: another one follows.
    pending: bool,
    /// The same for the logs, which alone have got further.
    logs_pending: bool,
    /// The shards that the file names as not caught up, or named when a
    /// write that has not ended was begun.
    named: Vec<u32>,
    /// Those that the write under way still names.
    writing_names: Vec<u32>,
}

impl MetaWriter {
    /// For the data directory `dir`, whose `node.meta` is read here.
    /// `None` if it cannot be: the file is then left as it is.
    fn open(dir: &Path) -> Option<Self> {
        let (meta, _) = NodeMeta::read(dir).ok()??;
        let named = Self::names(&meta);
        Some(Self {
            dir: dir.to_owned(),
            meta,
            writing: None,
            pending: false,
            logs_pending: false,
            named,
            writing_names: Vec::new(),
        })
    }

    /// The shards that `meta` names as not caught up.
    fn names(meta: &NodeMeta) -> Vec<u32> {
        let catching_up = meta.catching_up.as_ref();
        catching_up.map_or_else(Vec::new, |catching_up| catching_up.shards.clone())
    }

    /// Takes the shards that have caught up off the file's list of those
    /// that have not.
    fn caught_up(&mut self, status: &NodeStatus) {
        let Some(catching_up) = &self.meta.catching_up else {
            return;
        };
        let mut left = self.meta.catching_up.clone();
        for shard in &catching_up.shards {
            if status.caught_up(*shard) {
                left = CatchingUp::without(&left, *shard);
            }
        }
        if left != self.meta.catching_up {
            self.meta.catching_up = left;
            self.pending = true;
        }
    }

    /// Takes over how far the logs of the shards have got.
    fn logs(&mut self, status: &NodeStatus) {
        for (shard, number) in (0..).zip(self.meta.logs.iter_mut().flatten()) {
            let synced = status.log(shard);
            if synced > *number {
                *number = synced;
                self.logs_pending = true;
            }
        }
    }

    /// Writes down what the founding of the cluster has come to. Waits for
    /// the disk: until the cluster is founded the node serves nobody, and
    /// its first shard has nothing else to do.
    ///
    /// With `unsure` the node does not know which nodes have founded the
    /// cluster ([`Founding::unsure`]).
    fn founding(&mut self, record: Record, unsure: bool) -> io::Result<()> {
        if let Some(writing) = self.writing.take() {
            // Whatever became of it: everything is written anew.
            let _ = writing.recv();
        }
        self.meta.founded(record, unsure);
        self.pending = false;
        self.logs_pending = false;
        self.named = Self::names(&self.meta);
        self.meta.write_founding(&self.dir)
    }

    /// The members of the cluster are `members`. A table that has been
    /// through fewer changes than the file's is that of a shard which has
    /// not applied its log yet, and is not written.
    fn members(&mut self, members: &MemberTable) {
        if members.is_empty() || members.epoch() < self.meta.members.epoch() {
            return;
        }
        if *members != self.meta.members {
            self.meta.members = members.clone();
            self.pending = true;
        }
    }

    /// Begins the next write if one is due, and looks whether the one
    /// under way has ended. Once per tick. Returns the shards that the
    /// file on the disk has stopped naming as not caught up.
    fn tick(&mut self) -> Vec<u32> {
        let mut recorded = Vec::new();
        if let Some(writing) = &self.writing {
            let written = match writing.try_recv() {
                Err(TryRecvError::Empty) => return recorded,
                Ok(written) => written,
                Err(TryRecvError::Disconnected) => Err(io::Error::other(
                    "the thread that writes the file has ended",
                )),
            };
            self.writing = None;
            if let Err(error) = written {
                eprintln!(
                    "shardcoredb: cannot write {} with the members of today ({error}); it is \
                     tried again. The file is as it was, and the next start goes by the \
                     snapshots and logs",
                    self.dir.join(META_NAME).display()
                );
                self.pending = true;
                return recorded;
            }
            let names = std::mem::take(&mut self.writing_names);
            recorded.extend(self.named.iter().filter(|shard| !names.contains(shard)));
            self.named = names;
        }
        let members = std::mem::take(&mut self.pending);
        if !std::mem::take(&mut self.logs_pending) && !members {
            return recorded;
        }
        self.writing_names = Self::names(&self.meta);
        let (meta, dir) = (self.meta.clone(), self.dir.clone());
        let (report, written) = mpsc::channel();
        let spawned = thread::Builder::new()
            .name("scdb-meta".to_owned())
            .spawn(move || {
                // If nobody waits, nobody needs to know.
                let _ = report.send(match members {
                    true => meta.write(&dir),
                    false => meta.write_logs(&dir),
                });
            });
        match spawned {
            Ok(_) => self.writing = Some(written),
            Err(_) => self.pending = true,
        }
        recorded
    }

    /// Has the file hold the members before the server stops, and waits
    /// for it: a node that was removed is then refused when it is started
    /// again. If the file cannot be written, the next start finds out
    /// from the log as this one did.
    fn finish(&mut self) {
        if let Some(writing) = self.writing.take() {
            self.pending |= !matches!(writing.recv(), Ok(Ok(())));
        }
        if std::mem::take(&mut self.pending) {
            let _ = self.meta.write(&self.dir);
        }
    }
}

/// The snapshot a shard is writing.
#[derive(Debug, Clone, Copy)]
struct Writing {
    /// The log entry it ends at.
    index: u64,
    /// The generation of the snapshot of every shard that it answers
    /// (`BGSAVE`, `SAVE`), if it was begun after such a question.
    generation: Option<u64>,
    /// When it was begun, in Unix seconds.
    begun_s: u64,
}

/// What the loop keeps about the snapshots of its shard; see *Snapshots*
/// in the [module](self) documentation.
#[derive(Debug, Default)]
struct Snapshots {
    /// The member asked for a snapshot, and none was begun since.
    wanted: bool,
    /// `BGSAVE` or `SAVE` asked for one under this generation, and none
    /// was begun since.
    asked: Option<u64>,
    writing: Option<Writing>,
    /// No snapshot is begun before this.
    retry_at: Option<Instant>,
    /// The file of the last snapshot that is durable; of the one the shard
    /// was loaded from, at first.
    last: ShardFile,
    /// The member holds apply because of the backlog of the snapshot.
    holding: bool,
    /// The thread is past its start, where the log of a node that is
    /// alone is executed.
    serving: bool,
}

/// What a shard was loaded from at the start of its thread.
#[derive(Debug)]
pub(super) struct Restored {
    /// What the snapshot stands for; `None` if the shard has none.
    base: Option<SnapshotMeta>,
    /// Its file.
    file: ShardFile,
    /// The finished snapshot files in the shard's directory.
    files: Vec<String>,
    /// Number of files newer than the one loaded that could not be used.
    passed_over: usize,
}

/// Loads shard `shard` of a server with `threads` threads from the newest
/// snapshot file in its directory that is intact, and syncs that file and
/// the directory; see *Snapshots* in the [module](self) documentation.
/// Returns the store, the directory and what was found. Blocks.
pub(super) fn restore(
    settings: &Settings,
    first: &MemberTable,
    shard: usize,
    threads: usize,
    max_memory: usize,
) -> Result<(Engine, Arc<SnapshotDir>, Restored), StartError> {
    let path = settings.data_dir.join(shard_dir_name(shard));
    let failed = |what: &std::path::Path, error: io::Error| StartError::ReplicatedShard {
        shard,
        reason: format!("{}: {error}", what.display()),
    };
    if !path.is_dir() {
        fs::create_dir_all(&path).map_err(|error| failed(&path, error))?;
        // The entry of the new directory in the data directory.
        File::open(&settings.data_dir)
            .and_then(|dir| dir.sync_all())
            .map_err(|error| failed(&settings.data_dir, error))?;
    }
    let new = || transfer::new_store(max_memory / threads);
    let recovered =
        recover_engine(&path, shard, threads, SHARD_LAYOUT, new).map_err(StartError::Snapshot)?;
    for unusable in &recovered.passed_over {
        eprintln!(
            "shardcoredb: shard {shard}: a snapshot file cannot be used, an older one is              loaded in its place: {unusable}"
        );
    }
    let dir = SnapshotDir::open(&path).map_err(|error| failed(&path, error))?;
    let mut restored = Restored {
        base: None,
        file: ShardFile::default(),
        files: recovered.files,
        passed_over: recovered.passed_over.len(),
    };
    if let Some(snapshot) = recovered.snapshot {
        let name = path.join(&snapshot.name);
        let len = File::open(&name)
            .and_then(|file| {
                file.sync_all()?;
                Ok(file.metadata()?.len())
            })
            .map_err(|error| failed(&name, error))?;
        File::open(&path)
            .and_then(|dir| dir.sync_all())
            .map_err(|error| failed(&path, error))?;
        restored.file = ShardFile {
            len,
            records: snapshot.loaded.keys,
        };
        restored.base = Some(SnapshotMeta {
            mark: SnapshotMark {
                index: snapshot.mark.last.index,
                term: snapshot.mark.last.term,
            },
            members: table_of_file(&snapshot.mark.last, first).map_err(|problem| {
                StartError::ReplicatedShard {
                    shard,
                    reason: format!("{}: {problem}", name.display()),
                }
            })?,
            now_ms: snapshot.mark.applied_ms,
        });
    }
    Ok((recovered.store, Arc::new(dir), restored))
}

/// What the loop of a replicated shard keeps besides the dispatcher, which
/// holds the member, and the shard, which holds the log files.
pub(super) struct Replication {
    /// What the member wants done after an iteration; kept for its
    /// buffers.
    out: Output<Waiting>,
    /// What the shards of this node know of each other.
    status: Arc<NodeStatus>,
    /// The connections of the shard to the same shard of other nodes, as
    /// the member's protocol sees them,
    links: Links,
    /// and the sockets under them; `None` on a node that is alone.
    peers: Option<Peers>,
    /// The other nodes the shard connects to: the members of its group
    /// and the nodes that may have become members.
    others: Vec<u64>,
    /// The id of this node and of its cluster.
    node: u64,
    cluster: u64,
    /// The members of the shard's group that the transport was last set
    /// up for ([`Replica::members_version`]); 0 for none.
    members_seen: u64,
    /// The last question of a `MEMBER` command to the members that this
    /// thread has passed on to its group ([`NodeStatus::ask_members`]).
    asked: u64,
    /// Ticks until the members that are not connected are looked for
    /// again,
    seek_in: u32,
    /// and where each of them is dialled next.
    reach: Reach,
    /// The version of the peer protocol another node spoke, if one that
    /// is not this node's was refused; said once.
    version_refused: bool,
    /// Another node has other members after as many changes; said once.
    members_differ: bool,
    /// The ticks since the member found that the node was removed from
    /// the shard's group,
    removed_ticks: Option<usize>,
    /// how many ticks that are before the thread lets go of the group,
    removed_grace: usize,
    /// and whether it has.
    left: bool,
    /// On the thread of the first shard until the cluster is founded: the
    /// part of this node in that,
    founding: Option<Founding>,
    /// the ticks until it says again what it waits for,
    founding_say_in: u32,
    /// whether it then asks them again,
    founding_ask_again: bool,
    /// and the founders that it has said were started with others.
    differ: Vec<(u64, Vec<u64>)>,
    /// What this thread has seen of the founding
    /// ([`NodeStatus::founding`]).
    founding_seen: u64,
    /// The nodes of other clusters that were refused and have not been
    /// met as nodes of this one since.
    strangers: Vec<u64>,
    /// On the thread of the first shard: the writer of `node.meta`,
    meta: Option<MetaWriter>,
    /// and the data directory if changes of the members are taken from a
    /// file there; see [`TEST_CHANGES`].
    test_changes: Option<PathBuf>,
    /// Differences in setup for which a connection was refused; each is
    /// reported once.
    refused: Vec<Mismatch>,
    /// Frames for other nodes that were dropped because the output of
    /// their connection was full.
    frames_dropped: u64,
    /// When the ticks are due: at most one per iteration, and none before
    /// the thread has looked at what arrived while it was away.
    ticks: Ticker<Instant>,
    /// The tick of this iteration is still to be given: the thread was
    /// late, and takes what arrived first.
    tick_owed: bool,
    /// `false` with `--wal-sync never`: the log is synced only where the
    /// member waits for the sync under every setting.
    sync_entries: bool,
    snapshots: Snapshots,
    /// The snapshots that travel between this node and the others.
    transfers: Transfers,
    /// When this iteration began, and when the loop was last about to wait
    /// for completions: an iteration lasts from the one to the other. With
    /// each, the processor time the thread had used by then, if the
    /// iteration is measured.
    began: Instant,
    began_cpu: Duration,
    idle_at: Cell<(Instant, Duration)>,
    /// The shard was writing a snapshot when this iteration began, or one
    /// was travelling: the iteration is measured.
    measured: bool,
    /// The entry up to which the log was known to be committed when the
    /// shard first knew a leader after the start of the server; `None`
    /// before that. See *Ready* in the [module](self) documentation.
    caught_up: Option<u64>,
    /// The shard has caught up since the node was empty, and `node.meta` does not say so yet.
    recording: bool,
    /// What the shard last said about not having caught up.
    marked: Option<&'static str>,
    /// What the shard last said about being ready.
    ready: bool,
}

/// How shard `shard` of a server with `threads` threads is replicated
/// under `settings`.
fn shard_config(
    settings: &Settings,
    roster: &Roster,
    shard: usize,
    threads: usize,
    max_memory: usize,
) -> ShardConfig {
    // The members the groups began with, not those of today: a shard
    // without a snapshot executes its log from the first entry.
    let first = roster.first.clone();
    let mut node = NodeConfig::with_members(settings.node_id, first, threads as u32);
    node.election_ticks = settings.election_ticks;
    // The other shards give the first one time to find a leader, and that
    // node time to ask for them.
    node.shard_election_ticks = 2 * settings.election_ticks + SETTLE_TICKS as usize + 3;
    node.heartbeat_ticks = settings.heartbeat_ticks;
    node.settle_ticks = SETTLE_TICKS;
    let mut config = ShardConfig::new(node, shard as u32);
    config.cluster = settings.cluster_id;
    config.shard_layout = SHARD_LAYOUT;
    config.snapshot_format = REPLICATED_FORMAT_VERSION;
    config.max_memory = max_memory as u64;
    config.snapshot_bytes = settings.snapshot_bytes.unwrap_or(SNAPSHOT_BYTES);
    config.keep_bytes = KEEP_BYTES.min(config.snapshot_bytes);
    config.snapshot_chunk_bytes = transfer::CHUNK_BYTES;
    config.max_entry_bytes = APPLY_BYTES;
    config.apply_bytes = APPLY_BYTES;
    config.sync_entries = settings.wal_sync != WalSync::Never;
    // See *The founding* in the module documentation.
    config.began = roster.began(shard as u32);
    config.founded = roster.founding.mark().is_some();
    config
}

/// The processor time this thread has used since it started.
fn thread_cpu_time() -> Duration {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `time` is a timespec of this thread's own; the clock is one
    // that every thread has.
    let failed = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) } != 0;
    if failed {
        return Duration::ZERO;
    }
    Duration::new(time.tv_sec as u64, time.tv_nsec as u32)
}

fn log_failed(shard: usize, error: &dyn std::fmt::Display) -> io::Error {
    io::Error::other(format!(
        "the write-ahead log of shard {shard} cannot be written: {error}. Nothing that was \
         answered is lost; the server stops, and starts again from the log files"
    ))
}

impl peer::Submit for Shard {
    unsafe fn push(&mut self, sqe: squeue::Entry) -> io::Result<()> {
        // SAFETY: the contract is the caller's, and the same.
        unsafe { Shard::push(self, sqe) }
    }
}

fn member_failed(shard: usize, stop: Stop) -> io::Error {
    let lost = match stop.lost_entries() {
        true => format!(
            " without having voted or answered another node since it found out. That is what a \
             data directory that was emptied or put back from a copy looks like, or one whose \
             disk lost what was written and not synced. Such a node cannot rejoin its cluster \
             under its id, because the others count on what it had acknowledged. {REPLACE}"
        ),
        false if matches!(stop, Stop::Log(Fatal::Diverged(_))) => format!(". {KEEP}"),
        false if matches!(stop, Stop::Log(Fatal::Unfit { .. })) => format!(". {REPLACE}"),
        false => String::new(),
    };
    io::Error::other(format!(
        "shard {shard} cannot go on: {stop}. The server stops{lost}"
    ))
}

impl Worker {
    /// Makes this the thread of a replicated shard, whose store was loaded
    /// from `restored`; see *Starting* in the [module](self) documentation.
    /// Blocks. Returns the number of keys the shard holds after its log
    /// was executed.
    pub(super) fn replicate(
        &mut self,
        settings: &Settings,
        status: Arc<NodeStatus>,
        listener: Option<TcpListener>,
        max_memory: usize,
        restored: Restored,
    ) -> Result<u64, StartError> {
        let shard = self.id;
        let threads = self.outboxes.len();
        let failed = |reason: String| StartError::ReplicatedShard { shard, reason };

        let roster = status.roster();
        let config = shard_config(settings, roster, shard, threads, max_memory);
        let mut links = Links::new(config.hello(), random());
        if let Some(founding) = status.founding(&mut 0) {
            links.say(founding.says);
        }
        let mut wal_config = WalConfig::new(&settings.data_dir, config.identity(), WAL_USER_DATA);
        // A segment ends at about the length a snapshot is taken at.
        wal_config.reserve_bytes = RESERVE_BYTES.min(config.snapshot_bytes.max(MIN_RESERVE_BYTES));
        let began = Instant::now();
        let (mut wal, recovered) =
            WalFile::open(wal_config).map_err(|error| failed(error.to_string()))?;
        let read = began.elapsed();
        let base = restored.base.as_ref();
        let based_on = base.map_or(0, |base| base.mark.index);
        let opened = Replica::open(config, base, &recovered.segments(), &warnings_to_stderr());
        let (mut replica, start) = match opened {
            Ok(opened) => opened,
            Err(error) => {
                // Which file, and where in it, if it is about a file.
                let mut reason = match wal.locate(&recovered, &error) {
                    Some(located) => located.to_string(),
                    None => format!("{}: {error}", wal_dir(settings, shard)),
                };
                if restored.passed_over > 0 {
                    reason.push_str(
                        " (the newest snapshot file of the shard could not be used, and the \
                         log may not reach back to the one before it)",
                    );
                }
                return Err(failed(reason));
            }
        };
        let replayed = began.elapsed();
        wal.start(&start)
            .map_err(|error| failed(error.to_string()))?;
        // The member holds the entries now.
        drop(recovered);

        let store = self.dispatcher.store_mut();
        if let Some(slots) = self.state.snapshot_slots() {
            store.snapshot_on_its_own(slots, restored.files);
        }
        store.set_wal(Box::new(wal));
        store
            .settle_wal()
            .map_err(|error| failed(format!("{}: {error}", wal_dir(settings, shard))))?;
        // Only what the file says is synced is reported, and with it
        // every file before the one the log goes on in.
        let synced = store.wal().map(WalFile::synced);
        if synced != Some((start.segment, start.end)) {
            return Err(failed(format!(
                "{}: the log files were not synced",
                wal_dir(settings, shard)
            )));
        }
        let synced = began.elapsed();
        replica.wal_synced(start.segment, start.end);
        self.dispatcher.replicate(replica);
        self.dispatcher.set_node(Arc::clone(&status));

        // The listener is bound before the data directory is written: on
        // the address the server is bound to, at the port of this thread
        // in the node's range. The nodes to connect to are those of the
        // shard's group as its files have them.
        let (table, members_seen) = match self.dispatcher.replica() {
            Some(replica) => {
                let table = members_to_reach(replica, roster).clone();
                (table, replica.members_version())
            }
            None => (MemberTable::default(), 0),
        };
        let wanted = roster.others(settings.node_id, &table);
        let others: Vec<u64> = wanted.iter().map(|peer| peer.id).collect();
        // Alone, with nobody to hear from: the member elects itself.
        let alone = others.is_empty() && table.voters() == [settings.node_id];
        let mut peers = None;
        let mut unresolved = false;
        if let Some(listener) = listener {
            let unreachable = |error: &dyn std::fmt::Display| StartError::Peers(error.to_string());
            // The start of the server has looked up the names it knew
            // of. One that it did not is not waited for here: the thread
            // connects to that node when its address is there.
            let mut remotes = Vec::new();
            for other in &wanted {
                match status.names().lookup(&other.host) {
                    Answer::At(ip) => remotes.push(
                        peer::remote(other, ip, shard)
                            .map_err(|error| unreachable(&format!("thread {shard}: {error}")))?,
                    ),
                    Answer::Wait | Answer::Failed(_) => unresolved = true,
                }
            }
            let config = peer::Config::new(settings.node_id, remotes, RECV_GROUP);
            peers = Some(Peers::new(config, listener));
        }
        let first_shard = shard == 0;
        let test_changes = (first_shard && std::env::var_os(TEST_CHANGES).is_some())
            .then(|| settings.data_dir.clone());
        let meta = first_shard
            .then(|| MetaWriter::open(&settings.data_dir))
            .flatten();

        let founding = (first_shard && roster.founding.mark().is_none())
            .then(|| roster.founding(settings.node_id));
        if let Some(founding) = &founding {
            say_founding(founding, settings.cluster_id);
        }
        self.replication = Some(Box::new(Replication {
            out: Output::new(),
            status,
            links,
            // Not before a node that is alone has executed its log, which
            // waits for the completions of its log only.
            peers: None,
            others,
            node: settings.node_id,
            cluster: settings.cluster_id,
            // The members are looked at once more by the first iteration:
            // the node is told them, and `node.meta` is brought forward.
            // So are they where the transport is still to be set up.
            members_seen: match first_shard || alone || unresolved {
                true => 0,
                false => members_seen,
            },
            asked: 0,
            seek_in: SEEK_TICKS,
            reach: Reach::new(shard),
            version_refused: false,
            members_differ: false,
            founding,
            founding_say_in: FOUNDING_SAY_TICKS,
            founding_ask_again: false,
            differ: Vec::new(),
            // The thread of the first shard may have gone on since the
            // configuration of this one was made: it is looked at again.
            founding_seen: 0,
            strangers: Vec::new(),
            meta,
            removed_ticks: None,
            removed_grace: settings.election_ticks,
            left: false,
            test_changes,
            refused: Vec::new(),
            frames_dropped: 0,
            ticks: Ticker::new(Instant::now(), settings.tick),
            tick_owed: false,
            sync_entries: settings.wal_sync != WalSync::Never,
            snapshots: Snapshots {
                last: restored.file,
                ..Snapshots::default()
            },
            transfers: Transfers::new(
                settings.data_dir.join(shard_dir_name(shard)),
                shard,
                threads,
                max_memory / threads,
            ),
            began: Instant::now(),
            began_cpu: Duration::ZERO,
            idle_at: Cell::new((Instant::now(), Duration::ZERO)),
            measured: false,
            caught_up: None,
            recording: false,
            marked: None,
            ready: false,
        }));
        // The commit of a write already gathers the replies of a
        // connection: holding them back for each other would only add a
        // wake-up per millisecond.
        self.hold_ms = 0;
        // Nearly every result of a connection now waits for the log. A
        // new connection is charged the soft limit for each, as on a
        // server that executes most commands at once, or its first
        // pipeline would have all its replies made before any of them
        // counts. It is let off sooner, so that it does not get one
        // request through per commit for long.
        self.quick_estimate = true;

        if alone {
            self.elect_alone(settings)
                .map_err(|error| failed(error.to_string()))?;
        }
        if let Some(transport) = &mut peers {
            transport
                .start(self.dispatcher.store_mut())
                .map_err(StartError::Uring)?;
        }
        if let Some(replication) = self.replication.as_deref_mut() {
            replication.peers = peers;
            replication.snapshots.serving = true;
            if alone {
                // Its log may have named other members since.
                replication.members_seen = 0;
            }
        }
        let executed = self.dispatcher.replica().map_or(0, |replica| {
            replica.applied().0.index.saturating_sub(based_on)
        });
        // On a node of a cluster the log is executed once a leader says how
        // much of it is committed.
        match restored.base {
            Some(_) if alone => eprintln!(
                "shardcoredb: shard {shard}: loaded {} keys from the snapshot at log entry \
                 {based_on}, executed {executed} log entries behind it",
                restored.file.records
            ),
            Some(_) => eprintln!(
                "shardcoredb: shard {shard}: loaded {} keys from the snapshot at log entry \
                 {based_on}",
                restored.file.records
            ),
            None if alone => eprintln!(
                "shardcoredb: shard {shard}: no snapshot, executed {executed} log entries"
            ),
            None => {}
        }
        if synced >= SLOW_START {
            // The shard takes no part in its group before this, and the
            // node serves nobody: whoever waits for it sees why.
            eprintln!(
                "shardcoredb: shard {shard}: its log took {synced:.1?} to open: {read:.1?} to \
                 read the files, {:.1?} to go through them, {:.1?} until they were synced. The \
                 shard takes no part in its group, and the node does not serve, before that",
                replayed - read,
                synced - replayed,
            );
        }
        Ok(self.dispatcher.store().len() as u64)
    }

    /// Lets the member of a group of one become its leader, and with that
    /// execute the log, before the thread serves; see *Starting* in the
    /// [module](self) documentation. The ticks an election takes are given
    /// one after another, each followed by what the loop does for the
    /// member in an iteration, with the writes of the log waited for.
    /// While the member has more of the log to hand out, no tick is given:
    /// the log is executed a bounded part per iteration.
    fn elect_alone(&mut self, settings: &Settings) -> io::Result<()> {
        // The shards other than the first wait longest, twice their
        // election timeout at most.
        let mut ticks = 4 * (2 * settings.election_ticks + SETTLE_TICKS as usize + 3) + 16;
        loop {
            self.report_wal()?;
            let more = self.wants_finish();
            let restored = self.dispatcher.replica().is_some_and(|replica| {
                replica.status() == ShardStatus::Serving && replica.backlog() == 0
            });
            if restored && !more {
                break;
            }
            if !more {
                if ticks == 0 {
                    break;
                }
                ticks -= 1;
                if let (Some(replication), Some(replica)) =
                    (self.replication.as_deref(), self.dispatcher.replica_mut())
                {
                    replica.tick(&replication.status.view);
                }
            }
            self.now_ms = unix_time_ms();
            self.end_replicated()?;
            self.dispatcher
                .store_mut()
                .settle_wal()
                .map_err(|error| log_failed(self.id, &error))?;
        }
        // A member that does not serve yet gets there by the ticks of the
        // loop; until then its clients are told to try again.
        if let Some(replication) = self.replication.as_deref_mut() {
            replication.ticks.restart(Instant::now());
        }
        Ok(())
    }

    /// Tells the member how far its log is written and synced, and starts
    /// the next request of the log's job if the completion of the last one
    /// left it one. A log that has failed is the end.
    fn report_wal(&mut self) -> io::Result<()> {
        let Some(wal) = self.dispatcher.store().wal() else {
            return Ok(());
        };
        if let Some(error) = wal.failed() {
            return Err(log_failed(self.id, error));
        }
        let (written, synced) = (wal.written(), wal.synced());
        if let Some(replica) = self.dispatcher.replica_mut() {
            replica.wal_written(written.0, written.1);
            replica.wal_synced(synced.0, synced.1);
        }
        self.dispatcher.store_mut().start_wal();
        Ok(())
    }

    /// The beginning of an iteration of a replicated shard, after the
    /// completions were reaped and before any request is looked at: what
    /// became of the log, then the tick if one is due. In this order a
    /// sync that has completed lets this very iteration answer what waited
    /// for it, and a member that has lost its place refuses the requests
    /// of this iteration instead of taking them. The tick of a thread that
    /// is late is given by [`end_replicated`](Self::end_replicated)
    /// instead, after what arrived has been taken.
    pub(super) fn begin_replicated(&mut self) -> io::Result<()> {
        self.report_wal()?;
        self.snapshot_ended();
        self.pace_apply();
        let now = Instant::now();
        let writing = self.dispatcher.store().own_snapshot_writing();
        let travelling = self
            .replication
            .as_deref()
            .is_some_and(|replication| replication.transfers.active());
        let Self {
            dispatcher,
            replication,
            state,
            ..
        } = self;
        let (Some(replication), true) =
            (replication.as_deref_mut(), dispatcher.replica().is_some())
        else {
            return Ok(());
        };
        if replication.measured {
            let (idle_at, idle_cpu) = replication.idle_at.get();
            state.snapshot_iteration(
                idle_at.saturating_duration_since(replication.began),
                idle_cpu.saturating_sub(replication.began_cpu),
            );
        }
        replication.began = now;
        replication.measured = writing || travelling;
        if replication.measured {
            replication.began_cpu = thread_cpu_time();
        }
        // One tick if one is due, for the member and for the transport,
        // which count their timeouts in them. A thread that is late gives
        // it after it has taken what arrived in this iteration, and does
        // not make up for the ticks it missed; see
        // `shardcoredb_replication::ticks`.
        match replication.ticks.due(now) {
            Due::No => {}
            Due::Now => self.tick_replicated()?,
            Due::Late => replication.tick_owed = true,
        }
        self.publish_figures();
        Ok(())
    }

    /// One tick of the shard's member and of its connections to the other
    /// nodes, and of everything else the thread counts in ticks.
    fn tick_replicated(&mut self) -> io::Result<()> {
        let id = self.id as u32;
        let Self {
            dispatcher,
            replication,
            ..
        } = self;
        let (Some(replication), (store, Some(replica))) =
            (replication.as_deref_mut(), dispatcher.store_and_replica())
        else {
            return Ok(());
        };
        // The thread of the first shard asks its own group when it takes
        // the command.
        if id != 0 {
            members_asked(replica, &replication.status, &mut replication.asked);
        }
        // The place is named where the shard is about to propose the
        // change that has it follow the first one.
        replica.tick_with(&replication.status.view, &mut |_| {
            crate::cluster::place("member-follow");
        });
        // The thread takes nothing from the other nodes while it has
        // more of a snapshot than it has loaded: the member answers
        // for the heartbeats it does not see meanwhile.
        if replication.transfers.congested() {
            replica.snapshot_waits();
        }
        if let Some(peers) = &mut replication.peers {
            peers.tick(store, &mut replication.links)?;
        }
        replication.seek_in = replication.seek_in.saturating_sub(1);
        if replication.seek_in == 0 {
            replication.seek_in = SEEK_TICKS;
            seek_members(id as usize, replication, replica.members());
        }
        if replica.take_caught_up() {
            replication.status.set_caught_up(id);
            replication.recording = true;
        }
        if let Some((segment, end)) = store.wal().map(WalFile::synced) {
            let records = end > SEGMENT_HEADER_LEN as u64;
            (replication.status).set_log(id, logs::files(segment, records));
        }
        if let Some(meta) = &mut replication.meta {
            meta.caught_up(&replication.status);
            meta.logs(&replication.status);
            for shard in meta.tick() {
                replication.status.set_caught_up_recorded(shard);
            }
        }
        if replication.recording && replication.status.caught_up_recorded(id) {
            replication.recording = false;
            replica.caught_up_recorded();
            eprintln!(
                "shardcoredb: shard {id} has caught up with the leader of its group: it holds \
                 what that leader has committed, and votes from here on"
            );
        }
        if let Some(founding) = &replication.founding {
            replication.founding_say_in -= 1;
            if replication.founding_say_in == 0 {
                replication.founding_say_in = FOUNDING_SAY_TICKS;
                say_founding(founding, replication.cluster);
                replication.founding_ask_again = true;
            }
        }
        if let Some(dir) = &replication.test_changes {
            take_test_change(dir, replica);
        }
        if !replication.members_differ && replica.stats().members_differed > 0 {
            replication.members_differ = true;
            eprintln!(
                "shardcoredb: shard {id}: another node has other members of this shard's \
                 group than this node ({}), after as many changes: the nodes of a cluster \
                 have to be given the same --peers at its first start. The node goes on \
                 with the members it has; a node that it reaches at another address than \
                 the others do may not be reached at all (counted as \
                 raft_members_differed in INFO replication)",
                replica.members()
            );
        }
        // See *Members* in the module documentation.
        if replica.removed() && !replication.left {
            let ticks = replication.removed_ticks.get_or_insert(0);
            *ticks += 1;
            let waited = *ticks > replication.removed_grace;
            // Not after a time alone: a member that applied the
            // removal itself may be the only one that knows it is
            // committed, and of two nodes the other then needs this
            // one to get there.
            if waited && replica.removal_confirmed() {
                replication.left = true;
                replication.status.set_removed(id);
                // The transport lets go of the other nodes.
                replication.members_seen = 0;
                eprintln!("shardcoredb: shard {id}: this node was removed from the shard's group");
            } else if waited && (*ticks - replication.removed_grace) % REMOVED_SAY_TICKS == 1 {
                eprintln!(
                    "shardcoredb: shard {id}: this node was removed from the shard's \
                     group, and no node that stays has said that it has the removal: \
                     the node goes on, for the others may need it to make the removal, \
                     until one of them does"
                );
            }
        }
        if id == 0 && replication.left && replication.status.removed_everywhere() {
            // Its own members if it applied the change that removed
            // it, and else those it was told.
            let table = replica.removed_by().unwrap_or(replica.members());
            let ids: Vec<u64> = table.members().iter().map(|member| member.id).collect();
            let known = (!table.contains(replication.node)).then_some(&ids[..]);
            if let Some(meta) = &mut replication.meta {
                meta.members(table);
                meta.finish();
            }
            return Err(io::Error::other(removed_message(
                replication.node,
                replication.cluster,
                known,
            )));
        }
        say_members(id, replication, replica);
        Ok(())
    }

    /// Publishes the figures of the shard for `INFO` and for the other
    /// threads of the node.
    fn publish_figures(&mut self) {
        let id = self.id as u32;
        let (Some(replication), Some(replica)) =
            (self.replication.as_deref(), self.dispatcher.replica())
        else {
            return;
        };
        let peers = replication.peers.as_ref();
        let connected = |node: &&u64| peers.is_some_and(|peers| peers.connected(**node));
        let figures = ShardFigures {
            commit: replica.group().commit_index(),
            applied: replica.applied().0.index,
            peers_connected: replication.others.iter().filter(connected).count() as u32,
            frames_dropped: replication.frames_dropped,
            sending: replica.sending() as u32,
            loading: replica.empty() || replica.loading(),
            members_epoch: replica.members().epoch(),
            stats: replica.stats(),
        };
        replication.status.publish(id, &figures);
    }

    /// A completion of a request of a connection to another node, or of
    /// the listener for them: bytes that arrived go through the link of
    /// their connection into the member.
    pub(super) fn on_peer(&mut self, completion: (u64, i32, u32)) -> io::Result<()> {
        let Self {
            dispatcher,
            replication,
            bufs,
            ..
        } = self;
        let (Some(replication), (store, Some(replica))) =
            (replication.as_deref_mut(), dispatcher.store_and_replica())
        else {
            return Ok(());
        };
        let Some(peers) = &mut replication.peers else {
            return Ok(());
        };
        // SAFETY: the completion was reaped from this thread's ring, which
        // `store` queues on, and is handed in once; `bufs` is registered
        // there as `RECV_GROUP`, the group the transport was set up with.
        unsafe { peers.complete(store, bufs, &mut replication.links, replica, completion)? };
        Ok(())
    }

    /// Sends what the member has for other nodes, and acts on what became
    /// of the connections to them since the last iteration: a node that
    /// is gone is reported to the member, and one that is set up
    /// differently is refused; see *Nodes* in the [module](self)
    /// documentation.
    fn talk_to_peers(&mut self) -> io::Result<()> {
        let id = self.id;
        let Self {
            dispatcher,
            replication,
            ..
        } = self;
        let (Some(replication), (store, Some(replica))) =
            (replication.as_deref_mut(), dispatcher.store_and_replica())
        else {
            return Ok(());
        };
        // What the other shards of the node go by, and multi-key commands:
        // not only at the ticks, so that a shard that has just begun to
        // serve is known to.
        let group = replica.group();
        let state = ShardState {
            leader: group.leader(),
            term: group.term(),
            led: group.role() == Role::Leader,
            serving: replica.status() == ShardStatus::Serving,
        };
        replication.status.view.publish(id as u32, state);
        // See *Ready* in the module documentation.
        if replication.caught_up.is_none() && state.leader != 0 {
            replication.caught_up = Some(group.commit_index());
        }
        let applied = replica.applied().0.index;
        let ready = replication
            .caught_up
            .is_some_and(|commit| applied >= commit)
            && !replica.empty()
            // One that joined or came back empty is ready when it holds
            // what the cluster had committed, and gives its vote.
            && replica.catching_up().is_none()
            // A node that joins is ready when it is a member, by the log
            // or the snapshot it was sent; one that was removed is not.
            && replica.members().contains(replication.node)
            && (state.serving || (!state.led && state.leader != 0));
        if ready != replication.ready {
            replication.ready = ready;
            replication.status.set_ready(id as u32, ready);
        }
        let marked = replica.catching_up().map(|began| match began {
            Began::Back => "back",
            Began::Join => "join",
        });
        if marked != replication.marked {
            replication.marked = marked;
            replication.status.set_catching_up(id as u32, marked);
        }

        // The members of the group have changed.
        if replica.members_version() != replication.members_seen {
            replication.members_seen = replica.members_version();
            follow_members(id, replication, store, replica)?;
            // Not only at the next tick: a command that changes the
            // members is answered when every shard has said that it has
            // them.
            say_members(id as u32, replication, replica);
        }

        follow_founding(replication, replica)?;
        // The handshake of a new connection, and the frames by connection.
        replication.links.route(&mut replication.out, replica);
        let Some(peers) = &mut replication.peers else {
            replication.out.sends.clear();
            replication.out.closes.clear();
            return Ok(());
        };
        peers.send(store, &mut replication.out.sends)?;
        // A node that was removed has been sent the members, and its
        // connection ends behind them.
        for connection in replication.out.closes.drain(..) {
            peers.close_when_sent(&mut replication.links, connection);
        }
        let events: Vec<Event> = peers.events().collect();
        for event in events {
            let mismatch = event.mismatch();
            if let Event::Down {
                why: Why::Link(LinkError::Inbound(InboundError::Handshake(error))),
                node,
                ..
            } = event
                && matches!(error, HandshakeError::UnknownVersion(_))
                && !std::mem::replace(&mut replication.version_refused, true)
            {
                let node = node.map_or_else(|| "a node".to_owned(), |node| format!("node {node}"));
                eprintln!(
                    "shardcoredb: shard {id}: refused a connection with {node}: {error}. Nodes \
                     that speak different versions of the peer protocol do not replicate with \
                     each other: run the same version of the server on every node"
                );
            }
            if let Event::Down {
                why: Why::Link(LinkError::Stranger { ours, theirs }),
                node: Some(node),
                ..
            } = event
                && !replication.strangers.contains(&node)
            {
                replication.strangers.push(node);
                eprintln!(
                    "shardcoredb: shard {id}: node {node} is not of this cluster: it has the \
                     id of this cluster and another mark ({theirs}, and this node {ours}), so \
                     it is of a cluster that was founded by itself. Neither takes anything \
                     from the other, and this node goes on without it. One of the two was \
                     founded by mistake: see 'Founding a cluster' in docs/replication.md"
                );
            }
            match event {
                Event::Up { node, connection } => {
                    replication.status.set_matched();
                    // One that is refused each time it connects is not
                    // spoken of again.
                    if !replication.strangers.contains(&node) {
                        eprintln!("shardcoredb: shard {id}: connected to node {node}");
                    }
                    // Not a reason to refuse the node: the leader decides
                    // what is taken, and every node stores what the log
                    // says. Said once for a node, not once per thread.
                    let theirs = replication.links.hello(connection);
                    if let Some(warning) = theirs
                        .and_then(|hello| replication.status.memory_of(node, hello.max_memory))
                    {
                        eprintln!("shardcoredb: {warning}");
                    }
                }
                Event::Down {
                    node, matched, why, ..
                } => {
                    if let Some(node) = node.filter(|node| !peers.connected(*node)) {
                        replica.peer_lost(node);
                        replication.transfers.lost(store, node);
                        if matched && !replication.strangers.contains(&node) {
                            eprintln!(
                                "shardcoredb: shard {id}: the connection to node {node} is \
                                 gone ({why:?})"
                            );
                        }
                    }
                }
                Event::Dropped {
                    connection,
                    node,
                    frames,
                    entries,
                } => {
                    replication.frames_dropped += frames;
                    replication.links.unsent(connection);
                    // One of them may have said how much is committed,
                    // which nothing says again to a node that holds
                    // everything, and which one that has not caught up
                    // waits for.
                    if let Some(node) = node {
                        replica.peer_changed(node);
                        // A heartbeat alone says nothing about the entries
                        // that are on their way.
                        if entries {
                            replica.entries_lost(node);
                        }
                    }
                }
            }
            let Some(mismatch) = mismatch else {
                continue;
            };
            // A node that holds something of its cluster, or was accepted
            // by another node, is not the one that is set up wrongly as
            // far as it can tell: it refuses the other node and goes on.
            let stays = replication.status.matched() || replication.status.took_part();
            if !replication.refused.contains(&mismatch) {
                replication.refused.push(mismatch);
                let goes_on = match stays {
                    true => ". This node goes on without that node",
                    false => "",
                };
                eprintln!(
                    "shardcoredb: shard {id}: refused a connection with another node of \
                     --peers: {mismatch}{goes_on}"
                );
            }
            if !stays {
                // Nothing of another node was taken in, nothing was sent
                // to one, and no shard of this node has committed
                // anything. If this start was the first on the data
                // directory, the server removes what it wrote there when
                // its threads have ended.
                replication.status.set_refused();
                return Err(io::Error::other(format!(
                    "this node cannot join its cluster: {mismatch}. No other node of --peers \
                     has accepted this one since it started, so the server stops; start it \
                     with the settings of the other nodes"
                )));
            }
        }
        // A piece of a snapshot that is on its connection lets the member
        // ask for the next one, in an iteration of its own.
        let unsent = |node| peers.unsent(node);
        if replication.transfers.sent(store, replica, unsent) {
            replication.out.more = true;
        }
        // While more of a snapshot has arrived than the shard wants to
        // hold, the rest waits in the kernel.
        peers.hold(store, replication.transfers.congested())?;
        Ok(())
    }

    /// The end of an iteration of a replicated shard, once, after the
    /// requests of the connections and of the other threads were handed
    /// in: executes what the member releases, delivers the replies, and
    /// queues what the member wants in its log.
    pub(super) fn end_replicated(&mut self) -> io::Result<()> {
        let now_ms = self.now_ms;
        self.fed_late = false;
        // The tick of an iteration that found the thread late: what the
        // other nodes sent while it was away has been taken by now.
        let owed = |replication: &mut Replication| std::mem::take(&mut replication.tick_owed);
        if self.replication.as_deref_mut().is_some_and(owed) {
            self.tick_replicated()?;
            self.publish_figures();
        }
        let Self {
            id,
            dispatcher,
            conns,
            dirty,
            replication,
            state,
            limits,
            ..
        } = self;
        let Some(replication) = replication.as_deref_mut() else {
            return Ok(());
        };
        let out = &mut replication.out;
        // The pieces of a snapshot that were read for other nodes since
        // the last iteration leave with this one.
        if let (store, Some(replica)) = dispatcher.store_and_replica() {
            replication.transfers.pieces(store, replica);
        }
        dispatcher
            .finish_iteration(now_ms, out, |ticket, body| {
                // The connection is still there: a slot is not released
                // while results are outstanding.
                let Some(conn) = conns.get_mut(ticket.conn as usize).and_then(Option::as_mut)
                else {
                    debug_assert!(false, "result for a released connection");
                    return;
                };
                conn.replies.complete(ticket.slot, body);
                // One commit can release every command a connection has
                // sent: the hard limit holds between two of their
                // replies, not only once all of them are there.
                conn.give_up_over(limits, state);
                if conn.dead {
                    conn.replies.abandon();
                }
                if !conn.dirty {
                    conn.dirty = true;
                    dirty.push(ticket.conn);
                }
            })
            .map_err(|fatal| member_failed(*id, fatal))?;
        // A snapshot that another node needs, and one that arrives; see
        // the module `transfer`.
        replication.transfers.routed(&out.frames);
        if let (store, Some(replica)) = dispatcher.store_and_replica() {
            let transfers = &mut replication.transfers;
            transfers.read(store, replica, &out.reads);
            let loaded = transfers.load(store, replica, &mut out.loads);
            if let Some(file) = loaded.installed {
                replication.snapshots.last = file;
                state.shard_saved(*id, now_ms / 1000);
            }
            // The rest of what has arrived is loaded by the iterations
            // that follow, which do not wait for anything to happen.
            out.more |= loaded.more;
        }
        let sync_entries = replication.sync_entries;
        if dispatcher
            .store_mut()
            .wal_output(out, sync_entries)
            .is_err()
        {
            let reason = dispatcher
                .store()
                .wal()
                .and_then(WalFile::failed)
                .map_or_else(|| "the log is closed".to_owned(), ToString::to_string);
            return Err(log_failed(*id, &reason));
        }
        self.drive_snapshots();
        self.pace_apply();
        self.talk_to_peers()
    }

    /// Tells the member how the snapshot that the shard was writing has
    /// ended, and whoever asked every shard for one (`BGSAVE`, `SAVE`).
    fn snapshot_ended(&mut self) {
        let Some(ended) = self.dispatcher.store_mut().take_own_snapshot() else {
            return;
        };
        let Some(replication) = self.replication.as_deref_mut() else {
            return;
        };
        let snapshots = &mut replication.snapshots;
        let writing = snapshots.writing.take();
        let file = match ended {
            Ok(written) => {
                if let Some(replica) = self.dispatcher.replica_mut() {
                    replica.snapshot_durable(written.mark.last.index);
                }
                snapshots.last = ShardFile {
                    len: written.len,
                    records: written.records,
                };
                if let Some(writing) = writing {
                    self.state.shard_saved(self.id, writing.begun_s);
                }
                Some(snapshots.last)
            }
            Err(failed) => {
                eprintln!(
                    "shardcoredb: shard {}: no snapshot at log entry {}: {}. The log is kept \
                     as it is, and a snapshot is tried again",
                    self.id, failed.mark.last.index, failed.error
                );
                if let Some(replica) = self.dispatcher.replica_mut() {
                    replica.snapshot_failed(failed.mark.last.index);
                }
                snapshots.retry_at = Some(Instant::now() + RETRY_FAILED);
                None
            }
        };
        if let Some(generation) = writing.and_then(|writing| writing.generation) {
            self.dispatcher
                .shard_saved(ShardOutcome { generation, file });
        }
    }

    /// Begins a snapshot of the shard if the member or a client has asked
    /// for one and the store is at the end of a log entry; see *Snapshots*
    /// in the [module](self) documentation. After the steps of an
    /// iteration.
    fn drive_snapshots(&mut self) {
        let now_s = self.now_ms / 1000;
        let Self {
            id,
            dispatcher,
            replication,
            state,
            ..
        } = self;
        let Some(replication) = replication.as_deref_mut() else {
            return;
        };
        let asks = |step: &Do<Waiting>| matches!(step, Do::Snapshot(_));
        let snapshots = &mut replication.snapshots;
        snapshots.wanted |= replication.out.steps.iter().any(asks);
        if let Some(generation) = dispatcher.store_mut().take_snapshot_request() {
            snapshots.asked = Some(generation);
        }
        let due = snapshots.retry_at.is_none_or(|at| Instant::now() >= at);
        let pending = snapshots.wanted || snapshots.asked.is_some();
        if !pending || snapshots.writing.is_some() || !snapshots.serving || !due {
            return;
        }
        snapshots.retry_at = None;
        let Some(replica) = dispatcher.replica_mut() else {
            return;
        };
        let begun = replica.begin_snapshot();
        let whole = replica.applied_mark().is_some();
        let gone = replica.empty() || replica.stopped() || !replica.started();
        let unnamed = replica.without_members();
        // What whoever asked every shard is told now, if anything.
        let mut answer = None;
        match begun {
            Some(meta) => {
                let index = meta.mark.index;
                let mark = Mark {
                    last: LastIncluded {
                        index,
                        term: meta.mark.term,
                        voters: meta.members.voters(),
                        learners: meta.members.learners(),
                        details: Some(details_of(&meta.members)),
                    },
                    applied_ms: meta.now_ms,
                };
                match dispatcher.store_mut().begin_own_snapshot(mark) {
                    Ok(()) => {
                        snapshots.wanted = false;
                        snapshots.writing = Some(Writing {
                            index,
                            generation: snapshots.asked.take(),
                            begun_s: now_s,
                        });
                    }
                    Err(refused) => {
                        if let Some(replica) = dispatcher.replica_mut() {
                            replica.snapshot_failed(index);
                        }
                        let wait = match refused {
                            Refused::Busy | Refused::NoSlot => RETRY_BUSY,
                            Refused::NotSetUp | Refused::Membership(_) => {
                                eprintln!(
                                    "shardcoredb: shard {id}: cannot write a snapshot: \
                                     {refused:?}"
                                );
                                answer = snapshots.asked.take().map(|asked| (asked, None));
                                RETRY_FAILED
                            }
                        };
                        snapshots.retry_at = Some(Instant::now() + wait);
                    }
                }
            }
            // The member asks again when it has members. A client is told
            // now: nobody knows when the log gets there.
            None if unnamed => {
                snapshots.wanted = false;
                if let Some(asked) = snapshots.asked.take() {
                    eprintln!(
                        "shardcoredb: shard {id}: no snapshot on request: this node has not \
                         caught up as far as the log entry that names the members of the \
                         cluster; ask again when it has"
                    );
                    answer = Some((asked, None));
                }
            }
            // The store holds nothing that the last snapshot does not.
            None if whole => {
                snapshots.wanted = false;
                if let Some(asked) = snapshots.asked.take() {
                    state.shard_saved(*id, now_s);
                    answer = Some((asked, Some(snapshots.last)));
                }
            }
            // There is no store to take a snapshot of.
            None if gone => {
                snapshots.wanted = false;
                answer = snapshots.asked.take().map(|asked| (asked, None));
            }
            // In the middle of an entry: at its end.
            None => {}
        }
        debug_assert!(
            snapshots.writing.is_none_or(|writing| writing.index > 0),
            "a snapshot ends at an entry"
        );
        if let Some((generation, file)) = answer {
            dispatcher.shard_saved(ShardOutcome { generation, file });
        }
    }

    /// Has the member hold apply while the snapshot being written has more
    /// waiting for the disk than it may, and go on once that is under half
    /// the limit; see *Snapshots* in the [module](self) documentation.
    fn pace_apply(&mut self) {
        let backlog = self.dispatcher.store().snapshot_backlog();
        let (Some(replication), Some(replica)) = (
            self.replication.as_deref_mut(),
            self.dispatcher.replica_mut(),
        ) else {
            return;
        };
        let holding = &mut replication.snapshots.holding;
        match backlog {
            Some((waiting, limit)) if waiting > limit => {
                if !*holding {
                    *holding = true;
                    replica.hold_apply();
                    self.state.snapshot_apply_held();
                }
            }
            Some((waiting, limit)) if waiting > limit / 2 => {}
            _ => {
                if std::mem::take(holding) {
                    replica.release_apply();
                    // What waited is handed out without waiting for
                    // anything else to happen.
                    replication.out.more = true;
                }
            }
        }
    }

    /// How long the thread may sleep before the next tick of the shard's
    /// member is due, or a snapshot that could not be begun is tried again.
    pub(super) fn tick_wait(&self) -> Option<Duration> {
        let replication = self.replication.as_deref()?;
        let now = Instant::now();
        let cpu = match replication.measured {
            true => thread_cpu_time(),
            false => Duration::ZERO,
        };
        replication.idle_at.set((now, cpu));
        let snapshots = &replication.snapshots;
        let pending = snapshots.wanted || snapshots.asked.is_some();
        let retry = snapshots
            .retry_at
            .filter(|_| pending && snapshots.writing.is_none());
        let next_tick = replication.ticks.next();
        let next = retry.map_or(next_tick, |at| at.min(next_tick));
        let wait = next.saturating_duration_since(now);
        if replication.transfers.busy() {
            return Some(wait.min(TRANSFER_POLL));
        }
        Some(wait)
    }

    /// `true` if the member left committed entries for the next
    /// iteration because the last one had handed out as many as one may.
    fn wants_finish(&self) -> bool {
        self.replication
            .as_deref()
            .is_some_and(|replication| replication.out.more)
    }

    /// `true` if the loop must not sleep before its next iteration: the
    /// member has more committed entries to hand out, a connection that
    /// had been paused handed it requests after it was last asked what
    /// there is to do (they would wait for the next tick), or the log of the
    /// shard has a request to submit or has failed. A completion of the
    /// log can be reaped in the middle of an iteration, after the place
    /// where the next request is started.
    pub(super) fn replicated_wants_loop(&self) -> bool {
        self.wants_finish()
            || self.fed_late
            || self
                .dispatcher
                .store()
                .wal()
                .is_some_and(WalFile::wants_owner)
    }
}

/// The members of the shard's group; until the cluster is founded, those
/// that it is to begin with, since the shard has none before.
fn members_to_reach<'a>(replica: &'a Replica, roster: &'a Roster) -> &'a MemberTable {
    match replica.held() {
        true => &roster.first,
        false => replica.members(),
    }
}

/// Brings what the thread keeps of the other nodes in step with the
/// members of its shard's group; see *Members* in the [module](self)
/// documentation.
fn follow_members(
    id: usize,
    replication: &mut Replication,
    store: &mut Shard,
    replica: &Replica,
) -> io::Result<()> {
    let status = Arc::clone(&replication.status);
    let table = members_to_reach(replica, status.roster());
    if id == 0 {
        replication.status.set_members(table);
        // That the node was removed is written down when every shard has
        // removed it, and not here: until then it starts again as the
        // member of the other shards that it is.
        if let Some(meta) = replication
            .meta
            .as_mut()
            .filter(|_| table.contains(replication.node))
        {
            meta.members(table);
        }
    }
    // A thread whose shard has removed the node connects to nobody.
    let wanted = match replication.left {
        true => Vec::new(),
        false => replication.status.roster().others(replication.node, table),
    };
    let others: Vec<u64> = wanted.iter().map(|peer| peer.id).collect();
    // None while a node that was alone executes its log at the start; the
    // members are looked at once more when the transport is there.
    let Some(peers) = &mut replication.peers else {
        return Ok(());
    };
    let gone: Vec<u64> = (peers.remotes().iter().map(|remote| remote.node))
        .filter(|node| !others.contains(node))
        .collect();
    for node in gone {
        peers.remove_remote(&mut replication.links, node);
        eprintln!(
            "shardcoredb: shard {id}: node {node} is no longer a member of the shard's group: \
             the connection to it is given up"
        );
    }
    replication.transfers.keep(store, &others);
    replication.others = others;
    // The members that are new are dialled; a dial that is under way for
    // a member that has not changed is left as it is.
    seek_members(id, replication, table);
    Ok(())
}

/// Says which nodes the founding of the cluster waits for.
fn say_founding(founding: &Founding, cluster: u64) {
    let says = founding.says();
    if says.founders.is_empty() {
        // A node that joins waits to be added, and has said so.
        return;
    }
    let waits = founding.waits_for();
    if waits.is_empty() {
        return;
    }
    eprintln!(
        "shardcoredb: cluster {cluster} is not founded yet. That needs all of its first nodes \
         ({}) up at the same time, once; this node waits for {}. No shard has a leader before \
         that. If one of them never comes, stop every node, empty the data directory of each \
         and start them with another --peers",
        list(&says.founders),
        list(&waits),
    );
}

/// Says that the cluster is founded, if it is, and what this node is in it.
fn say_founded(founding: &Founding, cluster: u64) {
    let Some(mark) = founding.mark() else {
        return;
    };
    if founding.founder() {
        eprintln!("shardcoredb: cluster {cluster} is founded, with the mark {mark}");
    } else if founding.unsure() {
        eprintln!(
            "shardcoredb: cluster {cluster} was founded before (mark {mark}), and with this node \
             if --peers is right: its data directory was lost. The node that says so joined the \
             cluster later and does not know its first nodes, so this node does not go by \
             --peers: it holds nothing and is told the members by the cluster. It gives no vote \
             in a shard before it has caught up there"
        );
    } else if !founding.joins() {
        eprintln!(
            "shardcoredb: cluster {cluster} was founded before (mark {mark}), and with this node: \
             its data directory was lost. The node is a member that holds nothing. It gives no \
             vote in a shard before it has caught up there"
        );
    }
}

/// The ids of nodes, for a message.
fn list(nodes: &[u64]) -> String {
    let nodes: Vec<String> = nodes.iter().map(u64::to_string).collect();
    nodes.join(", ")
}

/// Takes what the connections have shown of the clusters that the other
/// nodes are of. On the thread of the first shard that is the founding of
/// this node's cluster ([`Founding`]); the thread of every shard takes
/// what has become of it from the [`NodeStatus`]. See *The founding* in
/// the [module](self) documentation.
fn follow_founding(replication: &mut Replication, replica: &mut Replica) -> io::Result<()> {
    for news in replication.links.take_news() {
        if let LinkNews::Displaced { from, theirs, ours } = news {
            return Err(io::Error::other(format!(
                "node {from} is of a cluster that has the id {} of this one and another mark \
                 ({theirs}, and this node {ours}), and counts this node as a member. So this \
                 node was a member of that cluster, has lost its data directory, and was \
                 started with --cluster-state new where no node of that cluster was there to \
                 say so: it founded another one. The server stops. What it has answered since \
                 is in its data directory and not in that cluster, and nothing is merged. \
                 {REPLACE}. That is not so if this node never was in the cluster of node {from} \
                 and its own cluster is healthy: then node {from} is a stray one of another \
                 cluster that was given the id {} too. Stop node {from}, and start this node \
                 again on its directory",
                replication.cluster, replication.cluster
            )));
        }
        let Some(founding) = &mut replication.founding else {
            continue;
        };
        match news {
            LinkNews::Says { from, order, says } => {
                founding.hear(from, order, says).map_err(|error| {
                    io::Error::other(format!(
                        "this node cannot be of cluster {}: {error}. The server stops. If \
                         --peers was wrong, empty the data directory and start the node again \
                         with the first nodes of the cluster as --peers; otherwise it is of \
                         another cluster",
                        replication.cluster
                    ))
                })?;
            }
            LinkNews::Lost { from, order } => founding.lost(from, order),
            LinkNews::CountedBy(stage) => founding.counted_by(stage),
            LinkNews::Displaced { .. } => {}
        }
    }
    if let Some(founding) = &mut replication.founding {
        while let Some(record) = founding.to_record() {
            let failed = |error: &dyn std::fmt::Display| {
                io::Error::other(format!(
                    "cannot write down the founding of the cluster in {META_NAME}: {error}. The \
                     server stops; it goes on from what the file holds when it is started again"
                ))
            };
            let Some(meta) = &mut replication.meta else {
                return Err(failed(&"the file could not be read"));
            };
            meta.founding(record, founding.unsure_next())
                .map_err(|error| failed(&error))?;
            founding.recorded();
            say_founded(founding, replication.cluster);
            let catching_up = meta.meta.catching_up.as_ref();
            replication.status.set_founding(FoundingStatus {
                says: founding.says(),
                began: catching_up.map(|catching_up| catching_up.began),
                named: !founding.unsure(),
            });
        }
        let missing = founding.waits_for();
        // Behind the news, which may have the answer.
        let again = std::mem::take(&mut replication.founding_ask_again);
        replication.links.ask(&missing, again);
        replication.status.set_founding_waits(missing);
        let differ = founding.differ();
        if differ != replication.differ {
            for (node, theirs) in &differ {
                eprintln!(
                    "shardcoredb: node {node} was started to found cluster {} with the nodes \
                     {}, and this node with the nodes {}: nothing is founded before all of \
                     them are started with the same --peers",
                    replication.cluster,
                    list(theirs),
                    list(&founding.says().founders),
                );
            }
            replication.differ = differ;
        }
        // A node that does not know who the founders are goes on listening
        // for one that does, as long as it has not caught up: what it was
        // started with may be wrong, and then it says so and stops.
        let catching_up = |meta: &MetaWriter| meta.meta.catching_up.is_some();
        let listens = founding.unsure() && replication.meta.as_ref().is_some_and(catching_up);
        if founding.mark().is_some() && !listens {
            replication.founding = None;
        }
    }
    if let Some(founding) = replication.status.founding(&mut replication.founding_seen) {
        let founded = founding.says.record.mark().is_some();
        replication.links.say(founding.says);
        if founded && replica.held() {
            replica.founded(founding.began, founding.named);
            // Whom to reach goes by the members of the shard from now on.
            replication.members_seen = 0;
        }
    }
    Ok(())
}

/// Says what the thread of shard `id` knows of the members of its group,
/// for `MEMBER`, `INFO` and the thread of the first shard.
fn say_members(id: u32, replication: &Replication, replica: &Replica) {
    let peers = replication.peers.as_ref();
    let connected = |node: u64| peers.is_some_and(|peers| peers.connected(node));
    (replication.status).publish_members(id, |members| {
        describe_members(replica, members, replication.asked, connected);
    });
}

/// Looks for the members that the thread is not connected to: one pass
/// of [`Reach`] for each, which says where the member is dialled next.
///
/// Where a member is reached is what the members of the shard's group say
/// of it, a host name as a rule, and where that name points may change:
/// a node that is started again somewhere else keeps its name. `--peers`
/// may name another address for it: the node was moved, and this node
/// was started again with where it is now. So while a member is not
/// connected, its names are looked up again, never on this thread and
/// not more often than [`LOOK_AGAIN`](crate::cluster::reach::LOOK_AGAIN),
/// and the next connection is made to an address they have now, each
/// address in its turn. A node that is connected stays where it is, and
/// nothing is looked up for it.
fn seek_members(id: usize, replication: &mut Replication, table: &MemberTable) {
    if replication.left {
        return;
    }
    // With every member connected there is nobody to look for, which is
    // the rule: nothing is built for it.
    let connected = |peers: &Peers| {
        let reached = |node: &u64| {
            peers.remotes().iter().any(|remote| remote.node == *node) && peers.connected(*node)
        };
        replication.others.iter().all(reached)
    };
    if replication.peers.as_ref().is_some_and(connected) {
        replication.reach.keep(&[]);
        return;
    }
    let Replication {
        peers,
        status,
        reach,
        node,
        ..
    } = replication;
    let Some(peers) = peers else {
        return;
    };
    let roster = status.roster();
    let wanted = roster.others(*node, table);
    let ids: Vec<u64> = wanted.iter().map(|member| member.id).collect();
    reach.keep(&ids);
    for member in &wanted {
        let dialled = (peers.remotes().iter()).find(|remote| remote.node == member.id);
        let now = dialled.map(|remote| remote.addr);
        if now.is_some() && peers.connected(member.id) {
            reach.connected(member.id);
            continue;
        }
        let other = |hint: &&Peer| hint.id == member.id && *hint != member;
        let hint = roster.hints.iter().find(other);
        match reach.pass(status.names(), member, hint, now) {
            Next::Stay => {}
            Next::Unfound(error) => eprintln!(
                "shardcoredb: shard {id}: cannot find node {} at {}: {error}. It is looked \
                 for again",
                member.id,
                member.address()
            ),
            Next::Dial {
                addr,
                source,
                moved_from,
                first_turn,
                unfound,
            } => {
                let remote = peer::Remote {
                    node: member.id,
                    addr,
                };
                peers.add_remote(remote);
                let named = match source {
                    Source::Members => member,
                    Source::Peers => hint.unwrap_or(member),
                };
                if let Some(error) = unfound {
                    eprintln!(
                        "shardcoredb: shard {id}: cannot find node {} at {}, where the members \
                         of the cluster have it: {error}. It is dialled at {addr} instead, \
                         which is {} of --peers, and the name is looked for again",
                        member.id,
                        member.address(),
                        named.address()
                    );
                } else if let Some(old) = moved_from {
                    eprintln!(
                        "shardcoredb: shard {id}: node {} is dialled at {addr} from now on, \
                         where {} points now; it was dialled at {old}",
                        member.id,
                        named.address()
                    );
                } else if first_turn {
                    eprintln!(
                        "shardcoredb: shard {id}: node {} is not reached at {}, where the \
                         members of the cluster have it; trying {} of --peers as well",
                        member.id,
                        member.address(),
                        named.address()
                    );
                }
            }
        }
    }
}

/// Hands a change of the members that a test left in the data directory
/// `dir` to the member of the first shard; see [`TEST_CHANGES`].
fn take_test_change(dir: &Path, replica: &mut Replica) {
    let path = dir.join(TEST_CHANGE_FILE);
    let Ok(line) = fs::read_to_string(&path) else {
        return;
    };
    let refused = |reason: String| {
        let _ = fs::write(dir.join(format!("{TEST_CHANGE_FILE}.refused")), reason);
        let _ = fs::remove_file(&path);
    };
    let change = match parse_change(line.trim()) {
        Ok(change) => change,
        Err(reason) => return refused(reason),
    };
    match replica.change_members(&change) {
        Ok(_) => {
            let _ = fs::remove_file(&path);
        }
        Err(error @ (ChangeError::Members(_) | ChangeError::NotAnchor)) => {
            refused(error.to_string());
        }
        // Not now: it does not lead, or the change before is under way.
        Err(ChangeError::NotRunning | ChangeError::Group(_)) => {}
    }
}

/// The directory of the log of `shard`, for messages.
fn wal_dir(settings: &Settings, shard: usize) -> String {
    settings
        .data_dir
        .join(format!("shard-{shard}"))
        .display()
        .to_string()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::cluster::table_of;

    fn peers(ports: &[(u64, u16)]) -> Vec<Peer> {
        let peer = |(id, port): &(u64, u16)| Peer::at(*id, &format!("10.0.0.{id}:{port}")).unwrap();
        ports.iter().map(peer).collect()
    }

    fn first() -> MemberTable {
        table_of(&peers(&[(1, 7000), (2, 7000), (3, 7000)]))
    }

    /// The table after node 4 was added, promoted, and node 2 removed.
    fn changed() -> MemberTable {
        let add = MemberChange::Add {
            id: 4,
            address: "node-4.example:7400".to_owned(),
        };
        let table = first().change(&add).unwrap();
        let table = table.change(&MemberChange::Promote { id: 4 }).unwrap();
        let table = table.change(&MemberChange::Remove { id: 2 }).unwrap();
        table
            .change(&MemberChange::Add {
                id: 5,
                address: "[::1]:7500".to_owned(),
            })
            .unwrap()
    }

    fn last_of(table: &MemberTable) -> LastIncluded {
        LastIncluded {
            index: 9,
            term: 2,
            voters: table.voters(),
            learners: table.learners(),
            details: Some(details_of(table)),
        }
    }

    #[test]
    fn the_members_of_a_snapshot_file_are_those_that_were_written() {
        for table in [first(), changed()] {
            let last = last_of(&table);
            // Whatever the node began with.
            assert_eq!(table_of_file(&last, &first()), Ok(table.clone()));
            assert_eq!(table_of_file(&last, &MemberTable::default()), Ok(table));
        }
        let table = changed();
        assert_eq!((table.epoch(), table.highest_id()), (4, 5));
        assert_eq!((table.voters(), table.learners()), (vec![1, 3, 4], vec![5]));
    }

    /// A file that names its members by id alone was written by a server
    /// that could not change them: they are the members the node began
    /// with, or the file is not this node's.
    #[test]
    fn a_file_without_addresses_has_the_members_the_node_began_with() {
        let ids = |voters: &[u64], learners: &[u64]| LastIncluded {
            index: 9,
            term: 2,
            voters: voters.to_vec(),
            learners: learners.to_vec(),
            details: None,
        };
        assert_eq!(table_of_file(&ids(&[1, 2, 3], &[]), &first()), Ok(first()));
        for other in [
            ids(&[1, 2], &[]),
            ids(&[1, 2, 3, 4], &[]),
            ids(&[1, 2], &[3]),
            ids(&[1, 2, 4], &[]),
        ] {
            let error = table_of_file(&other, &first()).unwrap_err();
            for part in [
                "format version 2",
                "by their ids alone",
                "not the members this node began with",
                "node.meta",
            ] {
                assert!(error.contains(part), "'{part}' is not in: {error}");
            }
        }
        // A node that joined began with none.
        let error = table_of_file(&ids(&[1, 2, 3], &[]), &MemberTable::default());
        assert!(error.is_err());
    }

    #[test]
    fn changes_for_tests_are_read_from_a_line() {
        assert_eq!(
            parse_change("add 4 Node-4.example:7400"),
            Ok(MemberChange::Add {
                id: 4,
                address: "node-4.example:7400".to_owned()
            })
        );
        assert_eq!(
            parse_change("add 5 [::1]:7500"),
            Ok(MemberChange::Add {
                id: 5,
                address: "[::1]:7500".to_owned()
            })
        );
        assert_eq!(
            parse_change("promote 4"),
            Ok(MemberChange::Promote { id: 4 })
        );
        assert_eq!(
            parse_change(" remove  2 "),
            Ok(MemberChange::Remove { id: 2 })
        );
        for line in [
            "",
            "add",
            "add 4",
            "add four a:1",
            "add 4 a:1 voter",
            "promote",
            "promote 4 now",
            "remove x",
            "drop 4",
        ] {
            let error = parse_change(line).unwrap_err();
            assert!(
                error.contains("is not a change of the members"),
                "{line}: {error}"
            );
        }
        assert!(parse_change("add 4 nowhere").is_err());
        assert!(parse_change("add 4 a:0").is_err());
    }

    /// A data directory of node 1 of [`first`] for one test.
    fn directory() -> PathBuf {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "shardcoredb-meta-writer-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        let settings = Settings {
            cluster_id: 7,
            node_id: 1,
            peers: peers(&[(1, 7000), (2, 7000), (3, 7000)]),
            peer_listen: None,
            data_dir: dir.clone(),
            cluster_state: Default::default(),
            wal_sync: WalSync::Always,
            tick: Settings::DEFAULT_TICK,
            election_ticks: Settings::DEFAULT_ELECTION_TICKS,
            heartbeat_ticks: Settings::DEFAULT_HEARTBEAT_TICKS,
            snapshot_bytes: None,
        };
        NodeMeta::of(&settings, 2).open(&dir).unwrap();
        dir
    }

    /// Ticks until the write that is under way, if any, has ended.
    fn settle(writer: &mut MetaWriter) {
        for _ in 0..10_000 {
            writer.tick();
            if writer.writing.is_none() && !writer.pending {
                return;
            }
            thread::sleep(Duration::from_millis(1));
        }
        panic!("the file is not written");
    }

    #[test]
    fn node_meta_follows_the_members_and_keeps_those_the_node_began_with() {
        let dir = directory();
        let read = || NodeMeta::read(&dir).unwrap().unwrap().0;
        let began = read();
        assert_eq!(began.members, first());
        let text = fs::read_to_string(dir.join(META_NAME)).unwrap();

        let mut writer = MetaWriter::open(&dir).unwrap();
        // The members it has: nothing to write.
        writer.members(&first());
        writer.tick();
        assert!(writer.writing.is_none() && !writer.pending);
        // A shard that has no members yet says nothing.
        writer.members(&MemberTable::default());
        assert!(!writer.pending);

        let add = MemberChange::Add {
            id: 4,
            address: "node-4.example:7400".to_owned(),
        };
        let one = first().change(&add).unwrap();
        writer.members(&one);
        // Another change while the file is being written follows it.
        writer.tick();
        writer.members(&changed());
        settle(&mut writer);
        let now = read();
        assert_eq!(now.members, changed());
        assert_eq!(now.peers, began.peers, "the first members stay");
        assert_eq!(
            NodeMeta {
                members: first(),
                ..now.clone()
            },
            began
        );

        // A shard that is behind, as one that has not executed its log
        // after a start, takes nothing back.
        writer.members(&one);
        writer.members(&first());
        settle(&mut writer);
        assert_eq!(read(), now);

        // Before the server stops, the file has what was said last.
        let last = changed().change(&MemberChange::Remove { id: 1 }).unwrap();
        writer.members(&last);
        writer.finish();
        assert_eq!(read().members, last);
        assert_ne!(fs::read_to_string(dir.join(META_NAME)).unwrap(), text);
        assert!(MetaWriter::open(&dir.join("nowhere")).is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    /// The steps of the founding are on the disk when the writer returns,
    /// with whatever else was still to be written.
    #[test]
    fn node_meta_has_each_step_of_the_founding_at_once() {
        let dir = directory();
        let read = || NodeMeta::read(&dir).unwrap().unwrap().0;
        let mut writer = MetaWriter::open(&dir).unwrap();
        let (mut one, mut two) = (read().founding, 22);
        let mut founding = Founding::new(1, &[1, 2, 3], one.clone());
        for order in 1..3 {
            // Node 2 comes again with another number.
            two += order;
            for (node, number) in [(2, two), (3, 33)] {
                let record = Record::founder(node, &[1, 2, 3], number);
                let says = Founding::new(node, &[1, 2, 3], record).says();
                founding.hear(node, order, says).unwrap();
            }
            one = founding.to_record().unwrap();
            writer.founding(one.clone(), false).unwrap();
            founding.recorded();
            assert_eq!(read().founding, one);
            assert!(read().catching_up.is_none());
        }
        // A write under way is waited for, and nothing of it is lost.
        let add = MemberChange::Add {
            id: 4,
            address: "node-4.example:7400".to_owned(),
        };
        let more = first().change(&add).unwrap();
        writer.members(&more);
        writer.tick();
        // The cluster was founded with another number for this node.
        let lost = Record {
            number: one.number,
            stage: Record::unmarked().stage,
        };
        writer.founding(lost, false).unwrap();
        assert!(writer.writing.is_none() && !writer.pending);
        assert_eq!(read().members, more);
        let all = CatchingUp::all(Began::Back, 2);
        assert_eq!(read().catching_up, all);
        assert_eq!(writer.named, [0, 1]);
        let _ = fs::remove_dir_all(&dir);
    }
}
