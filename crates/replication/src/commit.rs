//! The queue of operations that wait for the log, on the leader of a shard.
//!
//! Without replication a shard executes every operation the moment it takes
//! it, so the operations of a shard take effect in the order the shard took
//! them. With replication a write takes effect only once its log entry is
//! committed, and a read may be answered only once the replica has proven
//! that it still leads. [`CommitQueue`] keeps that order while the
//! operations wait: **the operations that complete do so as if they had been
//! executed one after another in the order they were queued.** In
//! particular:
//!
//! * the operations of one sender complete in the order it sent them;
//! * a read that follows a write, from the same sender or another, sees that
//!   write, and sees no write queued after itself.
//!
//! The queue holds no I/O, no clock and no log. It holds one *ticket* per
//! operation, a value of the caller's choice that says where the reply goes,
//! and it is told what happens to the log: what was proposed, what was
//! confirmed, what is applied.
//!
//! # Writes
//!
//! A write is queued with [`push_write`](CommitQueue::push_write) while its
//! request is added to the log entry the caller is building, and
//! [`proposed`](CommitQueue::proposed) then says at which term and index
//! that entry was appended. When the entry is applied, the queue hands the
//! ticket of each of its operations back, in order (see *Applying* below).
//!
//! # Reads and their barriers
//!
//! A read is queued with [`push_read`](CommitQueue::push_read). Its place in
//! the queue is its *barrier*: it is released only after every write queued
//! before it has been applied or has failed, and no write queued after it is
//! applied before it has run.
//!
//! A read also needs a *read index*: proof, obtained from a quorum, that
//! this replica was still the leader after the read arrived, together with
//! the commit index of that moment. The reads queued since the last call
//! share one such request: [`seal_reads`](CommitQueue::seal_reads) closes
//! the batch and returns its number, and
//! [`read_confirmed`](CommitQueue::read_confirmed) reports the answer. A
//! read is released when it is at the head of the queue, its batch (or a
//! later one, which proves the same) is confirmed, and the applied index has
//! reached the confirmed index.
//!
//! The price of the order is that applying waits for reads: an entry whose
//! write was queued behind a read is not applied past that write until the
//! read has run ([`Step::Hold`]). A read is confirmed by one round of
//! heartbeats and a write is committed by one round of appends and a disk
//! write, so the confirmation is normally there first.
//!
//! # Applying
//!
//! Every entry the replica applies is announced to the queue, whoever
//! proposed it and whatever it holds:
//!
//! ```
//! use shardcoredb_replication::commit::{CommitQueue, Step};
//!
//! let mut queue = CommitQueue::new(0);
//! queue.push_write("SET a 1");
//! queue.push_read("GET a");
//! queue.push_write("SET a 2");
//! queue.proposed(1, 1, 2).unwrap();
//! let batch = queue.seal_reads().unwrap();
//!
//! // The entry is committed before the read is confirmed.
//! queue.begin_entry(1, 1);
//! assert_eq!(queue.next_op(), Step::Apply(Some("SET a 1")));
//! // The second write waits for the read queued before it.
//! assert_eq!(queue.next_op(), Step::Hold);
//! queue.read_confirmed(batch, 0);
//! assert_eq!(queue.next_op(), Step::Read("GET a"));
//! assert_eq!(queue.next_op(), Step::Apply(Some("SET a 2")));
//! queue.end_entry();
//! assert!(queue.is_empty());
//! ```
//!
//! # When leadership is lost
//!
//! [`leadership_lost`](CommitQueue::leadership_lost) fails what can no
//! longer complete and keeps what may still commit. What becomes of each
//! operation is decided, never guessed:
//!
//! | Operation | Outcome |
//! |---|---|
//! | Write not yet proposed | Fails at once ([`Rejection::NotProposed`]) |
//! | Read | Fails at once ([`Rejection::ReadAbandoned`]) |
//! | Write proposed at a term and index | Stays queued until that place in the log is decided |
//! | ... an entry of that term and index is applied | Completes with its real reply |
//! | ... an entry of a later term is applied at or before that index | Fails ([`Rejection::Overwritten`]) |
//! | ... a snapshot is installed that covers that index | Unknown ([`Rejection::Unknown`]) |
//! | ... the caller gives up waiting ([`give_up_undecided`](CommitQueue::give_up_undecided)) | Unknown ([`Rejection::Unknown`]) |
//!
//! The first three kinds of failure are definite: the operation did not take
//! effect and will not, so the sender may repeat it, and the reply is one of
//! the two retryable errors ([`Rejection::client_error`]). Only the last is
//! not: the write may have taken effect, the replica cannot tell, and no
//! reply says so truthfully. A write that is still queued is undecided as
//! well, and its sender waits. The wait is the caller's to bound: a replica
//! that is cut off from the rest of the cluster cannot learn what became of
//! the write until it is reconnected, and
//! [`give_up_undecided`](CommitQueue::give_up_undecided) rejects such
//! writes as [`Rejection::Unknown`] when the caller has waited long enough.
//!
//! The order of the queue holds across a change of leader: operations queued
//! after the replica leads again wait behind the writes of its earlier term
//! that are still undecided.

use std::collections::VecDeque;

pub mod class;

/// The operations of one shard that wait for the log; see the
/// [module documentation](self).
///
/// `T` is the ticket of an operation: whatever the caller needs to send its
/// reply.
#[derive(Debug)]
pub struct CommitQueue<T> {
    /// Every waiting operation, in the order the shard took them.
    items: VecDeque<Item<T>>,
    /// Where the writes of `items` are in the log, in the order of those
    /// writes. The last `unproposed` writes of `items` have no place yet.
    proposals: VecDeque<Proposal>,
    unproposed: usize,
    /// The number of reads in `items`.
    reads: usize,
    /// The batch that a read queued now joins, and how many have joined it.
    open_batch: u64,
    open_reads: usize,
    /// Confirmed batches and their read indexes, ascending by batch.
    confirmed: VecDeque<(u64, u64)>,
    /// The index of the last entry applied in full.
    applied: u64,
    /// The entry being applied.
    entry: Option<Applying>,
    rejected: VecDeque<(T, Rejection)>,
}

#[derive(Debug)]
enum Item<T> {
    Write(T),
    Read { ticket: T, batch: u64 },
}

/// A log entry this replica proposed, and how many of its operations are
/// still in the queue.
#[derive(Debug, Clone, Copy)]
struct Proposal {
    term: u64,
    index: u64,
    ops: usize,
}

#[derive(Debug, Clone, Copy)]
struct Applying {
    index: u64,
    /// The entry is the first of `proposals`, and operations of it remain.
    ours: bool,
}

/// What to do next while applying an entry; returned by
/// [`CommitQueue::next_op`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step<T> {
    /// Execute this read against the shard as it is now, answer it, and ask
    /// again.
    Read(T),
    /// Apply the next operation of the entry. With a ticket, the operation
    /// is one this replica queued, and its reply goes to the ticket; without
    /// one, nobody waits for the reply.
    Apply(Option<T>),
    /// Do not apply the next operation yet: a read queued before it still
    /// waits for its read index. Ask again after
    /// [`CommitQueue::read_confirmed`] or
    /// [`CommitQueue::leadership_lost`].
    Hold,
}

/// Why an operation left the queue without having been executed by it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rejection {
    /// A write that was never proposed. It did not take effect.
    NotProposed,
    /// A write whose log entry was replaced by another leader's before it
    /// was committed. It did not take effect.
    Overwritten,
    /// A read that could not be confirmed or executed before this replica
    /// stopped leading.
    ReadAbandoned,
    /// A write whose place in the log was covered by a snapshot, or whose
    /// entry was applied without it. It may have taken effect; this replica
    /// cannot tell and has no reply for it.
    Unknown,
}

/// An entry was reported as proposed with more operations than writes
/// waited for a place in the log; see [`CommitQueue::proposed`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unpaired {
    /// The operations of the entry.
    pub ops: usize,
    /// The writes that waited for a place.
    pub waiting: usize,
}

/// An error reply that tells the sender to try again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientError {
    /// `-TRYAGAIN`: the same request may succeed here shortly.
    TryAgain,
    /// `-READONLY`: the request belongs to another node, the leader.
    ReadOnly,
}

impl ClientError {
    /// The first word of the error reply, without the leading `-`.
    pub fn prefix(self) -> &'static str {
        match self {
            Self::TryAgain => "TRYAGAIN",
            Self::ReadOnly => "READONLY",
        }
    }
}

impl Rejection {
    /// `true` if the operation is known not to have taken effect, so that
    /// repeating it is safe.
    pub fn is_definite(self) -> bool {
        !matches!(self, Self::Unknown)
    }

    /// The error to answer the operation with, or `None` if no reply is
    /// truthful ([`Rejection::Unknown`]): the sender must be left without
    /// one, by closing its connection.
    ///
    /// `leader_known` says whether this replica knows another node to be the
    /// leader now. A write that was never proposed is then sent there; in
    /// every other case the sender is told to try again.
    pub fn client_error(self, leader_known: bool) -> Option<ClientError> {
        match self {
            Self::NotProposed if leader_known => Some(ClientError::ReadOnly),
            Self::NotProposed | Self::Overwritten | Self::ReadAbandoned => {
                Some(ClientError::TryAgain)
            }
            Self::Unknown => None,
        }
    }
}

impl<T> CommitQueue<T> {
    /// An empty queue for a shard that has applied its log up to `applied`.
    pub fn new(applied: u64) -> Self {
        Self {
            items: VecDeque::new(),
            proposals: VecDeque::new(),
            unproposed: 0,
            reads: 0,
            open_batch: 0,
            open_reads: 0,
            confirmed: VecDeque::new(),
            applied,
            entry: None,
            rejected: VecDeque::new(),
        }
    }

    /// The number of operations waiting.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// `true` if no operation is waiting.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// The number of writes that were proposed and whose place in the log is
    /// not decided yet.
    pub fn undecided(&self) -> usize {
        self.proposals.iter().map(|proposal| proposal.ops).sum()
    }

    /// The index of the last entry applied in full.
    pub fn applied(&self) -> u64 {
        self.applied
    }

    /// Queues a write. Its request goes into the next log entry the caller
    /// proposes; [`proposed`](Self::proposed) must follow before the caller
    /// lets anything else happen to the log.
    ///
    /// The caller keeps the request and the queue keeps the ticket, and
    /// the two are paired by their order alone. Whatever takes a write
    /// that has no place in the log out of the queue
    /// ([`leadership_lost`](Self::leadership_lost),
    /// [`abandon`](Self::abandon)) must therefore take its request out of
    /// the entry the caller is building as well.
    pub fn push_write(&mut self, ticket: T) {
        self.items.push_back(Item::Write(ticket));
        self.unproposed += 1;
    }

    /// Says that the next `ops` writes that have no place in the log yet
    /// were appended to it as the entry of `term` and `index`, in the order
    /// they were queued.
    ///
    /// An error if fewer writes than that wait for a place: the entry
    /// holds requests whose tickets are not in the queue any more, and the
    /// queue cannot tell which of its tickets belongs to which request of
    /// the entry. Nothing is changed then, and the queue must not be used
    /// to answer anybody.
    pub fn proposed(&mut self, term: u64, index: u64, ops: usize) -> Result<(), Unpaired> {
        if ops > self.unproposed {
            return Err(Unpaired {
                ops,
                waiting: self.unproposed,
            });
        }
        if ops == 0 {
            return Ok(());
        }
        self.unproposed -= ops;
        self.proposals.push_back(Proposal { term, index, ops });
        Ok(())
    }

    /// Queues a read. It joins the batch that the next
    /// [`seal_reads`](Self::seal_reads) closes.
    pub fn push_read(&mut self, ticket: T) {
        let batch = self.open_batch;
        self.items.push_back(Item::Read { ticket, batch });
        self.open_reads += 1;
        self.reads += 1;
    }

    /// Closes the batch of reads queued since the last call and returns its
    /// number, or `None` if there are none. The caller asks for one read
    /// index for the batch, now, and reports the answer with
    /// [`read_confirmed`](Self::read_confirmed). Batch numbers only grow.
    pub fn seal_reads(&mut self) -> Option<u64> {
        if self.open_reads == 0 {
            return None;
        }
        let batch = self.open_batch;
        self.open_batch += 1;
        self.open_reads = 0;
        Some(batch)
    }

    /// Says that the read index asked for `batch` is `index`: this replica
    /// was the leader when it asked, and its commit index was `index`.
    ///
    /// This confirms the earlier batches as well, since the replica led at
    /// a time after their reads arrived too. A number that is not that of a
    /// sealed batch is ignored.
    pub fn read_confirmed(&mut self, batch: u64, index: u64) {
        if batch >= self.open_batch || self.reads == 0 {
            return;
        }
        if self.confirmed.back().is_some_and(|last| last.0 >= batch) {
            return;
        }
        self.confirmed.push_back((batch, index));
    }

    /// The next read that may be executed now, if there is one. To be
    /// called until it returns `None` after a read index was confirmed and
    /// after entries were applied; [`next_op`](Self::next_op) covers the
    /// time while an entry is being applied.
    pub fn next_read(&mut self) -> Option<T> {
        let &Item::Read { batch, .. } = self.items.front()? else {
            return None;
        };
        if !self.read_ready(batch) {
            return None;
        }
        self.reads -= 1;
        if self.reads == 0 {
            self.confirmed.clear();
        }
        match self.items.pop_front() {
            Some(Item::Read { ticket, .. }) => Some(ticket),
            _ => None,
        }
    }

    /// `true` if a read of `batch` at the head of the queue may run.
    fn read_ready(&mut self, batch: u64) -> bool {
        // Reads leave in the order of their batches, so a confirmation of
        // a batch before this one is of no use any more.
        while self.confirmed.front().is_some_and(|first| first.0 < batch) {
            self.confirmed.pop_front();
        }
        let Some(&(_, index)) = self.confirmed.front() else {
            return false;
        };
        // The read index exists to make the read see everything that was
        // committed before it arrived. A read that stands before a write of
        // the entry being applied has that already: the entry was proposed
        // after the read arrived, so whatever was committed by then is
        // below it, and everything below it is applied. Comparing indexes
        // there could only make the two wait for each other.
        self.applied >= index || self.entry.is_some_and(|entry| entry.ours)
    }

    /// Announces that the entry of `term` and `index` is about to be
    /// applied. Every entry is announced, in log order, also the ones this
    /// replica did not propose and the ones without operations, and each is
    /// closed with [`end_entry`](Self::end_entry).
    ///
    /// Writes that this decides to have been overwritten are rejected.
    pub fn begin_entry(&mut self, term: u64, index: u64) {
        debug_assert!(self.entry.is_none(), "the previous entry was not ended");
        debug_assert!(index > self.applied, "entries are applied in log order");
        // Terms never decrease along a log. So once an entry of this term
        // is committed at this index, no entry of an earlier term can be
        // committed at or after it, and what this replica proposed in an
        // earlier term and has not seen applied is gone.
        self.reject_proposals(|proposal| {
            let stale = proposal.term < term
                || proposal.index < index
                || (proposal.index == index && proposal.term != term);
            stale.then_some(Rejection::Overwritten)
        });
        let ours = self
            .proposals
            .front()
            .is_some_and(|first| first.term == term && first.index == index);
        self.entry = Some(Applying { index, ours });
    }

    /// What to do about the next operation of the entry being applied. To
    /// be called once for every operation of the entry, and again for the
    /// same operation after a [`Step::Read`] or a [`Step::Hold`].
    pub fn next_op(&mut self) -> Step<T> {
        let Some(entry) = self.entry else {
            debug_assert!(false, "no entry is being applied");
            return Step::Apply(None);
        };
        if let Some(ticket) = self.next_read() {
            return Step::Read(ticket);
        }
        if !entry.ours {
            return Step::Apply(None);
        }
        // The first write of the queue is the next operation of this entry.
        match self.items.front() {
            Some(Item::Read { .. }) => return Step::Hold,
            Some(Item::Write(_)) => {}
            None => return Step::Apply(None),
        }
        if let Some(first) = self.proposals.front_mut() {
            first.ops -= 1;
            if first.ops == 0 {
                self.proposals.pop_front();
                self.entry = Some(Applying {
                    ours: false,
                    ..entry
                });
            }
        }
        match self.items.pop_front() {
            Some(Item::Write(ticket)) => Step::Apply(Some(ticket)),
            _ => Step::Apply(None),
        }
    }

    /// Says that the entry announced with [`begin_entry`](Self::begin_entry)
    /// is applied in full.
    pub fn end_entry(&mut self) {
        let Some(entry) = self.entry.take() else {
            debug_assert!(false, "no entry is being applied");
            return;
        };
        self.applied = entry.index;
        if entry.ours {
            // The entry held fewer operations than were proposed with it.
            // Whatever the rest were, they have no reply.
            debug_assert!(false, "an entry was applied with operations left");
            let index = entry.index;
            self.reject_proposals(|proposal| {
                (proposal.index == index).then_some(Rejection::Unknown)
            });
        }
    }

    /// Says that a snapshot of the shard at `term` and `index` replaced its
    /// contents. Not while an entry is being applied.
    ///
    /// A write proposed at or below `index` may or may not be part of the
    /// snapshot, and its reply is lost either way; it is rejected as
    /// [`Rejection::Unknown`]. A write proposed above it in an earlier
    /// term, or at `index` itself in another term, was overwritten.
    pub fn snapshot_installed(&mut self, term: u64, index: u64) {
        debug_assert!(self.entry.is_none(), "an entry is being applied");
        self.reject_proposals(|proposal| {
            if proposal.index == index && proposal.term != term {
                Some(Rejection::Overwritten)
            } else if proposal.index <= index {
                Some(Rejection::Unknown)
            } else if proposal.term < term {
                Some(Rejection::Overwritten)
            } else {
                None
            }
        });
        self.applied = self.applied.max(index);
    }

    /// Says that this replica stopped being the leader of the term it was
    /// proposing in, or that it cannot propose for another reason (a
    /// proposal was refused, leadership is being handed over). To be called
    /// also when the replica leads again at once, in a later term.
    ///
    /// Every read and every write that was not proposed is rejected. The
    /// writes that were proposed stay queued until their place in the log
    /// is decided.
    pub fn leadership_lost(&mut self) {
        let mut proposed = self.undecided();
        for item in std::mem::take(&mut self.items) {
            match item {
                Item::Write(ticket) if proposed > 0 => {
                    proposed -= 1;
                    self.items.push_back(Item::Write(ticket));
                }
                Item::Write(ticket) => {
                    self.rejected.push_back((ticket, Rejection::NotProposed));
                }
                Item::Read { ticket, .. } => {
                    self.rejected.push_back((ticket, Rejection::ReadAbandoned));
                }
            }
        }
        self.unproposed = 0;
        self.reads = 0;
        self.confirmed.clear();
        // The reads of the open batch are gone. Its number was never given
        // out, so no answer can be on its way for it.
        self.open_reads = 0;
    }

    /// Says that this replica applies nothing more: it has stopped, and
    /// the queue is not used after this. Every operation is rejected: the
    /// reads and the writes that were not proposed as by
    /// [`leadership_lost`](Self::leadership_lost), and the writes that
    /// were proposed as [`Rejection::Unknown`], because the other replicas
    /// may still commit them.
    pub fn abandon(&mut self) {
        self.leadership_lost();
        self.give_up_undecided();
    }

    /// Says that the writes that were proposed and whose place in the log
    /// is not decided will not be waited for any longer: this replica has
    /// not led with a majority behind it for too long to keep their senders
    /// waiting. Each is rejected as [`Rejection::Unknown`], because the
    /// other replicas may still commit it. The entries themselves are
    /// applied like any other when they turn out to be committed; nobody
    /// waits for their replies then.
    pub fn give_up_undecided(&mut self) {
        self.reject_proposals(|_| Some(Rejection::Unknown));
        if let Some(entry) = &mut self.entry {
            entry.ours = false;
        }
    }

    /// The next operation that was rejected, and why. To be called until it
    /// returns `None` after [`begin_entry`](Self::begin_entry),
    /// [`end_entry`](Self::end_entry),
    /// [`snapshot_installed`](Self::snapshot_installed),
    /// [`leadership_lost`](Self::leadership_lost) and
    /// [`abandon`](Self::abandon).
    pub fn pop_rejected(&mut self) -> Option<(T, Rejection)> {
        self.rejected.pop_front()
    }

    /// Rejects the writes of every proposal that `verdict` gives a reason
    /// for.
    fn reject_proposals(&mut self, verdict: impl Fn(&Proposal) -> Option<Rejection>) {
        if !self.proposals.iter().any(|p| verdict(p).is_some()) {
            return;
        }
        // The writes of `items` belong to the proposals in order, `ops` of
        // them to each; the ones after the last proposal are not proposed.
        let plan: Vec<(usize, Option<Rejection>)> =
            self.proposals.iter().map(|p| (p.ops, verdict(p))).collect();
        self.proposals.retain(|p| verdict(p).is_none());
        let mut plan = plan.into_iter();
        let mut current = (0, None);
        for item in std::mem::take(&mut self.items) {
            let Item::Write(ticket) = item else {
                self.items.push_back(item);
                continue;
            };
            while current.0 == 0 {
                current = plan.next().unwrap_or((usize::MAX, None));
            }
            current.0 -= 1;
            match current.1 {
                Some(rejection) => self.rejected.push_back((ticket, rejection)),
                None => self.items.push_back(Item::Write(ticket)),
            }
        }
    }
}

#[cfg(test)]
mod tests;
