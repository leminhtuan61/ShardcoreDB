//! The safety properties of a replicated log, checked from outside.
//!
//! A [`Checker`] is shown the replicas ([`Replica`]) after every step of a
//! simulation and remembers what it needs of what it saw: who led which
//! term, which entry was committed at which index and in which term, and
//! which entry was applied at which index. It reports the first
//! [`Violation`] of one of these:
//!
//! * **Election safety.** A term has at most one leader.
//! * **Log matching.** If two logs hold an entry with the same index and
//!   term, they are the same up to that index.
//! * **Commit safety.** An index that a replica knows as committed holds
//!   the same entry on every replica that knows it as committed, now and
//!   later; and a replica's commit index does not go back.
//! * **Leader completeness.** An entry committed in one term is in the
//!   log of the leader of every later term.
//! * **State machine safety.** No two replicas apply different entries at
//!   the same index, and a replica applies entries in index order without
//!   gaps: each once, and none again that a snapshot it went on from
//!   already holds. The state machines of two replicas are the same after
//!   the same index, whether they got there by applying entries or by
//!   loading a snapshot.
//! * **Entry times.** The times that entries carry do not go back along
//!   the log.
//!
//! [`Checker::converged`] is not a safety property but what a group must
//! reach once faults have stopped: one leader, and every replica with the
//! same log, all of it committed and applied, and the same state.
//!
//! The checks cost time in proportion to the length of the logs at every
//! step, which is fine for the short logs of a simulation.

use std::collections::BTreeMap;
use std::fmt;

use super::{EntryId, NodeId, Replica, StoreEvent};

/// Which property does not hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind {
    /// Two leaders in one term.
    ElectionSafety,
    /// Two logs agree on an entry and differ before it.
    LogMatching,
    /// Two replicas committed different entries at one index, a committed
    /// entry is gone from the log of the replica that committed it, or a
    /// commit index went back.
    CommitSafety,
    /// A leader does not hold an entry that was committed in an earlier
    /// term.
    LeaderCompleteness,
    /// Two replicas applied different entries at one index, a replica
    /// applied entries out of order or went back, or two state machines
    /// differ after the same index.
    StateMachineSafety,
    /// An entry carries an earlier time than an entry before it.
    EntryTime,
    /// The group has not converged.
    NotConverged,
    /// The replies clients got are not those of a store that took one
    /// request at a time, each at some moment between its arrival and its
    /// reply; see [`history`](super::history).
    Linearizability,
    /// The members of the groups are not what changes made one at a time,
    /// each begun in the group of shard 0, make them; see
    /// [`members`](super::members).
    Members,
    /// A node that lost its disk takes entries, under the id it had, from
    /// the leader of a term below one that it had already been in with a
    /// leader or a vote: it has forgotten that term, and that leader does
    /// not know.
    /// The protocol has nothing that tells either of them; see *A member
    /// that comes back without its log* in [`group`](crate::group) for
    /// when this can lose what was acknowledged.
    ForgottenTerm,
}

/// A property that does not hold, with what was found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Violation {
    /// The property.
    pub kind: Kind,
    /// What was found, for a person to read.
    pub detail: String,
}

impl Violation {
    pub(crate) fn new(kind: Kind, detail: String) -> Self {
        Self { kind, detail }
    }
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self.kind {
            Kind::ElectionSafety => "election safety",
            Kind::LogMatching => "log matching",
            Kind::CommitSafety => "commit safety",
            Kind::LeaderCompleteness => "leader completeness",
            Kind::StateMachineSafety => "state machine safety",
            Kind::EntryTime => "entry time",
            Kind::NotConverged => "not converged",
            Kind::Linearizability => "linearizability",
            Kind::Members => "members",
            Kind::ForgottenTerm => "forgotten term",
        };
        write!(f, "{name}: {}", self.detail)
    }
}

impl std::error::Error for Violation {}

/// An entry seen as committed.
#[derive(Clone, Copy, Debug)]
struct Committed {
    entry: EntryId,
    /// The term of the replica that was first seen with the entry
    /// committed. The entry was committed in that term or before.
    term: u64,
    node: NodeId,
}

/// What the checker remembers of one replica since it last started.
#[derive(Clone, Copy, Debug, Default)]
struct Seen {
    commit: u64,
    applied: Option<u64>,
}

/// Checks the safety properties of a replicated log over a run; see the
/// [module](self).
#[derive(Clone, Debug)]
pub struct Checker {
    leaders: BTreeMap<u64, NodeId>,
    committed: BTreeMap<u64, Committed>,
    applied: BTreeMap<u64, (EntryId, NodeId)>,
    seen: Vec<Seen>,
    /// The checksum of the state machine after an index, and the replica
    /// that first reported it.
    states: BTreeMap<u64, (u64, NodeId)>,
    /// The time of the entry at an index, for the entries that carry one.
    times: BTreeMap<u64, u64>,
    /// The index each replica's state machine is at since it started.
    store_at: Vec<Option<u64>>,
}

impl Checker {
    /// A checker for a group of `nodes` replicas that has seen nothing.
    pub fn new(nodes: usize) -> Self {
        Self {
            leaders: BTreeMap::new(),
            committed: BTreeMap::new(),
            applied: BTreeMap::new(),
            seen: vec![Seen::default(); nodes],
            states: BTreeMap::new(),
            times: BTreeMap::new(),
            store_at: vec![None; nodes],
        }
    }

    /// The highest index seen as committed by any replica; 0 if none.
    pub fn committed_index(&self) -> u64 {
        self.committed.keys().next_back().copied().unwrap_or(0)
    }

    /// The index of the entry `node` applied last since it started.
    pub fn applied_index(&self, node: NodeId) -> Option<u64> {
        self.seen[node].applied
    }

    /// Number of terms in which a leader was seen.
    pub fn terms_led(&self) -> usize {
        self.leaders.len()
    }

    /// Tells the checker that `node` went down or started again: it may
    /// come back with a lower commit index and apply its log from the
    /// start.
    pub fn restarted(&mut self, node: NodeId) {
        self.seen[node] = Seen::default();
        self.store_at[node] = None;
    }

    /// Tells the checker that the state machine of `node` holds the
    /// contents of a snapshot that ends at `index`: the next entry it
    /// applies is the one behind `index`.
    pub fn restored(&mut self, node: NodeId, index: u64) -> Result<(), Violation> {
        if let Some(last) = self.seen[node].applied
            && index < last
        {
            return Err(Violation::new(
                Kind::StateMachineSafety,
                format!(
                    "node {node} had applied index {last} and went back to a snapshot at {index}"
                ),
            ));
        }
        self.seen[node].applied = Some(index);
        Ok(())
    }

    /// Checks the entries that `node` reported as applied, without looking
    /// at the replicas: for the entries of a step that came before a
    /// snapshot.
    pub fn observe_applied(
        &mut self,
        node: NodeId,
        applied: &[(u64, EntryId)],
    ) -> Result<(), Violation> {
        self.state_machine_safety(node, applied)
    }

    /// Checks what `node` reported of its state machine: that it moves
    /// forward one entry at a time and never back, that it is the same as
    /// that of every other replica after the same index, and that the
    /// times of the entries do not go back along the log.
    pub fn observe_store(&mut self, node: NodeId, events: &[StoreEvent]) -> Result<(), Violation> {
        let fail = |detail: String| Err(Violation::new(Kind::StateMachineSafety, detail));
        for &event in events {
            let (index, state) = match event {
                StoreEvent::Applied { index, state, time } => {
                    if let Some(last) = self.store_at[node]
                        && index != last + 1
                    {
                        return fail(format!(
                            "the state machine of node {node} is at index {last} and applied \
                             index {index}"
                        ));
                    }
                    if let Some(time) = time {
                        self.entry_time(node, index, time)?;
                    }
                    (index, state)
                }
                StoreEvent::Restored { index, state } => {
                    if let Some(last) = self.store_at[node]
                        && index < last
                    {
                        return fail(format!(
                            "the state machine of node {node} was at index {last} and went \
                             back to a snapshot at {index}"
                        ));
                    }
                    (index, state)
                }
            };
            self.store_at[node] = Some(index);
            let (first, by) = *self.states.entry(index).or_insert((state, node));
            if first != state {
                return fail(format!(
                    "the state machine of node {node} after index {index} is not that of node \
                     {by} after the same index"
                ));
            }
        }
        Ok(())
    }

    fn entry_time(&mut self, node: NodeId, index: u64, time: u64) -> Result<(), Violation> {
        let known = *self.times.entry(index).or_insert(time);
        let before = self.times.range(..index).next_back();
        let after = self.times.range(index + 1..).next();
        let wrong = if known != time {
            Some((index, known))
        } else if let Some((&at, &earlier)) = before
            && earlier > time
        {
            Some((at, earlier))
        } else if let Some((&at, &later)) = after
            && later < time
        {
            Some((at, later))
        } else {
            None
        };
        match wrong {
            Some((at, other)) => Err(Violation::new(
                Kind::EntryTime,
                format!(
                    "node {node} applied index {index} with time {time}, and index {at} has \
                     time {other}"
                ),
            )),
            None => Ok(()),
        }
    }

    /// Checks the properties after `node` has taken a step in which it
    /// reported the entries `applied`. `replicas` holds every node of the
    /// group by its id, `None` for one that is down.
    pub fn observe<R: Replica>(
        &mut self,
        node: NodeId,
        applied: &[(u64, EntryId)],
        replicas: &[Option<&R>],
    ) -> Result<(), Violation> {
        let Some(replica) = replicas[node] else {
            return Ok(());
        };
        self.election_safety(node, replica)?;
        log_matching(node, replica, replicas)?;
        self.commit_safety(node, replica)?;
        self.leader_completeness(node, replica)?;
        self.state_machine_safety(node, applied)
    }

    fn election_safety<R: Replica>(&mut self, node: NodeId, replica: &R) -> Result<(), Violation> {
        let view = replica.view();
        if !view.leader {
            return Ok(());
        }
        let first = *self.leaders.entry(view.term).or_insert(node);
        if first != node {
            return Err(Violation::new(
                Kind::ElectionSafety,
                format!("node {node} and node {first} both led term {}", view.term),
            ));
        }
        Ok(())
    }

    fn commit_safety<R: Replica>(&mut self, node: NodeId, replica: &R) -> Result<(), Violation> {
        let view = replica.view();
        let seen = self.seen[node].commit;
        if view.commit < seen {
            return Err(Violation::new(
                Kind::CommitSafety,
                format!(
                    "the commit index of node {node} went back from {seen} to {}",
                    view.commit
                ),
            ));
        }
        for index in (seen + 1).max(view.first_index)..=view.commit {
            let Some(entry) = replica.entry(index) else {
                return Err(Violation::new(
                    Kind::CommitSafety,
                    format!("node {node} has committed index {index} and does not hold it"),
                ));
            };
            let first = self.committed.entry(index).or_insert(Committed {
                entry,
                term: view.term,
                node,
            });
            if first.entry != entry {
                return Err(Violation::new(
                    Kind::CommitSafety,
                    format!(
                        "node {node} committed {entry:?} at index {index}, where node {} \
                         committed {:?}",
                        first.node, first.entry
                    ),
                ));
            }
        }
        self.seen[node].commit = view.commit;
        Ok(())
    }

    fn leader_completeness<R: Replica>(&self, node: NodeId, replica: &R) -> Result<(), Violation> {
        let view = replica.view();
        if !view.leader {
            return Ok(());
        }
        for (&index, committed) in self.committed.range(view.first_index..) {
            if committed.term >= view.term {
                continue;
            }
            let held = replica.entry(index);
            if held != Some(committed.entry) {
                return Err(Violation::new(
                    Kind::LeaderCompleteness,
                    format!(
                        "node {node} leads term {} and holds {held:?} at index {index}, where \
                         node {} committed {:?} in term {}",
                        view.term, committed.node, committed.entry, committed.term
                    ),
                ));
            }
        }
        Ok(())
    }

    fn state_machine_safety(
        &mut self,
        node: NodeId,
        applied: &[(u64, EntryId)],
    ) -> Result<(), Violation> {
        for &(index, entry) in applied {
            if let Some(last) = self.seen[node].applied
                && index != last + 1
            {
                return Err(Violation::new(
                    Kind::StateMachineSafety,
                    format!("node {node} applied index {index} after index {last}"),
                ));
            }
            self.seen[node].applied = Some(index);
            let (first, by) = *self.applied.entry(index).or_insert((entry, node));
            if first != entry {
                return Err(Violation::new(
                    Kind::StateMachineSafety,
                    format!(
                        "node {node} applied {entry:?} at index {index}, where node {by} \
                         applied {first:?}"
                    ),
                ));
            }
            if let Some(committed) = self.committed.get(&index)
                && committed.entry != entry
            {
                return Err(Violation::new(
                    Kind::StateMachineSafety,
                    format!(
                        "node {node} applied {entry:?} at index {index}, where node {} \
                         committed {:?}",
                        committed.node, committed.entry
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Checks that the group has come to rest in agreement: every node is
    /// up, exactly one leads and no node is in a later term than the
    /// leader, all hold the same log, know all of it as committed and have
    /// applied all of it, and their state machines are the same.
    pub fn converged<R: Replica>(&self, replicas: &[Option<&R>]) -> Result<(), Violation> {
        self.at_rest(replicas, true, None)
    }

    /// Checks the same of the nodes that are up, which have to be a
    /// majority: for a group of which a node stays down because it will
    /// not start from what its disk holds.
    pub fn converged_up<R: Replica>(&self, replicas: &[Option<&R>]) -> Result<(), Violation> {
        self.at_rest(replicas, false, None)
    }

    /// Checks the same of the nodes `members`, every one of which has to
    /// be up, whatever the other nodes are: for a group whose members have
    /// changed. A node that was removed, or was never added, is no part
    /// of what has to agree.
    pub fn converged_among<R: Replica>(
        &self,
        replicas: &[Option<&R>],
        members: &[NodeId],
    ) -> Result<(), Violation> {
        self.at_rest(replicas, true, Some(members))
    }

    fn at_rest<R: Replica>(
        &self,
        replicas: &[Option<&R>],
        all: bool,
        only: Option<&[NodeId]>,
    ) -> Result<(), Violation> {
        let fail = |detail: String| Err(Violation::new(Kind::NotConverged, detail));
        let mut up = Vec::with_capacity(replicas.len());
        let counted = |node: NodeId| only.is_none_or(|only| only.contains(&node));
        for (node, replica) in replicas.iter().enumerate() {
            match replica {
                Some(replica) if counted(node) => up.push((node, *replica)),
                None if all && counted(node) => return fail(format!("node {node} is down")),
                _ => {}
            }
        }
        if only.is_none() && up.len() * 2 <= replicas.len() {
            return fail(format!(
                "{} of {} nodes are up, which is not a majority",
                up.len(),
                replicas.len()
            ));
        }
        let leaders: Vec<NodeId> = up
            .iter()
            .filter(|(_, replica)| replica.view().leader)
            .map(|&(node, _)| node)
            .collect();
        let &[leader] = leaders.as_slice() else {
            return fail(format!("the leaders are {leaders:?}"));
        };
        let Some(reference) = replicas[leader] else {
            return fail(format!("leader {leader} is down"));
        };
        let view = reference.view();
        let digest = reference.state_digest();
        if view.commit != view.last_index {
            return fail(format!(
                "leader {leader} has committed {} of {} entries",
                view.commit, view.last_index
            ));
        }
        for &(node, replica) in &up {
            let other = replica.view();
            if other.term > view.term {
                return fail(format!(
                    "node {node} is in term {}, leader {leader} in term {}",
                    other.term, view.term
                ));
            }
            if (other.last_index, other.commit) != (view.last_index, view.commit) {
                return fail(format!(
                    "node {node} holds {} entries and has committed {}, leader {leader} \
                     holds {} and has committed {}",
                    other.last_index, other.commit, view.last_index, view.commit
                ));
            }
            let first = other.first_index.max(view.first_index);
            if let Some(index) = (first..=view.last_index)
                .find(|&index| replica.entry(index) != reference.entry(index))
            {
                return fail(format!(
                    "node {node} and leader {leader} differ at index {index}"
                ));
            }
            let applied = self.seen[node].applied.unwrap_or(0);
            if applied < view.commit && view.commit >= other.first_index {
                return fail(format!(
                    "node {node} has applied {applied} of {} committed entries",
                    view.commit
                ));
            }
            if replica.state_digest() != digest {
                return fail(format!(
                    "the state machines of node {node} and leader {leader} differ"
                ));
            }
        }
        Ok(())
    }
}

/// Compares the log of `node` with the log of every other replica.
fn log_matching<R: Replica>(
    node: NodeId,
    replica: &R,
    replicas: &[Option<&R>],
) -> Result<(), Violation> {
    let view = replica.view();
    for (other, peer) in replicas.iter().enumerate() {
        let Some(peer) = peer else { continue };
        if other == node {
            continue;
        }
        let theirs = peer.view();
        let first = view.first_index.max(theirs.first_index);
        let last = view.last_index.min(theirs.last_index);
        // The last index at which the two agree on the term; everything
        // before it has to be the same.
        let mut agreed = None;
        for index in (first..=last).rev() {
            let (Some(mine), Some(their)) = (replica.entry(index), peer.entry(index)) else {
                continue;
            };
            match agreed {
                None if mine.term == their.term => {
                    agreed = Some(index);
                    if mine != their {
                        return Err(differ(node, other, index, index, mine, their));
                    }
                }
                None => {}
                Some(agreed) if mine != their => {
                    return Err(differ(node, other, agreed, index, mine, their));
                }
                Some(_) => {}
            }
        }
    }
    Ok(())
}

fn differ(
    node: NodeId,
    other: NodeId,
    agreed: u64,
    index: u64,
    mine: EntryId,
    their: EntryId,
) -> Violation {
    Violation::new(
        Kind::LogMatching,
        format!(
            "node {node} and node {other} hold an entry of the same term at index {agreed}, \
             but at index {index} node {node} holds {mine:?} and node {other} holds {their:?}"
        ),
    )
}
