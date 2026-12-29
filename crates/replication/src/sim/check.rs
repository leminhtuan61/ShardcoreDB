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
//!   gaps.
//!
//! [`Checker::converged`] is not a safety property but what a group must
//! reach once faults have stopped: one leader, and every replica with the
//! same log, all of it committed and applied, and the same state.
//!
//! The checks cost time in proportion to the length of the logs at every
//! step, which is fine for the short logs of a simulation.

use std::collections::BTreeMap;
use std::fmt;

use super::{EntryId, NodeId, Replica};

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
    /// Two replicas applied different entries at one index, or a replica
    /// applied entries out of order.
    StateMachineSafety,
    /// The group has not converged.
    NotConverged,
    /// The replies clients got are not those of a store that took one
    /// request at a time, each at some moment between its arrival and its
    /// reply; see [`history`](super::history).
    Linearizability,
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
            Kind::NotConverged => "not converged",
            Kind::Linearizability => "linearizability",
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
}

impl Checker {
    /// A checker for a group of `nodes` replicas that has seen nothing.
    pub fn new(nodes: usize) -> Self {
        Self {
            leaders: BTreeMap::new(),
            committed: BTreeMap::new(),
            applied: BTreeMap::new(),
            seen: vec![Seen::default(); nodes],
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
        self.at_rest(replicas, true)
    }

    /// Checks the same of the nodes that are up, which have to be a
    /// majority: for a group of which a node stays down because it will
    /// not start from what its disk holds.
    pub fn converged_up<R: Replica>(&self, replicas: &[Option<&R>]) -> Result<(), Violation> {
        self.at_rest(replicas, false)
    }

    fn at_rest<R: Replica>(&self, replicas: &[Option<&R>], all: bool) -> Result<(), Violation> {
        let fail = |detail: String| Err(Violation::new(Kind::NotConverged, detail));
        let mut up = Vec::with_capacity(replicas.len());
        for (node, replica) in replicas.iter().enumerate() {
            match replica {
                Some(replica) => up.push((node, *replica)),
                None if all => return fail(format!("node {node} is down")),
                None => {}
            }
        }
        if up.len() * 2 <= replicas.len() {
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
