//! Votes, and the disks they have to be on.
//!
//! A member votes once in a term. What makes that hold across a power
//! loss is that a vote is on the disk before the member says anything on
//! the strength of it. [`Votes`] looks at every vote a node says it has
//! cast, at the moment it says so: the part of its log that a power loss
//! would leave has to hold it, and the node must not have said otherwise
//! in the same term, in this life or an earlier one.

use std::collections::BTreeMap;

use super::*;
use crate::wal::{Identity, Replay, ReplayError};

/// The term and the vote that a log ends with whose segments hold these
/// bytes, oldest first, if they hold any: read as a start reads them, up
/// to the first record that does not read.
pub(super) fn voted_in(identity: Identity, segments: &[&[u8]]) -> Option<(u64, u64)> {
    let mut replay = Replay::new(identity);
    for bytes in segments {
        match replay.segment(bytes) {
            Ok(_) => {}
            // Segments before this one are gone: it begins with all that
            // the log needs.
            Err(ReplayError::Sequence { expected, found }) if found > expected => {
                replay = Replay::new(identity);
                if replay.segment(bytes).is_err() {
                    break;
                }
            }
            Err(_) => break,
        }
    }
    let state = replay.state().hard_state()?;
    Some((state.term, state.vote))
}

pub(super) fn identity(node: NodeId, shard: u32, shards: u32) -> Identity {
    Identity {
        cluster: 1,
        node: node as u64 + 1,
        shard,
        shards,
    }
}

pub(super) struct Votes {
    shards: u32,
    /// By node, shard and term: the member voted for.
    cast: BTreeMap<(NodeId, u32, u64), u64>,
    /// Per node: how often it had started when it was last looked at, and
    /// how many of its votes were seen.
    seen: Vec<(u64, usize)>,
}

impl Votes {
    pub(super) fn new(nodes: usize, shards: u32) -> Self {
        Self {
            shards,
            cast: BTreeMap::new(),
            seen: vec![(0, 0); nodes],
        }
    }

    /// Number of votes seen.
    pub(super) fn len(&self) -> usize {
        self.cast.len()
    }

    pub(super) fn observe(&mut self, world: &World<ShardNode>) -> Result<(), Violation> {
        let fail = |detail: String| Err(Violation::new(Kind::ElectionSafety, detail));
        for node in 0..world.nodes() {
            let Some(up) = world.node(node) else {
                continue;
            };
            let starts = world.starts(node);
            if self.seen[node].0 != starts {
                self.seen[node] = (starts, 0);
            }
            let votes = up.votes();
            for &(shard, term, voted_for) in &votes[self.seen[node].1..] {
                let first = *self.cast.entry((node, shard, term)).or_insert(voted_for);
                if first != voted_for {
                    return fail(format!(
                        "node {node} voted for member {first} and for member {voted_for} in \
                         term {term} of shard {shard}"
                    ));
                }
                // A later term on the disk is as good: the vote is not
                // taken back by a restart, the node then has none to
                // give in this term.
                let disk = world.disk(node);
                let identity = identity(node, shard, self.shards);
                let segments: Vec<&[u8]> = disk
                    .files()
                    .filter(|name| numbered(name, "wal", shard).is_some())
                    .filter_map(|name| disk.durable(name))
                    .collect();
                let kept = voted_in(identity, &segments).is_some_and(|(on_disk, vote)| {
                    on_disk > term || (on_disk == term && vote == voted_for)
                });
                if !kept {
                    return fail(format!(
                        "node {node} said that it votes for member {voted_for} in term {term} \
                         of shard {shard}, and a power loss would take the vote"
                    ));
                }
            }
            self.seen[node].1 = votes.len();
        }
        Ok(())
    }
}
