//! The safety properties of every log of a node with several.
//!
//! A [`World`] checks one log per node at every step: the one the node
//! shows as a [`Replica`]. A node with several shards has a log for each,
//! replicated by a group of its own, and a fault in a shard that the node
//! does not show goes unseen by those checks.
//!
//! [`ShardCheckers`] holds a [`Checker`] for every shard and is shown the
//! whole world after every step ([`ShardCheckers::watch`]). It needs no
//! report from the nodes: which entries a member applied follows from how
//! far its state machine has come ([`Sharded::shard_applied`]) and from
//! its log. A member whose term, log and applied index are what they were
//! when it was last looked at is not looked at again, so that the cost of
//! a step stays that of the members the step changed.
//!
//! ```
//! # use shardcoredb_replication::sim::every_shard::ShardCheckers;
//! # use shardcoredb_replication::sim::shards::{ShardNode, ShardNodeConfig};
//! # use shardcoredb_replication::sim::{Config, World};
//! let node = ShardNodeConfig { shards: 2, ..ShardNodeConfig::default() };
//! let mut world: World<ShardNode> = World::new(7, Config::new(3, node));
//! let shards = ShardCheckers::watch(&mut world, 2);
//! // A violation in either shard ends the run.
//! world.run_for(5_000_000).unwrap();
//! world.settle(5_000_000).unwrap();
//! shards.borrow().converged(&world).unwrap();
//! assert!(shards.borrow().checker(1).terms_led() >= 1);
//! ```

use std::cell::RefCell;
use std::rc::Rc;

use super::check::{Checker, Kind, Violation};
use super::shards::ShardNode;
use super::world::World;
use super::{EntryId, Micros, Node, NodeId, Replica, View};

/// A node with a replicated log, and a state machine, for each of several
/// shards.
pub trait Sharded {
    /// Where the node's member of the group of `shard` stands; see
    /// [`Replica::view`].
    fn shard_view(&self, shard: u32) -> View;

    /// The entry at `index` of the log of `shard`; see [`Replica::entry`].
    fn shard_entry(&self, shard: u32, index: u64) -> Option<EntryId>;

    /// A checksum of the state machine of `shard`; see
    /// [`Replica::state_digest`].
    fn shard_digest(&self, shard: u32) -> u64;

    /// The index of the last entry the state machine of `shard` has
    /// applied since the node started; 0 if none.
    fn shard_applied(&self, shard: u32) -> u64;
}

impl Sharded for ShardNode {
    fn shard_view(&self, shard: u32) -> View {
        let group = self.group_of(shard);
        View {
            term: group.term(),
            leader: group.role() == crate::group::Role::Leader,
            first_index: group.log().first_index(),
            last_index: group.log().last_index(),
            commit: group.commit_index(),
        }
    }

    fn shard_entry(&self, shard: u32, index: u64) -> Option<EntryId> {
        let entry = self.group_of(shard).log().entry(index)?;
        Some(EntryId::of(entry.term, &entry.data))
    }

    fn shard_digest(&self, shard: u32) -> u64 {
        self.digest_of(shard)
    }

    fn shard_applied(&self, shard: u32) -> u64 {
        // A store that was dropped for a snapshot that arrives has not
        // gone back: the shard goes on from where it was, or from the
        // snapshot.
        self.applied_of(shard).max(self.store_of(shard).applied())
    }
}

/// One shard of a node, as a replica.
struct Member<'a, N> {
    node: &'a N,
    shard: u32,
}

impl<N: Sharded> Replica for Member<'_, N> {
    fn view(&self) -> View {
        self.node.shard_view(self.shard)
    }

    fn entry(&self, index: u64) -> Option<EntryId> {
        self.node.shard_entry(self.shard, index)
    }

    fn state_digest(&self) -> u64 {
        self.node.shard_digest(self.shard)
    }
}

/// What was seen of a member when it was last checked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Mark {
    view: View,
    last: Option<EntryId>,
    applied: u64,
}

struct Shard {
    checker: Checker,
    /// Per node; `None` for a member that has to be checked whatever it
    /// shows.
    marks: Vec<Option<Mark>>,
}

/// A [`Checker`] for every shard of the nodes of a group; see the
/// [module](self).
pub struct ShardCheckers {
    shards: Vec<Shard>,
    /// Per node, [`World::starts`] when it was last looked at.
    starts: Vec<u64>,
}

impl ShardCheckers {
    /// Checkers for `nodes` nodes of `shards` shards each that have seen
    /// nothing.
    pub fn new(nodes: usize, shards: u32) -> Self {
        Self {
            shards: (0..shards)
                .map(|_| Shard {
                    checker: Checker::new(nodes),
                    marks: vec![None; nodes],
                })
                .collect(),
            starts: vec![0; nodes],
        }
    }

    /// Makes checkers for the nodes of `world`, each with `shards` shards,
    /// and has the world show itself to them after every step
    /// ([`World::watch`]). The checkers are returned to be looked at when
    /// the run is over.
    pub fn watch<N: Node + Sharded>(world: &mut World<N>, shards: u32) -> Rc<RefCell<Self>> {
        let checkers = Rc::new(RefCell::new(Self::new(world.nodes(), shards)));
        let watching = Rc::clone(&checkers);
        world.watch(move |world| watching.borrow_mut().observe(world));
        checkers
    }

    /// The checker of a shard.
    pub fn checker(&self, shard: u32) -> &Checker {
        &self.shards[shard as usize].checker
    }

    /// Checks every shard of the nodes of `world`.
    pub fn observe<N: Node + Sharded>(&mut self, world: &World<N>) -> Result<(), Violation> {
        let nodes: Vec<Option<&N>> = (0..world.nodes()).map(|node| world.node(node)).collect();
        let starts: Vec<u64> = (0..world.nodes()).map(|node| world.starts(node)).collect();
        self.observe_nodes(&nodes, &starts)
    }

    /// Checks every shard of `nodes`, which holds every node by its id,
    /// `None` for one that is down. `starts` counts for every node how
    /// often it was started or taken down.
    pub fn observe_nodes<N: Sharded>(
        &mut self,
        nodes: &[Option<&N>],
        starts: &[u64],
    ) -> Result<(), Violation> {
        for (node, &count) in starts.iter().enumerate() {
            if self.starts[node] != count {
                self.starts[node] = count;
                for shard in &mut self.shards {
                    shard.checker.restarted(node);
                    shard.marks[node] = None;
                }
            }
        }
        for (number, shard) in self.shards.iter_mut().enumerate() {
            let number = number as u32;
            let members: Vec<Option<Member<'_, N>>> = nodes
                .iter()
                .map(|node| {
                    node.map(|node| Member {
                        node,
                        shard: number,
                    })
                })
                .collect();
            let replicas: Vec<Option<&Member<'_, N>>> =
                members.iter().map(Option::as_ref).collect();
            for (node, member) in replicas.iter().enumerate() {
                let Some(member) = member else { continue };
                shard
                    .observe(node, *member, &replicas)
                    .map_err(|violation| in_shard(number, violation))?;
            }
        }
        Ok(())
    }

    /// Gives the shards up to `span` more to come to rest and checks that
    /// every one of them has ([`converged`](Self::converged)). For the end
    /// of a run, after [`World::settle`], which waits for the logs that
    /// the nodes show and for no other.
    pub fn come_to_rest<N: Node + Sharded>(
        checkers: &Rc<RefCell<Self>>,
        world: &mut World<N>,
        span: Micros,
    ) -> Result<(), Violation> {
        Self::rest(checkers, world, span, true)
    }

    /// The same for the nodes that are up, which have to be a majority
    /// ([`Checker::converged_up`]): after [`World::quiesce`].
    pub fn come_to_rest_up<N: Node + Sharded>(
        checkers: &Rc<RefCell<Self>>,
        world: &mut World<N>,
        span: Micros,
    ) -> Result<(), Violation> {
        Self::rest(checkers, world, span, false)
    }

    fn rest<N: Node + Sharded>(
        checkers: &Rc<RefCell<Self>>,
        world: &mut World<N>,
        span: Micros,
        all: bool,
    ) -> Result<(), Violation> {
        let mut left = span;
        loop {
            // Not borrowed while the world runs: it shows itself to the
            // checkers at every step.
            let rest = checkers.borrow().at_rest(world, all);
            if rest.is_ok() || left == 0 {
                return rest;
            }
            let step = left.min(100_000);
            world.run_for(step)?;
            left -= step;
        }
    }

    /// Checks that every shard has come to rest in agreement; see
    /// [`Checker::converged`].
    pub fn converged<N: Node + Sharded>(&self, world: &World<N>) -> Result<(), Violation> {
        self.at_rest(world, true)
    }

    /// Checks that every shard has come to rest in agreement among the
    /// nodes `members`; see [`Checker::converged_among`].
    pub fn converged_among<N: Node + Sharded>(
        &self,
        world: &World<N>,
        members: &[NodeId],
    ) -> Result<(), Violation> {
        self.rest_of(world, true, Some(members))
    }

    fn at_rest<N: Node + Sharded>(&self, world: &World<N>, all: bool) -> Result<(), Violation> {
        self.rest_of(world, all, None)
    }

    fn rest_of<N: Node + Sharded>(
        &self,
        world: &World<N>,
        all: bool,
        only: Option<&[NodeId]>,
    ) -> Result<(), Violation> {
        let nodes: Vec<Option<&N>> = (0..world.nodes()).map(|node| world.node(node)).collect();
        for (number, shard) in self.shards.iter().enumerate() {
            let number = number as u32;
            let members: Vec<Option<Member<'_, N>>> = nodes
                .iter()
                .map(|node| {
                    node.map(|node| Member {
                        node,
                        shard: number,
                    })
                })
                .collect();
            let replicas: Vec<Option<&Member<'_, N>>> =
                members.iter().map(Option::as_ref).collect();
            let rest = match only {
                Some(members) => shard.checker.converged_among(&replicas, members),
                None if all => shard.checker.converged(&replicas),
                None => shard.checker.converged_up(&replicas),
            };
            rest.map_err(|violation| in_shard(number, violation))?;
        }
        Ok(())
    }
}

impl Shard {
    fn observe<R: Replica + AppliedIndex>(
        &mut self,
        node: NodeId,
        member: &R,
        replicas: &[Option<&R>],
    ) -> Result<(), Violation> {
        let view = member.view();
        let mark = Mark {
            view,
            last: member.entry(view.last_index),
            applied: member.applied_index(),
        };
        if self.marks[node] == Some(mark) {
            return Ok(());
        }
        // The entries the state machine has taken since: those of the log
        // behind the last one the checker was told of.
        let before = self.marks[node].map_or(0, |mark| mark.applied);
        let fail = |detail| Err(Violation::new(Kind::StateMachineSafety, detail));
        if mark.applied < before {
            return fail(format!(
                "node {node} had applied index {before} and has now applied index {}",
                mark.applied
            ));
        }
        // What the log does not hold any more of them is under a snapshot
        // that the state machine holds.
        if view.first_index > before + 1 && mark.applied + 1 >= view.first_index {
            self.checker.restored(node, view.first_index - 1)?;
        }
        let mut applied = Vec::new();
        for index in (before + 1).max(view.first_index)..=mark.applied {
            match member.entry(index) {
                Some(entry) => applied.push((index, entry)),
                None => {
                    return fail(format!(
                        "node {node} has applied index {index} and does not hold it"
                    ));
                }
            }
        }
        self.checker.observe(node, &applied, replicas)?;
        self.marks[node] = Some(mark);
        Ok(())
    }
}

/// How far the state machine of a replica has come.
trait AppliedIndex {
    fn applied_index(&self) -> u64;
}

impl<N: Sharded> AppliedIndex for Member<'_, N> {
    fn applied_index(&self) -> u64 {
        self.node.shard_applied(self.shard)
    }
}

fn in_shard(shard: u32, violation: Violation) -> Violation {
    Violation::new(
        violation.kind,
        format!("shard {shard}: {}", violation.detail),
    )
}

#[cfg(test)]
mod tests;
