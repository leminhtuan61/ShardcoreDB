//! Changes of the members of the groups of a simulation: the checks of
//! what the members are, and an operator that changes them.
//!
//! The nodes of a cluster have a group per shard, and a change of the
//! members of the cluster is one change in every group, begun in the group
//! of shard 0 and followed by the others (see [`crate::shard`]). The
//! checks of a [`Checker`](super::Checker) hold for a group whoever its
//! members are. [`MemberChecks`] adds what has to hold for the members
//! themselves, after every step of a [`World`]:
//!
//! * **One table per epoch.** Two members of a group that have applied as
//!   many changes have the same [`MemberTable`].
//! * **One change at a time.** Two tables of a group that are one epoch
//!   apart differ by one step: a node added as a learner, a learner
//!   promoted, or a member removed.
//! * **An id is used once.** A node is only added under an id above every
//!   id its group has held, so an id that has left a table is in no later
//!   one; and an id has one address, in every table of every group.
//! * **Shard 0 goes first, by one change.** The tables of every other
//!   group are those of the group of shard 0 at the same epoch, and no
//!   group has made a change that shard 0 has not, or is more than one
//!   change behind it.
//! * **A leader votes.** A member that leads is a voter by the members it
//!   has applied, and when it is first seen to lead a term it has applied
//!   every change of its group but the last, at most: a member that was
//!   elected with older members could have been elected by nodes of which
//!   no majority of today's knows.
//! * **A lost disk is a lost log.** A node whose disk was emptied
//!   ([`World::wipe`]) does not lead a shard in which it held entries,
//!   under the id it had, until that shard has caught up again
//!   ([`ShardNode::caught_up_in`]), and no leader counts an entry as held
//!   by that id that no node under the id was seen to hold. When every
//!   shard has caught up it is a member like the others. (In a shard in
//!   which it held nothing it has lost nothing, and is what a node is
//!   that starts for the first time.)
//! * **A term is not forgotten.** A node that lost its disk and is back
//!   under its id takes no entries from the leader of a term below one in
//!   which it had a leader or had voted. This is reported under a kind of its
//!   own ([`Kind::ForgottenTerm`]): it is the one way that is left for a
//!   node which comes back empty to help lose what was acknowledged, and
//!   nothing in the protocol closes it.
//!
//! [`MemberChecks::at_rest`] is what a cluster must reach once the faults
//! and the changes have stopped: every member is up, every shard of every
//! member has the members of shard 0, every node that is up and not a
//! member has no members at all (it was never added), and one node leads
//! every shard.
//!
//! The [`Operator`] does what the operator of a cluster does, at times and
//! in an order drawn from a seed: it adds a node in reserve as a learner
//! and starts it, promotes the learner, removes a voter, the learner or
//! the node that leads, and loses a disk, after which the node is removed
//! under its id and the machine comes back under a new one, or under the
//! old one, to be refused. With [`Duties::at_once`] the machine is started
//! under its id right after it lost the disk, as one of the nodes the
//! cluster began with or as one that joins, while its id is a member. A
//! node that was removed and still runs,
//! because one of its shards was never told, it stops once every member
//! that stays has the removal in every shard ([`Operator::retire`]): from
//! then on no group needs the node. It sends a command twice, sends it to
//! a node that does not lead, and asks for changes that must be refused. It never
//! asks for a change after which the nodes that still have their disks
//! are no majority of the voters: that cluster would be lost, and no
//! protocol brings it back. Neither does it ask for one after which the
//! voters that vote are no majority: a node that joined, or came back
//! empty, and has not caught up since gives no vote, so such a cluster elects nobody once
//! it is without a leader, and a server refuses a removal that leaves too
//! few voters that hold the log.

use std::collections::{BTreeMap, BTreeSet};

use crate::group::{Group, Role};
use crate::members::{Member, MemberChange, MemberError, MemberRole, MemberTable, Standing};
use crate::shard::ChangeError;

use super::check::{Kind, Violation};
use super::shards::{Asked, ShardNode, address};
use super::world::World;
use super::{Micros, NodeId, Rng};

fn fail<T>(detail: String) -> Result<T, Violation> {
    Err(Violation::new(Kind::Members, detail))
}

/// Why `after` is not `before` with one change made to it; `None` if it
/// is. Written out here, without the rules of [`MemberTable::change`], so
/// that the check does not share a mistake with what it checks.
fn not_one_step(before: &MemberTable, after: &MemberTable) -> Option<String> {
    let old = |id: u64| before.get(id);
    let added: Vec<&Member> = after
        .members()
        .iter()
        .filter(|member| old(member.id).is_none())
        .collect();
    let removed: Vec<&Member> = before
        .members()
        .iter()
        .filter(|member| after.get(member.id).is_none())
        .collect();
    let changed: Vec<(&Member, &Member)> = after
        .members()
        .iter()
        .filter_map(|member| Some((old(member.id)?, member)))
        .filter(|(was, is)| was != is)
        .collect();
    match (added.as_slice(), removed.as_slice(), changed.as_slice()) {
        ([member], [], []) => {
            if member.role != MemberRole::Learner {
                return Some(format!("node {} was added as a voter", member.id));
            }
            if member.id <= before.highest_id() {
                return Some(format!(
                    "node {} was added, and the highest id before was {}: the id was used",
                    member.id,
                    before.highest_id()
                ));
            }
            (after.highest_id() != member.id).then(|| {
                format!(
                    "node {} was added and the highest id is {}",
                    member.id,
                    after.highest_id()
                )
            })
        }
        ([], [_], []) => (after.highest_id() != before.highest_id())
            .then(|| "the highest id changed with a removal".to_owned()),
        ([], [], [(was, is)]) => {
            let promoted = was.role == MemberRole::Learner
                && is.role == MemberRole::Voter
                && was.address == is.address;
            if !promoted {
                return Some(format!("node {} changed, and was not promoted", is.id));
            }
            (after.highest_id() != before.highest_id())
                .then(|| "the highest id changed with a promotion".to_owned())
        }
        _ => Some(format!(
            "{} members were added, {} removed and {} changed",
            added.len(),
            removed.len(),
            changed.len()
        )),
    }
}

/// What [`MemberChecks`] saw of a run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MembersSeen {
    /// The epoch of the latest members of shard 0.
    pub epoch: u64,
    /// Terms in which a member was seen to lead that had not applied the
    /// last change of its group when it was first seen.
    pub led_behind: u64,
    /// Times a node was seen with fewer entries after it went down than
    /// before, among them a change of the members.
    pub changes_cut: u64,
    /// Members that found out from the members of another node that their
    /// node was removed, and not from an entry they applied.
    pub told_removed: u64,
    /// Nodes that lost their disk, came back under their id and caught up
    /// in every shard.
    pub caught_up_again: u64,
}

/// What was last seen of one member.
#[derive(Clone, Debug, Default)]
struct Mark {
    table: Option<MemberTable>,
    /// The index of the last entry of its log, and the indexes of the
    /// changes of the members in the part of the log that is not known to
    /// be committed.
    last_index: u64,
    open_changes: Vec<u64>,
    /// It was told that its node was removed.
    told: bool,
}

/// The checks of the members of the groups of a run; see the
/// [module](self).
#[derive(Debug)]
pub struct MemberChecks {
    /// Per shard: the members by epoch, as some member applied them.
    tables: Vec<BTreeMap<u64, MemberTable>>,
    /// The address every id was first seen with.
    addresses: BTreeMap<u64, String>,
    /// Per shard: the node that was seen to lead a term.
    led: Vec<BTreeMap<u64, NodeId>>,
    /// Per shard and id: the last entry the log of the node with that id
    /// was seen to hold while the node had its disk.
    held: Vec<BTreeMap<u64, u64>>,
    /// The ids of the nodes whose disks were emptied, and that have not
    /// caught up since.
    lost: BTreeSet<u64>,
    /// Per shard and id: the last entry the node held when its disk was
    /// last emptied, until the shard has caught up under the id.
    lost_with: Vec<BTreeMap<u64, u64>>,
    /// Per node and shard: the highest term in which the node was seen
    /// with a leader or a vote, and the one it was seen in before it lost
    /// its disk, until it is seen in one that is not below.
    terms: Vec<Vec<u64>>,
    forgot: Vec<Vec<u64>>,
    /// Per node: how often its disk was emptied, and how often it was
    /// started or taken down, when it was last looked at.
    wipes: Vec<u64>,
    starts: Vec<u64>,
    /// Per node and shard.
    marks: Vec<Vec<Mark>>,
    seen: MembersSeen,
}

impl MemberChecks {
    /// Checks for `nodes` nodes of `shards` shards each that have seen
    /// nothing.
    pub fn new(nodes: usize, shards: u32) -> Self {
        let shards = shards as usize;
        Self {
            tables: vec![BTreeMap::new(); shards],
            addresses: BTreeMap::new(),
            led: vec![BTreeMap::new(); shards],
            held: vec![BTreeMap::new(); shards],
            lost: BTreeSet::new(),
            lost_with: vec![BTreeMap::new(); shards],
            terms: vec![vec![0; shards]; nodes],
            forgot: vec![vec![0; shards]; nodes],
            wipes: vec![0; nodes],
            starts: vec![0; nodes],
            marks: vec![vec![Mark::default(); shards]; nodes],
            seen: MembersSeen::default(),
        }
    }

    /// What the checks saw so far.
    pub fn seen(&self) -> MembersSeen {
        MembersSeen {
            epoch: self.epoch(),
            ..self.seen
        }
    }

    /// The members of shard 0 after the latest change that a member of
    /// its group was seen to have applied; `None` before any were seen.
    pub fn members(&self) -> Option<&MemberTable> {
        self.tables[0].values().next_back()
    }

    /// The epoch of [`members`](Self::members); 0 before any were seen.
    pub fn epoch(&self) -> u64 {
        self.members().map_or(0, MemberTable::epoch)
    }

    /// The ids of the nodes whose disks were emptied.
    pub fn lost(&self) -> &BTreeSet<u64> {
        &self.lost
    }

    /// Tells the checks that the node with this id has lost its disk.
    pub fn lose(&mut self, id: u64) {
        self.lost.insert(id);
        for (with, held) in self.lost_with.iter_mut().zip(&self.held) {
            with.insert(id, held.get(&id).copied().unwrap_or(0));
        }
    }

    /// Tells the checks that the log of the node with this id, in the
    /// group of `shard`, ends with the entry `last`.
    pub fn holds(&mut self, shard: u32, id: u64, last: u64) {
        let held = self.held[shard as usize].entry(id).or_default();
        *held = last.max(*held);
    }

    /// Checks the members that a member of the group of `shard` has
    /// applied. An empty table, that of a node that joins and was told
    /// nothing, says nothing.
    pub fn table_seen(&mut self, shard: u32, table: &MemberTable) -> Result<(), Violation> {
        if table.is_empty() {
            return Ok(());
        }
        let epoch = table.epoch();
        let known = &mut self.tables[shard as usize];
        if let Some(first) = known.get(&epoch) {
            if first != table {
                return fail(format!(
                    "shard {shard}: the members after {epoch} changes are ({table}) on one \
                     member and ({first}) on another"
                ));
            }
            return Ok(());
        }

        // The table by itself.
        let highest = table.members().iter().map(|member| member.id).max();
        if highest.is_some_and(|highest| highest > table.highest_id()) {
            return fail(format!(
                "shard {shard}: ({table}) holds an id above its highest id"
            ));
        }
        for member in table.members() {
            let twice = |other: &&Member| {
                other.id != member.id
                    && !member.address.is_empty()
                    && other.address == member.address
            };
            if let Some(other) = table.members().iter().find(twice) {
                return fail(format!(
                    "shard {shard}: nodes {} and {} have the address {} in ({table})",
                    member.id, other.id, member.address
                ));
            }
            let first = self
                .addresses
                .entry(member.id)
                .or_insert_with(|| member.address.clone());
            if *first != member.address {
                return fail(format!(
                    "shard {shard}: node {} has the address {} in ({table}) and had {first}",
                    member.id, member.address
                ));
            }
        }

        // The table among those of its group: one step from its
        // neighbours, and no id that was used.
        let before = known.range(..epoch).next_back();
        let after = known.range(epoch + 1..).next();
        for (earlier, later) in [
            (before.map(|(_, earlier)| earlier), Some(table)),
            (Some(table), after.map(|(_, later)| later)),
        ] {
            let (Some(earlier), Some(later)) = (earlier, later) else {
                continue;
            };
            if earlier.epoch() + 1 == later.epoch() {
                if let Some(why) = not_one_step(earlier, later) {
                    return fail(format!(
                        "shard {shard}: from ({earlier}) to ({later}) is not one change: {why}"
                    ));
                }
                continue;
            }
            if later.highest_id() < earlier.highest_id() {
                return fail(format!(
                    "shard {shard}: the highest id went back from ({earlier}) to ({later})"
                ));
            }
            let used = |member: &&Member| {
                earlier.get(member.id).is_none() && member.id <= earlier.highest_id()
            };
            if let Some(member) = later.members().iter().find(used) {
                return fail(format!(
                    "shard {shard}: node {} is in ({later}) and not in ({earlier}), which had \
                     seen its id: an id came back",
                    member.id
                ));
            }
        }
        known.insert(epoch, table.clone());

        // The table among those of the other groups.
        let anchor = &self.tables[0];
        if shard != 0
            && let Some(first) = anchor.get(&epoch)
            && first != table
        {
            return fail(format!(
                "shard {shard} has the members ({table}) after {epoch} changes, and shard 0 \
                 had ({first})"
            ));
        }
        let latest = |shard: usize| self.tables[shard].keys().next_back().copied();
        let Some(leading) = latest(0) else {
            return if shard == 0 {
                Ok(())
            } else {
                fail(format!(
                    "shard {shard} has members ({table}) and shard 0 has none"
                ))
            };
        };
        for other in 1..self.tables.len() {
            let Some(theirs) = latest(other) else {
                continue;
            };
            if theirs > leading {
                return fail(format!(
                    "shard {other} has made {theirs} changes of the members, and shard 0 only \
                     {leading}"
                ));
            }
            if theirs + 1 < leading {
                return fail(format!(
                    "shard 0 has made {leading} changes of the members while shard {other} \
                     has made {theirs}: more than one behind"
                ));
            }
        }
        Ok(())
    }

    /// Checks a member that leads the group of `shard`: node `node`, with
    /// the id `id`, in `term`, with `table` as the members it has applied.
    /// `matched` says up to which index the leader counts the log of a
    /// member as held.
    pub fn leader_seen(
        &mut self,
        shard: u32,
        (node, id, term): (NodeId, u64, u64),
        table: &MemberTable,
        matched: impl Fn(u64) -> Option<u64>,
    ) -> Result<(), Violation> {
        if !table.is_voter(id) {
            return fail(format!(
                "shard {shard}: node {node} (id {id}) leads term {term} and is no voter of \
                 the members it has applied, ({table})"
            ));
        }
        let lost_with = self.lost_with[shard as usize].get(&id).copied();
        if self.lost.contains(&id) && lost_with.is_some_and(|last| last > 0) {
            return fail(format!(
                "shard {shard}: node {node} leads term {term} under the id {id}, which it had \
                 when it lost its disk"
            ));
        }
        let first = self.led[shard as usize].insert(term, node).is_none();
        let latest = self.tables[shard as usize].keys().next_back().copied();
        if first && let Some(latest) = latest {
            if table.epoch() + 1 < latest {
                return fail(format!(
                    "shard {shard}: node {node} was elected in term {term} with the members \
                     ({table}), when the group had made {latest} changes"
                ));
            }
            self.seen.led_behind += u64::from(table.epoch() < latest);
        }
        // An acknowledgement that the node sent before it lost its disk
        // may arrive after, and it acknowledges what it is sent since;
        // one for an entry that no node under the id held is made up.
        let lost = |member: &&Member| self.lost.contains(&member.id);
        for member in table.members().iter().filter(lost) {
            let counted = matched(member.id).unwrap_or(0);
            let held = self.held[shard as usize].get(&member.id).copied();
            let held = held.unwrap_or(0);
            if counted > held {
                return fail(format!(
                    "shard {shard}: node {node}, leading term {term}, counts the log of id {} \
                     as held up to entry {counted}; the node, which lost its disk, never held \
                     more than entry {held}",
                    member.id
                ));
            }
        }
        Ok(())
    }

    /// Checks every shard of the nodes of `world`.
    pub fn observe(&mut self, world: &World<ShardNode>) -> Result<(), Violation> {
        for node in 0..world.nodes() {
            if self.wipes[node] != world.wipes(node) {
                self.wipes[node] = world.wipes(node);
                self.lose(node as u64 + 1);
                self.marks[node].fill(Mark::default());
                for (forgot, term) in self.forgot[node].iter_mut().zip(&mut self.terms[node]) {
                    *forgot = std::mem::take(term).max(*forgot);
                }
            }
        }
        // A node that lost its disk and has caught up in every shard is a
        // member like the others again.
        for node in 0..world.nodes() {
            let id = node as u64 + 1;
            if self.lost.contains(&id) && world.node(node).is_some_and(ShardNode::caught_up) {
                self.lost.remove(&id);
                self.seen.caught_up_again += 1;
            }
        }
        for node in 0..world.nodes() {
            let restarted = self.starts[node] != world.starts(node);
            self.starts[node] = world.starts(node);
            let Some(up) = world.node(node) else {
                continue;
            };
            for shard in 0..self.tables.len() as u32 {
                let table = up.members_of(shard);
                let group = up.group_of(shard);
                let log = group.log();
                self.holds(shard, up.member_id(), log.last_index());
                let at = shard as usize;
                if up.caught_up_in(shard) {
                    self.lost_with[at].remove(&up.member_id());
                }
                let term = group.term();
                // Not that it hears of such a leader: it answers that it
                // holds nothing, and is told that it has lost its log if
                // the leader had counted on it.
                if group.leader() != 0 && log.last_index() > 0 && term < self.forgot[node][at] {
                    return Err(Violation::new(
                        Kind::ForgottenTerm,
                        format!(
                            "shard {shard}: node {node} has taken entries from node {} in term \
                             {term} under the id it had when it lost its disk; before that it \
                             was in term {}",
                            group.leader() - 1,
                            self.forgot[node][at]
                        ),
                    ));
                }
                if group.leader() != 0 || log.hard_state().vote != 0 {
                    self.terms[node][at] = self.terms[node][at].max(term);
                    if term >= self.forgot[node][at] {
                        self.forgot[node][at] = 0;
                    }
                }
                let mark = &mut self.marks[node][shard as usize];
                if restarted {
                    // What a crash took of the log: a change among it is
                    // what the group must not have counted on.
                    let cut = mark.open_changes.iter().any(|at| *at > log.last_index());
                    self.seen.changes_cut += u64::from(cut && log.last_index() < mark.last_index);
                }
                if mark.last_index != log.last_index() || restarted {
                    mark.last_index = log.last_index();
                    let from = group
                        .commit_index()
                        .max(log.first_index().saturating_sub(1))
                        + 1;
                    mark.open_changes = (from..=log.last_index())
                        .filter(|index| log.is_conf(*index))
                        .collect();
                }
                let removed = table.standing(up.member_id()) == Standing::Removed;
                let told = up.removed_of(shard) && !removed;
                self.seen.told_removed += u64::from(told && !mark.told);
                mark.told = told;
                if mark.table.as_ref() != Some(table) {
                    mark.table = Some(table.clone());
                    self.table_seen(shard, table)?;
                }
                if group.role() == Role::Leader {
                    let who = (node, up.member_id(), group.term());
                    self.leader_seen(shard, who, table, |id| group.matched(id))?;
                }
            }
        }
        Ok(())
    }

    /// The nodes that are members of the cluster by the latest members of
    /// shard 0.
    pub fn member_nodes(&self) -> Vec<NodeId> {
        let members = self.members().map_or(&[][..], MemberTable::members);
        members
            .iter()
            .map(|member| (member.id - 1) as NodeId)
            .collect()
    }

    /// Checks that the cluster has come to rest with one set of members;
    /// see the [module](self). That the logs and the stores of the members
    /// agree is for the checks of the logs to say
    /// ([`ShardCheckers::converged_among`](super::every_shard::ShardCheckers::converged_among)).
    pub fn at_rest(&self, world: &World<ShardNode>) -> Result<(), Violation> {
        let unrest = |detail: String| Err(Violation::new(Kind::NotConverged, detail));
        let Some(members) = self.members() else {
            return unrest("no members were seen".to_owned());
        };
        let shards = self.tables.len() as u32;
        for member in members.members() {
            let node = (member.id - 1) as NodeId;
            if self.lost.contains(&member.id) {
                return unrest(format!(
                    "node {node} lost its disk and is still a member: ({members})"
                ));
            }
            if !world.is_up(node) {
                return unrest(format!("node {node} is a member and is down"));
            }
        }
        let mut leaders = BTreeSet::new();
        for node in 0..world.nodes() {
            let Some(up) = world.node(node) else {
                continue;
            };
            let member = members.contains(up.member_id());
            for shard in 0..shards {
                let table = up.members_of(shard);
                if member && table != members {
                    return unrest(format!(
                        "node {node}, shard {shard} has the members ({table}), and shard 0 has \
                         ({members})"
                    ));
                }
                if !member && !table.is_empty() {
                    return unrest(format!(
                        "node {node} is no member of ({members}) and is up, with the members \
                         ({table}) in shard {shard}"
                    ));
                }
                if up.group_of(shard).role() == Role::Leader {
                    leaders.insert((node, shard));
                }
            }
        }
        let by: BTreeSet<NodeId> = leaders.iter().map(|(node, _)| *node).collect();
        if by.len() != 1 || leaders.len() != shards as usize {
            return unrest(format!("the leaders, by node and shard, are {leaders:?}"));
        }
        Ok(())
    }
}

/// What an [`Operator`] may do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Duties {
    /// The shortest and the longest time between two of its actions.
    pub interval: (Micros, Micros),
    /// The most members the cluster is given.
    pub max_members: usize,
    /// The fewest voters the cluster is left with.
    pub min_voters: usize,
    /// Remove members that are well: voters, the node that leads among
    /// them, and the learner.
    pub removals: bool,
    /// Empty the disk of a node, remove the node under its id, and bring
    /// the machine back under a new one.
    pub wipes: bool,
    /// Start a machine whose disk was emptied under the id it had, once
    /// that id was removed: it must be refused. Not with `at_once`, where
    /// the machine has run under the id since.
    pub returns: bool,
    /// Start a machine whose disk was emptied under the id it had at
    /// once, while the id is a member: as one of the nodes the cluster
    /// began with or as one that joins. Disks are then lost more often.
    pub at_once: bool,
    /// With `at_once`: start some of those machines with a list of first
    /// nodes that is not the one the cluster began with. For clusters that
    /// are founded ([`ShardNodeConfig::founding`](super::shards::ShardNodeConfig::founding)):
    /// without that, nothing compares the lists.
    pub wrong_peers: bool,
    /// Ask for what must be refused, and ask nodes that do not lead.
    pub mistakes: bool,
}

impl Default for Duties {
    /// Everything, every 0.3 to 2.5 s, on a cluster of two to five
    /// voters.
    fn default() -> Self {
        Self {
            interval: (300_000, 2_500_000),
            max_members: 5,
            min_voters: 2,
            removals: true,
            wipes: true,
            returns: true,
            at_once: false,
            wrong_peers: false,
            mistakes: true,
        }
    }
}

/// What an [`Operator`] did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Operated {
    /// Changes that were reported as done, by their kind.
    pub added: u64,
    /// See `added`.
    pub promoted: u64,
    /// See `added`.
    pub removed: u64,
    /// Of the removals: of the node that the command was sent to.
    pub leaders_removed: u64,
    /// Of the removals: of a learner.
    pub learners_removed: u64,
    /// Disks that were emptied.
    pub wiped: u64,
    /// Machines that came back under a new id.
    pub replaced: u64,
    /// Starts of a node under the id it had when it lost its disk, and how
    /// many of them had ended by themselves when the operator next looked.
    pub returned: u64,
    /// See `returned`.
    pub returns_refused: u64,
    /// Starts of a node under the id it had right after it lost its disk,
    /// and how many of these nodes caught up and stayed members.
    pub returned_at_once: u64,
    /// Those of them that were started with a wrong list of first nodes.
    pub misled: u64,
    /// See `returned_at_once`.
    pub stayed: u64,
    /// Nodes that were started before they were added.
    pub started_early: u64,
    /// Commands that were sent, in all.
    pub commands: u64,
    /// Commands that were sent a second time at once.
    pub twice: u64,
    /// Commands that were answered by a node that does not lead.
    pub not_leader: u64,
    /// Commands that found a change before them unfinished.
    pub busy: u64,
    /// Commands that were refused as they had to be.
    pub refused: u64,
    /// Nodes that were removed, still ran when every member that stays
    /// had the removal in every shard, and were stopped.
    pub retired: u64,
}

impl Operated {
    /// Adds what another operator did.
    pub fn add(&mut self, other: Operated) {
        self.added += other.added;
        self.promoted += other.promoted;
        self.removed += other.removed;
        self.leaders_removed += other.leaders_removed;
        self.learners_removed += other.learners_removed;
        self.wiped += other.wiped;
        self.replaced += other.replaced;
        self.returned += other.returned;
        self.returns_refused += other.returns_refused;
        self.returned_at_once += other.returned_at_once;
        self.misled += other.misled;
        self.stayed += other.stayed;
        self.started_early += other.started_early;
        self.commands += other.commands;
        self.twice += other.twice;
        self.not_leader += other.not_leader;
        self.busy += other.busy;
        self.refused += other.refused;
        self.retired += other.retired;
    }
}

/// Whether a node that is up leads a shard, or asks for votes, in a term
/// before the one that another has reached.
pub(super) fn leads_an_earlier_term(world: &World<ShardNode>) -> bool {
    let up = || (0..world.nodes()).filter_map(|node| world.node(node));
    let shards = up().next().map_or(0, ShardNode::shards);
    (0..shards).any(|shard| {
        let groups = || up().map(|node| node.group_of(shard));
        let last = groups().map(Group::term).max();
        groups().any(|group| group.role() != Role::Follower && Some(group.term()) < last)
    })
}

/// `true` if the voters of `members` that still have their disks, and
/// have caught up since they first started (`ready`), are a majority of
/// the voters.
fn survives(members: &MemberTable, lost: &BTreeSet<u64>, ready: &BTreeSet<u64>) -> bool {
    let voters = members.voters();
    let well = |id: &&u64| !lost.contains(id) && ready.contains(id);
    2 * voters.iter().filter(well).count() > voters.len()
}

/// The operator of the cluster of a simulation; see the [module](self).
#[derive(Debug)]
pub struct Operator {
    rng: Rng,
    duties: Duties,
    /// The members as the operator was last told: those the cluster began
    /// with, and every change that was reported as done.
    known: MemberTable,
    /// The change that was asked for and not reported as done, and
    /// whether it removes the node it was first sent to.
    pending: Option<MemberChange>,
    of_leader: bool,
    /// The ids of the nodes that lost their disks, and have not caught up
    /// under their id since.
    lost: BTreeSet<u64>,
    /// The ids of the nodes that were seen to vote in every shard on the
    /// disk they have: founders, once the cluster is founded, and nodes
    /// that have caught up since they started on an empty disk.
    ready: BTreeSet<u64>,
    /// The machines of nodes that lost their disks and were removed: each
    /// can come back under a new id, with the address it had.
    machines: Vec<NodeId>,
    /// The nodes that may come back under the id they had, and those that
    /// did and were up when last looked at.
    gone: Vec<NodeId>,
    back: Vec<NodeId>,
    /// The first node in reserve that was not used.
    spare: NodeId,
    /// When the operator acts next.
    next: Micros,
    done: Operated,
}

impl Operator {
    /// An operator for `world`, which has just begun: its members are
    /// those the group began with. What the operator does follows from
    /// `seed`.
    pub fn new(seed: u64, world: &World<ShardNode>, duties: Duties) -> Self {
        let mut rng = Rng::new(seed ^ 0x6f70_6572_6174_6f72);
        let next = world.now() + rng.between(duties.interval.0, duties.interval.1);
        Self {
            rng,
            duties,
            known: super::shards::founding(world.founders()),
            pending: None,
            of_leader: false,
            lost: BTreeSet::new(),
            ready: BTreeSet::new(),
            machines: Vec::new(),
            gone: Vec::new(),
            back: Vec::new(),
            spare: world.founders(),
            next,
            done: Operated::default(),
        }
    }

    /// What the operator did so far.
    pub fn done(&self) -> Operated {
        self.done
    }

    /// The members as the operator was last told.
    pub fn known(&self) -> &MemberTable {
        &self.known
    }

    /// The change that was asked for and is not reported as done.
    pub fn pending(&self) -> Option<&MemberChange> {
        self.pending.as_ref()
    }

    /// The node that leads shard 0, as far as an operator can tell: of
    /// those that say so, the one in the latest term.
    pub fn leader(world: &World<ShardNode>) -> Option<NodeId> {
        (0..world.nodes())
            .filter_map(|node| Some((node, world.node(node)?.group_of(0))))
            .filter(|(_, group)| group.role() == Role::Leader)
            .max_by_key(|(_, group)| group.term())
            .map(|(node, _)| node)
    }

    /// Sends `change` to `node` and returns its answer; `None` if the
    /// node is down.
    pub fn send(
        &mut self,
        world: &mut World<ShardNode>,
        node: NodeId,
        change: &MemberChange,
    ) -> Result<Option<Asked>, Violation> {
        self.done.commands += 1;
        let what = format!("{change:?}");
        world.operate(node, &what, |node, now, out| {
            node.change_members(now, change, out)
        })
    }

    /// Lets the world run until `until`, and acts whenever it is time.
    pub fn run(&mut self, world: &mut World<ShardNode>, until: Micros) -> Result<(), Violation> {
        while self.next <= until {
            world.run_until(self.next)?;
            self.act(world)?;
            let (low, high) = self.duties.interval;
            self.next = world.now() + self.rng.between(low, high);
        }
        world.run_until(until)
    }

    /// Asks for `change`, of which the operator has made sure that it can
    /// be made, and goes on asking, whoever leads, until it is reported as
    /// done or `span` has passed. An error of the kind
    /// [`Kind::NotConverged`] says that it was not done in time.
    pub fn ensure(
        &mut self,
        world: &mut World<ShardNode>,
        change: MemberChange,
        span: Micros,
    ) -> Result<(), Violation> {
        assert!(self.pending.is_none(), "one change at a time");
        self.pending = Some(change);
        self.of_leader = false;
        self.finish(world, span)
    }

    /// Asks for `change` once, whoever leads, and leaves it to
    /// [`finish`](Self::finish) to see it through: for a test that has
    /// something happen in between.
    pub fn begin(
        &mut self,
        world: &mut World<ShardNode>,
        change: MemberChange,
    ) -> Result<(), Violation> {
        assert!(self.pending.is_none(), "one change at a time");
        self.pending = Some(change);
        self.of_leader = false;
        self.ask(world, false)
    }

    /// Stops the nodes that were removed and still run, if no group needs
    /// them any more: every member that stays is up and has the removal
    /// in every one of its shards. A removed node ends by itself when all
    /// of its shards know; one of them may never be told, since the
    /// others have stopped talking to the node, and nothing but the
    /// operator ends the node then. Not before: a group that has not made
    /// the removal counts the node, and may need its vote to make it.
    ///
    /// A node that came back under the id it had lost is not looked at:
    /// it has to end by itself.
    ///
    /// The machine is not started again ([`World::dismiss`]): with the
    /// members it last knew, and others like it, it could elect a leader
    /// of a group that is no more.
    pub fn retire(&mut self, world: &mut World<ShardNode>) {
        let mut stop = Vec::new();
        for node in (0..world.nodes()).filter(|node| !self.back.contains(node)) {
            if world.is_absent(node) {
                continue;
            }
            // A node that is down as well: nothing starts it again under
            // an id that is gone.
            if self.removal_applied(world, node as u64 + 1) {
                stop.push(node);
            }
        }
        for node in stop {
            self.done.retired += u64::from(world.is_up(node));
            world.dismiss(node);
        }
    }

    /// Whether `id` was removed and every member that stays is up and has
    /// applied the removal in every one of its shards. Before that, a
    /// member that has the removal in its log and has not applied it
    /// still takes the node under `id` for a member.
    pub fn removal_applied(&self, world: &World<ShardNode>, id: u64) -> bool {
        let known = &self.known;
        let done_with = |member: &Member| {
            let node = (member.id - 1) as NodeId;
            world.node(node).is_some_and(|up| {
                (0..up.shards()).all(|shard| {
                    let table = up.members_of(shard);
                    table.epoch() >= known.epoch() && !table.contains(id)
                })
            })
        };
        let stays = |member: &&Member| member.id != id;
        known.standing(id) == Standing::Removed
            && known.members().iter().filter(stays).all(done_with)
    }

    /// Goes on asking for the change that is not reported as done, until
    /// it is or `span` has passed.
    pub fn finish(&mut self, world: &mut World<ShardNode>, span: Micros) -> Result<(), Violation> {
        let end = world.now() + span;
        while self.pending.is_some() {
            self.retire(world);
            self.ask(world, false)?;
            if self.pending.is_none() {
                break;
            }
            if world.now() >= end {
                return Err(Violation::new(
                    Kind::NotConverged,
                    format!("{:?} was not done after {span} µs", self.pending),
                ));
            }
            world.run_for(100_000)?;
        }
        Ok(())
    }

    /// Ends what the operator has begun, for the end of a run: the change
    /// that is on its way is seen through, and every node that lost its
    /// disk is removed. `span` is the time each change is given.
    pub fn heal(&mut self, world: &mut World<ShardNode>, span: Micros) -> Result<(), Violation> {
        self.finish(world, span)?;
        while let Some(id) = self.lost_member() {
            self.ensure(world, MemberChange::Remove { id }, span)?;
        }
        Ok(())
    }

    /// A member that lost its disk.
    fn lost_member(&self) -> Option<u64> {
        let lost = |member: &&Member| self.lost.contains(&member.id);
        self.known
            .members()
            .iter()
            .find(lost)
            .map(|member| member.id)
    }

    /// Empties the disk of `node`, as [`World::wipe`] does, and remembers
    /// that the node under this id is lost.
    pub fn wipe(&mut self, world: &mut World<ShardNode>, node: NodeId) {
        world.wipe(node);
        self.lost.insert(node as u64 + 1);
        self.ready.remove(&(node as u64 + 1));
        self.back.retain(|back| *back != node);
        self.done.wiped += 1;
    }

    /// The node loses what it has of `shard`, its log and its snapshots,
    /// and keeps the rest of its disk ([`World::lose_files`]). It does not
    /// start again, and is lost to the cluster like one without a disk.
    pub fn lose_shard(&mut self, world: &mut World<ShardNode>, node: NodeId, shard: u32) {
        world.lose_files(node, |file| super::shards::in_directory_of(shard, file));
        self.lost.insert(node as u64 + 1);
        self.ready.remove(&(node as u64 + 1));
        self.done.wiped += 1;
    }

    /// Remembers the nodes that have caught up in every shard.
    fn look(&mut self, world: &World<ShardNode>) {
        for node in 0..world.nodes() {
            if world.node(node).is_some_and(ShardNode::caught_up) {
                self.ready.insert(node as u64 + 1);
            }
        }
    }

    /// Whether the cluster gets over the loss of the disk of `node`: the
    /// other voters that have their disks and have caught up since they
    /// first started are a majority of the voters. Otherwise it could be
    /// left without a leader for good: a node that has not caught up
    /// gives no vote, and catches up only under a leader.
    ///
    /// Of those, only the ones count that are up and have made the last
    /// change of the members in every shard. One that has not goes by the
    /// voters of before, and may need one of them that is lost.
    ///
    /// Nor is a disk lost while a node goes on as the leader of a term
    /// that the others have left. It could count what the node answers
    /// under it, if it never did before, in a term that the node gave its
    /// vote after and has forgotten. That case is open, and has a test of
    /// its own.
    pub fn can_lose(&mut self, world: &World<ShardNode>, node: NodeId) -> bool {
        self.look(world);
        if leads_an_earlier_term(world) {
            return false;
        }
        let mut lost = self.lost.clone();
        lost.insert(node as u64 + 1);
        let epoch = self.known.epoch();
        let follows = |id: &u64| {
            let up = world.node((*id - 1) as NodeId);
            up.is_some_and(|up| (0..up.shards()).all(|at| up.members_of(at).epoch() >= epoch))
        };
        let ready = self.ready.iter().copied().filter(follows).collect();
        survives(&self.known, &lost, &ready)
    }

    /// A list of first nodes for `node` that is not the right one: some of
    /// the nodes there are or were, and the node itself. One of the others
    /// is founded and has its disk, and will found nothing else: nodes that
    /// have all lost their disks and are started with the same list would
    /// begin another cluster.
    fn wrong_peers(&mut self, world: &World<ShardNode>, node: NodeId) -> Option<Vec<u64>> {
        let founded = |at: &NodeId| {
            let record = super::shards::founding_record(world.disk(*at));
            *at != node && record.is_some_and(|record| record.mark().is_some())
        };
        let others: Vec<NodeId> = (0..self.spare).filter(founded).collect();
        if others.is_empty() {
            return None;
        }
        let sure = others[self.rng.index(others.len())];
        let mut peers: Vec<u64> = (0..self.spare)
            .filter(|at| *at == node || *at == sure || self.rng.chance(400))
            .map(|at| at as u64 + 1)
            .collect();
        peers.sort_unstable();
        (peers != super::shards::founding(world.founders()).voters()).then_some(peers)
    }

    /// The next node in reserve, to be added under its id; `None` if all
    /// were used. With `started` it is started now, before it is added;
    /// otherwise when its addition is reported as done.
    pub fn next_spare(
        &mut self,
        world: &mut World<ShardNode>,
        started: bool,
    ) -> Result<Option<NodeId>, Violation> {
        if self.spare >= world.nodes() {
            return Ok(None);
        }
        let node = self.spare;
        self.spare += 1;
        if started {
            self.done.started_early += 1;
            world.enlist(node, true)?;
        }
        Ok(Some(node))
    }

    /// Sends the change that is not reported as done, mostly to the node
    /// that leads, and takes the answer.
    fn ask(&mut self, world: &mut World<ShardNode>, stray: bool) -> Result<(), Violation> {
        let Some(change) = self.pending.clone() else {
            return Ok(());
        };
        let up: Vec<NodeId> = (0..world.nodes())
            .filter(|node| world.is_up(*node))
            .collect();
        let leader = Self::leader(world);
        let node = match leader {
            Some(leader) if !(stray && self.rng.chance(150)) => leader,
            _ if up.is_empty() => return Ok(()),
            _ => up[self.rng.index(up.len())],
        };
        let first = self.send(world, node, &change)?;
        let asked = if stray && self.rng.chance(200) {
            // The same command once more, as a client does that did not
            // wait for the reply.
            self.done.twice += 1;
            let again = self.send(world, node, &change)?;
            // What the first has done is not undone by the second.
            if first == Some(Asked::Done) && again != first {
                return fail(format!(
                    "node {node} answered {change:?} with {first:?} and then with {again:?}"
                ));
            }
            again
        } else {
            first
        };
        match asked {
            Some(Asked::Done) => self.reported_done(world, node, &change)?,
            Some(Asked::Begun) => {
                // The node took the change: if the change removes that
                // node, it removes the node that led.
                let id = node as u64 + 1;
                self.of_leader |= change == MemberChange::Remove { id };
            }
            Some(Asked::NotLeader) => self.done.not_leader += 1,
            Some(Asked::Busy) => self.done.busy += 1,
            None => {}
            // A node that has just been elected may not have applied the
            // changes before this one, and judges by older members.
            Some(Asked::Learner(_) | Asked::Refused(_))
                if world.node(node).map(|up| up.members_of(0)) != Some(&self.known) =>
            {
                self.done.busy += 1;
            }
            Some(refused @ (Asked::Learner(_) | Asked::Refused(_))) => {
                return fail(format!(
                    "node {node} answered {change:?}, which fits the members ({}), with \
                     {refused:?}",
                    self.known
                ));
            }
        }
        Ok(())
    }

    /// The change was reported as done by `node`.
    fn reported_done(
        &mut self,
        world: &mut World<ShardNode>,
        node: NodeId,
        change: &MemberChange,
    ) -> Result<(), Violation> {
        let Ok(made) = self.known.change(change) else {
            return fail(format!(
                "{change:?} does not fit the members ({}) and was reported as done",
                self.known
            ));
        };
        let theirs = world.node(node).map(|up| up.members_of(0).clone());
        if theirs.as_ref() != Some(&made) {
            return fail(format!(
                "node {node} reported {change:?} as done; that makes ({made}) of ({}), and \
                 the node has {theirs:?}",
                self.known
            ));
        }
        match change {
            MemberChange::Add { id, .. } => {
                self.done.added += 1;
                // The node is started now, if it was not before.
                let node = (*id - 1) as NodeId;
                if world.is_absent(node) {
                    world.enlist(node, true)?;
                }
            }
            MemberChange::Promote { .. } => self.done.promoted += 1,
            MemberChange::Remove { id } => {
                self.done.removed += 1;
                self.done.leaders_removed += u64::from(self.of_leader);
                self.done.learners_removed += u64::from(self.known.is_learner(*id));
                if self.lost.contains(id) {
                    let machine = (*id - 1) as NodeId;
                    self.machines.push(machine);
                    self.gone.push(machine);
                }
            }
        }
        self.known = made;
        self.pending = None;
        self.of_leader = false;
        Ok(())
    }

    /// One action of the operator: the change on its way is asked for
    /// again, or something new is begun.
    pub fn act(&mut self, world: &mut World<ShardNode>) -> Result<(), Violation> {
        // The nodes that came back under an id that was removed have
        // ended by themselves, sooner or later.
        let ended: Vec<NodeId> = self
            .back
            .iter()
            .copied()
            .filter(|node| !world.is_up(*node))
            .collect();
        self.done.returns_refused += ended.len() as u64;
        self.back.retain(|node| !ended.contains(node));
        // The operator has been told no, and does not start them again.
        for &node in &ended {
            world.dismiss(node);
        }
        self.retire(world);
        // A node that lost its disk, is back under its id and has caught
        // up in every shard is a member like the others.
        let caught_up = |id: &u64| {
            let up = world.node((*id - 1) as NodeId);
            self.known.contains(*id) && up.is_some_and(ShardNode::caught_up)
        };
        let stayed: Vec<u64> = self.lost.iter().copied().filter(caught_up).collect();
        for id in stayed {
            self.lost.remove(&id);
            self.done.stayed += 1;
        }
        self.look(world);

        if self.pending.is_some() {
            return self.ask(world, self.duties.mistakes);
        }
        let Some(leader) = Self::leader(world) else {
            return Ok(());
        };
        let known = self.known.clone();
        let caught_up = self.ready.clone();
        let fits = |change: &MemberChange, lost: &BTreeSet<u64>| {
            known
                .change(change)
                .is_ok_and(|made| survives(&made, lost, &caught_up))
        };
        // A node that lost its disk is removed before anything else.
        if let Some(id) = self.lost_member() {
            let change = MemberChange::Remove { id };
            if fits(&change, &self.lost) {
                self.pending = Some(change);
                return self.ask(world, self.duties.mistakes);
            }
        }

        let learner = known.learners().first().copied();
        let voters = known.voters();
        let mut choices: Vec<(u32, u8)> = Vec::new();
        let room = known.members().len() < self.duties.max_members;
        if learner.is_none() && room && self.spare < world.nodes() {
            choices.push((4, 0));
        }
        if learner.is_some() {
            choices.push((4, 1));
        }
        if self.duties.removals && learner.is_some() {
            choices.push((1, 2));
        }
        if self.duties.removals && voters.len() > self.duties.min_voters {
            choices.push((3, 3));
        }
        if self.duties.wipes && self.spare < world.nodes() {
            choices.push((if self.duties.at_once { 4 } else { 1 }, 4));
        }
        // A machine comes back under the id it lost once every member
        // has applied the removal of that id.
        let applied = |machine: &NodeId| self.removal_applied(world, *machine as u64 + 1);
        let ready: Vec<NodeId> = self.gone.iter().copied().filter(applied).collect();
        if self.duties.returns && !self.duties.at_once && !ready.is_empty() {
            choices.push((2, 5));
        }
        if self.duties.mistakes {
            choices.push((1, 6));
        }
        let total: u32 = choices.iter().map(|(weight, _)| weight).sum();
        if total == 0 {
            return Ok(());
        }
        let mut drawn = self.rng.below(u64::from(total)) as u32;
        let choice = choices
            .iter()
            .find(|(weight, _)| {
                let found = drawn < *weight;
                drawn = drawn.saturating_sub(*weight);
                found
            })
            .map_or(6, |(_, choice)| *choice);

        let change = match choice {
            0 => {
                let early = self.rng.chance(400);
                let Some(node) = self.next_spare(world, early)? else {
                    return Ok(());
                };
                // On the machine of a node that was lost, if there is
                // one: the address is that node's, the id is new.
                let machine = self.machines.pop();
                self.gone.retain(|gone| Some(*gone) != machine);
                self.done.replaced += u64::from(machine.is_some());
                MemberChange::Add {
                    id: node as u64 + 1,
                    address: address(machine.unwrap_or(node)),
                }
            }
            1 => MemberChange::Promote {
                id: learner.expect("a learner"),
            },
            2 => MemberChange::Remove {
                id: learner.expect("a learner"),
            },
            3 => {
                // Any voter; the node that leads is one of them.
                let id = if self.rng.chance(300) {
                    leader as u64 + 1
                } else {
                    voters[self.rng.index(voters.len())]
                };
                MemberChange::Remove { id }
            }
            4 => {
                // A member loses its disk, if the cluster survives it.
                let members = known.members();
                let id = members[self.rng.index(members.len())].id;
                let node = (id - 1) as NodeId;
                if self.can_lose(world, node) {
                    self.wipe(world, node);
                    if self.duties.at_once {
                        self.done.returned_at_once += 1;
                        if self.duties.wrong_peers
                            && self.rng.chance(600)
                            && let Some(peers) = self.wrong_peers(world, node)
                        {
                            self.done.misled += 1;
                            return world.enlist_among(node, peers);
                        }
                        // As one of the nodes the cluster began with only
                        // if it is one: any other would make up members of
                        // its own. And never as the only one: such a node
                        // has nobody to wait for, and would begin another
                        // cluster.
                        let first = world.founders() > 1 && node < world.founders();
                        let join = self.rng.chance(500) || !first;
                        return world.enlist(node, join);
                    }
                }
                return Ok(());
            }
            5 => {
                // The machine comes back under the id that was removed,
                // as a node that joins. (Started as one of the nodes the
                // group began with, it would go by the members of then:
                // nothing tells it otherwise once those are gone, and two
                // such nodes would elect a leader of their own.)
                let node = ready[self.rng.index(ready.len())];
                self.gone.retain(|machine| *machine != node);
                self.machines.retain(|machine| *machine != node);
                self.done.returned += 1;
                self.back.push(node);
                return world.enlist(node, true);
            }
            _ => return self.mistake(world, leader),
        };
        if !fits(&change, &self.lost) {
            return Ok(());
        }
        self.pending = Some(change);
        self.ask(world, self.duties.mistakes)
    }

    /// Asks the node that leads for a change that the members do not
    /// allow, and expects the refusal.
    fn mistake(&mut self, world: &mut World<ShardNode>, leader: NodeId) -> Result<(), Violation> {
        let known = &self.known;
        let stranger = known.highest_id() + 40;
        let (change, expected): (MemberChange, fn(&MemberError) -> bool) = match self.rng.below(4) {
            0 => {
                // An id that was used: any id up to the highest that
                // is not a member with this address.
                let id = self.rng.between(1, known.highest_id());
                let address = format!("elsewhere-{id}");
                let used = |error: &MemberError| matches!(error, MemberError::IdUsed { .. });
                (MemberChange::Add { id, address }, used)
            }
            1 => {
                // A voter is promoted already, which is done and not
                // refused. A stranger is refused.
                let not = |error: &MemberError| matches!(error, MemberError::NotLearner(_));
                (MemberChange::Promote { id: stranger }, not)
            }
            2 => {
                // The address of a member, under a new id.
                let members = known.members();
                let member = &members[self.rng.index(members.len())];
                let taken = |error: &MemberError| matches!(error, MemberError::AddressUsed { .. });
                let change = MemberChange::Add {
                    id: stranger,
                    address: member.address.clone(),
                };
                (change, taken)
            }
            _ => {
                let none = |error: &MemberError| matches!(error, MemberError::NoId);
                let address = "nowhere".to_owned();
                (MemberChange::Add { id: 0, address }, none)
            }
        };
        let learner = known.learners().first().copied();
        let asked = self.send(world, leader, &change)?;
        // A node that has not applied every change judges by older
        // members; what it then says is not looked at.
        if world.node(leader).map(|up| up.members_of(0)) != Some(&self.known) {
            return Ok(());
        }
        match asked {
            // The node does not lead any more, or is not ready.
            None | Some(Asked::NotLeader | Asked::Busy) => {}
            Some(Asked::Learner(id)) if Some(id) == learner => self.done.refused += 1,
            Some(Asked::Refused(ChangeError::Members(error))) if expected(&error) => {
                self.done.refused += 1;
            }
            Some(other) => {
                return fail(format!(
                    "node {leader} answered {change:?}, which the members ({}) do not allow, \
                     with {other:?}",
                    self.known
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
