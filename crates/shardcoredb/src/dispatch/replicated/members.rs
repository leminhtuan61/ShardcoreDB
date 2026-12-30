//! `MEMBER`: the commands with which an operator looks at the members of
//! the cluster and changes them.
//!
//! ```text
//! MEMBER LIST                 the members as this node has applied them
//! MEMBER ADD id host:port     a node that never was a member becomes a learner
//! MEMBER PROMOTE id           a learner becomes a voter
//! MEMBER REMOVE id            a member, voter or learner, is one no more
//! ```
//!
//! `MEMBER LIST` is answered by the thread that is asked, on every node,
//! from what the threads of the node say of their shards
//! ([`NodeStatus::member_lines`]). The other three change the members and
//! go to the thread of the first shard, whose group is where a change of
//! the cluster is recorded: the thread that takes the command hands it
//! over like a command on a key of another shard, and the reply comes back
//! the same way.
//!
//! # What the thread of the first shard does
//!
//! It answers at once, or proposes the change in its group and lets the
//! command wait. In this order, and nothing is done by a command that is
//! refused:
//!
//! 1. **The node does not lead the first shard**, or does not serve it:
//!    `-READONLY Node N leads the cluster; ...` with the node that does,
//!    or `-TRYAGAIN` if none is known.
//! 2. **What the members themselves say**, whatever else is going on:
//!
//!    | Command | Reply |
//!    |---|---|
//!    | `ADD` of a member at the address it has | done already |
//!    | `ADD` of a member at another address | `-ERR node 4 is a member at another address` |
//!    | `ADD` of an id that was used | `-ERR node id 3 has been used in this cluster; ids are never reused. The lowest free id is 5` |
//!    | `ADD` at the address of a member | `-ERR the address is that of node 2` |
//!    | `ADD` while there is a learner | `-ERR there is a learner already (node 4): promote or remove it first` |
//!    | `PROMOTE` of a voter | done already |
//!    | `PROMOTE` of a node that is not a member | `-ERR node 4 is not a learner` |
//!    | `REMOVE` of an id above every id there has been | `-ERR node 9 is not a member` |
//!    | `REMOVE` of any other id that is not a member | done already |
//!    | `REMOVE` of the only voter | `-ERR node 1 is the only member that votes` |
//!
//! 3. **Done already**: `+OK` as soon as every shard of this node has the
//!    members of the first shard, which is at once unless the change is
//!    still on its way through the shards. So a command that is sent
//!    again, because its reply was lost or its connection closed, gets the
//!    reply it would have got.
//! 4. **Another change is not finished**: one that the first shard has in
//!    its log and has not applied, or one that not every shard of this
//!    node has applied. `-TRYAGAIN a change of the members is in progress
//!    (epoch 5, 1 of 2 shards)`. One change at a time, over all shards.
//! 5. **The node does not lead every shard**: `-TRYAGAIN`. What follows is
//!    decided by what the leader of each shard knows of the other members.
//! 6. **What the cluster cannot afford.**
//!    * `PROMOTE` of a learner that is not caught up in every shard: the
//!      leader sends it entries as they come (it is not being sent a
//!      snapshot, and has answered), and it is within
//!      [`ShardConfig::max_backlog`] entries of the end of the leader's
//!      log. `-ERR node 4 is not caught up: shard 1 is 5210 entries
//!      behind`. This is about availability only: a voter that is behind
//!      is safe, and the command may be sent again.
//!    * `REMOVE` that would leave voters of which no majority answers: a
//!      voter answers if the leader has heard from it within the election
//!      timeout, in every shard. `-ERR removing node 3 would leave 2
//!      voters of which 1 answers: the cluster would stop`.
//!    * `REMOVE` of this node, which leads: the first shard is handed to
//!      the voter that holds most of its log, the other shards follow it
//!      by the policy of the node, and the reply is `-TRYAGAIN node 2 is
//!      handing leadership to node 1; send the command there`.
//! 7. **The change is proposed** in the group of the first shard
//!    ([`Shard::change_members`]). If the group does not take it now (it
//!    is handing leadership over, has not applied an entry of its term),
//!    `-TRYAGAIN`.
//!
//! # The reply that waits
//!
//! A change that was proposed, and one that was done already and has not
//! reached every shard, wait ([`Changes`]). At the end of every iteration
//! of the thread of the first shard, each is looked at:
//!
//! * the first shard has applied the change, and every other shard of
//!   this node has said that its group has the same members: `+OK`. For
//!   `REMOVE` that means that the node is in no shard's members here;
//! * the node no longer leads the first shard in the term in which the
//!   command was taken: the connection is closed without a reply, as for
//!   a write whose outcome is not known ([`Body::Abort`]). The change was
//!   made or it was not; sending the command again finds out, and makes
//!   it if it was not.
//!
//! The other shards follow the first by themselves, on whichever node
//! leads them, so a change that the first shard has committed is finished
//! whatever becomes of this node; see
//! [the replication crate](shardcoredb_replication::shard#members).
//!
//! # Cost
//!
//! A command that is not `MEMBER` does not come here, and pays nothing for
//! it: the name is looked for among the commands about the server, after
//! the commands on keys. A thread whose shard is replicated says what it
//! knows of its members once per tick, under a lock that only `MEMBER` and
//! `INFO` take.
//!
//! [`NodeStatus::member_lines`]: crate::cluster::NodeStatus::member_lines
//! [`ShardConfig::max_backlog`]: shardcoredb_replication::shard::ShardConfig::max_backlog
//! [`Shard::change_members`]: shardcoredb_replication::shard::Shard::change_members
//! [`Body::Abort`]: crate::replies::Body::Abort

use shardcoredb_replication::group::{ConfError, Role};
use shardcoredb_replication::members::{MemberChange, MemberError, MemberTable, Standing};
use shardcoredb_replication::node::ShardStatus;
use shardcoredb_replication::shard::ChangeError;
use shardcoredb_resp::{Request, encode};

use super::{Replica, Replicated};
use crate::cluster::{MemberFigures, NodeStatus, Peer, ShardMembers, place};
use crate::command;
use crate::dispatch::Ticket;

/// The first shard, whose group is where a change of the cluster begins.
const FIRST: u32 = 0;

/// What a `MEMBER` command asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::dispatch) enum Asked {
    List,
    Change(MemberChange),
}

/// Reads a `MEMBER` command. `None` if it is not one that can be carried
/// out: the error reply is appended to `out`.
pub(in crate::dispatch) fn parse(request: Request<'_, '_>, out: &mut Vec<u8>) -> Option<Asked> {
    let Some(sub) = request.get(1) else {
        command::wrong_arity(out, "member");
        return None;
    };
    let is = |name: &str| sub.eq_ignore_ascii_case(name.as_bytes());
    let (name, args) = if is("LIST") {
        ("list", 2)
    } else if is("ADD") {
        ("add", 4)
    } else if is("PROMOTE") {
        ("promote", 3)
    } else if is("REMOVE") {
        ("remove", 3)
    } else {
        command::unknown_subcommand(out, "MEMBER", sub);
        return None;
    };
    if request.len() != args {
        command::wrong_arity(out, &format!("member|{name}"));
        return None;
    }
    if args == 2 {
        return Some(Asked::List);
    }
    let text = |at: usize| std::str::from_utf8(request.get(at).unwrap_or_default()).ok();
    let id = match text(2).and_then(|id| id.parse::<u64>().ok()) {
        Some(0) | None => {
            encode::error(out, "ERR the id of a node is a number, 1 or higher");
            return None;
        }
        Some(id) => id,
    };
    Some(Asked::Change(match name {
        "add" => {
            let peer = text(3)
                .ok_or_else(|| "it is not text".to_owned())
                .and_then(|address| Peer::at(id, address));
            match peer {
                Ok(peer) => MemberChange::Add {
                    id,
                    address: peer.address(),
                },
                Err(reason) => {
                    let reason = format!(
                        "ERR the address of a node is <host>:<port>, the first port of its \
                         peer port range: {reason}"
                    );
                    encode::error(out, &reason);
                    return None;
                }
            }
        }
        "promote" => MemberChange::Promote { id },
        _ => MemberChange::Remove { id },
    }))
}

/// Appends the reply of `MEMBER LIST` on the node `node`.
pub(in crate::dispatch) fn list(node: &NodeStatus, out: &mut Vec<u8>) {
    let lines = node.member_lines();
    encode::array_header(out, lines.len());
    for line in lines {
        encode::bulk_string(out, line.as_bytes());
    }
}

/// Brings what the thread of a shard says of the members of its group
/// ([`NodeStatus::publish_members`]) up to date from the shard's member.
/// `connected` says whether the thread has a connection to a node.
pub fn describe(replica: &Replica, members: &mut ShardMembers, connected: impl Fn(u64) -> bool) {
    if members.version != replica.members_version() {
        members.table = replica.members().clone();
        members.version = replica.members_version();
    }
    members.diverged = replica.members_diverged();
    let (group, node) = (replica.group(), replica.config().node.id);
    members.last = group.follower(node).map(|own| own.matched);
    members.figures.clear();
    let figures = |member: &shardcoredb_replication::members::Member| MemberFigures {
        id: member.id,
        connected: member.id == node || connected(member.id),
        follower: group.follower(member.id),
    };
    (members.figures).extend(replica.members().members().iter().map(figures));
}

/// What the members say to a change, before anything else is looked at.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Fit {
    /// The members are what the change would make them.
    Done,
    /// It can be made.
    Fits,
    /// It cannot; the text of the error.
    Refused(String),
}

/// What the members `table` say to `change`; see the [module](self), 2.
fn fit(table: &MemberTable, change: &MemberChange) -> Fit {
    let refused = |error: MemberError| Fit::Refused(error.to_string());
    match change {
        MemberChange::Add { id, address } => match table.get(*id) {
            Some(member) if member.address == *address => Fit::Done,
            Some(_) => Fit::Refused(format!("node {id} is a member at another address")),
            None => match table.change(change) {
                Err(error) => refused(error),
                Ok(_) => match table.learners().first() {
                    Some(learner) => Fit::Refused(format!(
                        "there is a learner already (node {learner}): promote or remove it first"
                    )),
                    None => Fit::Fits,
                },
            },
        },
        MemberChange::Promote { id } if table.is_voter(*id) => Fit::Done,
        MemberChange::Remove { id } => match table.standing(*id) {
            Standing::Removed => Fit::Done,
            Standing::Unknown => refused(MemberError::NotMember(*id)),
            Standing::Member(_) => table.change(change).map_or_else(refused, |_| Fit::Fits),
        },
        MemberChange::Promote { .. } => table.change(change).map_or_else(refused, |_| Fit::Fits),
    }
}

/// Whether the cluster can afford `change` to its members `table`, which
/// fits them, by what the leaders of the shards of node `node`, which
/// leads them all, know of the members (`shards`); see the
/// [module](self), 6. The error is the text of the refusal.
fn affordable(
    node: u64,
    table: &MemberTable,
    shards: &[ShardMembers],
    change: &MemberChange,
    max_backlog: u64,
) -> Result<(), String> {
    match change {
        MemberChange::Add { .. } => Ok(()),
        MemberChange::Promote { id } => {
            for (shard, members) in shards.iter().enumerate() {
                let follower = members.of(*id).and_then(|figures| figures.follower);
                let behind = members.behind(*id).unwrap_or(u64::MAX);
                let why = match follower {
                    Some(follower) if !follower.answers => "has not heard from it".to_owned(),
                    Some(follower) if !follower.replicating => {
                        "is still bringing it to where its log goes on".to_owned()
                    }
                    Some(_) if behind > max_backlog => format!("is {behind} entries behind"),
                    Some(_) => continue,
                    None => "has not heard from it".to_owned(),
                };
                return Err(format!("node {id} is not caught up: shard {shard} {why}"));
            }
            Ok(())
        }
        MemberChange::Remove { id } => {
            let voters = table.voters();
            let left: Vec<u64> = voters.into_iter().filter(|voter| voter != id).collect();
            let answers = |members: &ShardMembers, voter: u64| {
                voter == node
                    || members
                        .of(voter)
                        .and_then(|figures| figures.follower)
                        .is_some_and(|follower| follower.answers)
            };
            let answering = |members: &ShardMembers| {
                left.iter()
                    .filter(|voter| answers(members, **voter))
                    .count()
            };
            let fewest = shards.iter().map(answering).min().unwrap_or(0);
            if 2 * fewest > left.len() {
                return Ok(());
            }
            Err(format!(
                "removing node {id} would leave {} voters of which {fewest} {}: the cluster \
                 would stop",
                left.len(),
                if fewest == 1 { "answers" } else { "answer" }
            ))
        }
    }
}

/// The voter that node `node`, which leads every shard and is to be
/// removed, hands the first shard to: one that answers in every shard,
/// and of those the one that holds most of the log of the first.
fn successor(node: u64, table: &MemberTable, shards: &[ShardMembers]) -> Option<u64> {
    let follower = |members: &ShardMembers, voter: u64| {
        let follower = members.of(voter).and_then(|figures| figures.follower);
        follower.filter(|follower| follower.answers)
    };
    let voters = table.voters().into_iter().filter(|voter| *voter != node);
    let ready = voters.filter(|voter| {
        shards
            .iter()
            .all(|members| follower(members, *voter).is_some())
    });
    let first = shards.first()?;
    ready.max_by_key(|voter| follower(first, *voter).map(|follower| follower.matched))
}

fn try_again(out: &mut Vec<u8>, why: &str) {
    encode::error(out, &format!("TRYAGAIN {why}; nothing was done, try again"));
}

/// The reply of a node that does not lead the cluster, whose leader is
/// `leader` as far as it knows (0, or `node`, this node: it knows none).
fn not_leading(out: &mut Vec<u8>, leader: u64, node: u64) {
    if leader == 0 || leader == node {
        return try_again(out, "the cluster has no leader that serves it right now");
    }
    let text = format!(
        "READONLY Node {leader} leads the cluster; nothing was done, send the command there"
    );
    encode::error(out, &text);
}

/// A command that waits for its change; see *The reply that waits* in the
/// [module](self).
#[derive(Debug)]
struct Waiter {
    /// The thread the command came from, or `LOCAL`, and its reply slot.
    from: u16,
    ticket: Ticket,
    change: MemberChange,
    /// The term of the first shard in which the command was taken.
    term: u64,
    /// The first shard was seen to have applied the change.
    applied: bool,
}

/// How a command that waited ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Ended {
    /// `+OK`.
    Done,
    /// Without a reply: its connection is closed.
    Unknown,
}

/// The commands that wait for their change, on the thread of the first
/// shard.
#[derive(Debug, Default)]
pub(super) struct Changes {
    waiting: Vec<Waiter>,
}

impl Changes {
    /// `true` if no command waits.
    pub(super) fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    /// Looks at every command that waits, and gives those that end to
    /// `ended` with where their reply goes: the thread they came from (or
    /// `LOCAL`) and the reply slot.
    pub(super) fn settle(
        &mut self,
        replica: &Replica,
        node: &NodeStatus,
        mut ended: impl FnMut(u16, Ticket, Ended),
    ) {
        let group = replica.group();
        let leads = group.role() == Role::Leader;
        let table = replica.members();
        let everywhere = 1 + node.shards_with(table, FIRST) == node.shards() as usize;
        self.waiting.retain_mut(|waiter| {
            let end = if !leads || group.term() != waiter.term {
                Ended::Unknown
            } else if fit(table, &waiter.change) == Fit::Done {
                if !std::mem::replace(&mut waiter.applied, true) {
                    place("member-applied");
                }
                if !everywhere {
                    return true;
                }
                Ended::Done
            } else {
                return true;
            };
            ended(waiter.from, waiter.ticket, end);
            false
        });
    }
}

impl Replicated {
    /// A command that changes the members, on the thread of the first
    /// shard: `change`, asked for by thread `from` (or `LOCAL`) for the
    /// reply slot `ticket`. Returns the reply if there is one now; `None`
    /// if the command waits, to be ended by [`Changes::settle`]. See the
    /// [module](self) for the order of what is looked at.
    pub(super) fn member_change(
        &mut self,
        from: u16,
        ticket: Ticket,
        change: MemberChange,
    ) -> Option<Vec<u8>> {
        let mut out = Vec::new();
        let replica = &mut self.replica;
        let Some(node) = self.node.as_deref() else {
            try_again(&mut out, "the node has not said what it is yet");
            return Some(out);
        };
        debug_assert_eq!(replica.shard(), FIRST, "a change begins in the first shard");
        let id = replica.config().node.id;
        if replica.status() != ShardStatus::Serving {
            not_leading(&mut out, replica.leader(), id);
            return Some(out);
        }
        let table = replica.members().clone();
        let fit = fit(&table, &change);
        if let Fit::Refused(why) = &fit {
            encode::error(&mut out, &format!("ERR {why}"));
            return Some(out);
        }
        // What the other threads said at their last tick, and of the
        // first shard what its member knows now.
        let mut shards: Vec<ShardMembers> = (0..node.shards())
            .map(|shard| node.shard_members(shard).clone())
            .collect();
        let before = std::mem::take(&mut shards[FIRST as usize].figures);
        let connected = |id: u64| {
            let was = |figures: &MemberFigures| figures.id == id && figures.connected;
            before.iter().any(was)
        };
        describe(replica, &mut shards[FIRST as usize], connected);
        let with = shards.iter().filter(|shard| shard.table == table).count();
        let term = replica.group().term();
        let wait = |changes: &mut Changes| {
            changes.waiting.push(Waiter {
                from,
                ticket,
                change: change.clone(),
                term,
                applied: false,
            });
        };
        if fit == Fit::Done {
            if with == shards.len() {
                encode::simple_string(&mut out, "OK");
                return Some(out);
            }
            wait(&mut self.members);
            return None;
        }
        let in_progress = |epoch: u64, with: usize| {
            format!(
                "a change of the members is in progress (epoch {epoch}, {with} of {} shards)",
                shards.len()
            )
        };
        if replica.group().conf_pending() {
            try_again(&mut out, &in_progress(table.epoch() + 1, 0));
            return Some(out);
        }
        if with < shards.len() {
            try_again(&mut out, &in_progress(table.epoch(), with));
            return Some(out);
        }
        let leads = |(shard, members): (usize, &ShardMembers)| {
            shard == FIRST as usize
                || (members.last.is_some() && node.view.shard(shard as u32).serving)
        };
        let led = shards.iter().enumerate().filter(|shard| leads(*shard));
        let led = led.count();
        if led < shards.len() {
            let why = format!(
                "this node leads {led} of the {} shards right now",
                shards.len()
            );
            try_again(&mut out, &why);
            return Some(out);
        }
        let max_backlog = replica.config().max_backlog;
        if let Err(why) = affordable(id, &table, &shards, &change, max_backlog) {
            encode::error(&mut out, &format!("ERR {why}"));
            return Some(out);
        }
        if change == (MemberChange::Remove { id }) {
            match successor(id, &table, &shards) {
                Some(to) if replica.hand_over(to) => encode::error(
                    &mut out,
                    &format!(
                        "TRYAGAIN node {id} is handing leadership to node {to}; send the \
                         command there"
                    ),
                ),
                _ => try_again(&mut out, "no other voter is ready to lead"),
            }
            return Some(out);
        }
        place("member-propose");
        match replica.change_members(&change) {
            Ok(_) => {
                wait(&mut self.members);
                return None;
            }
            Err(ChangeError::NotRunning | ChangeError::Group(ConfError::NotLeader(_))) => {
                not_leading(&mut out, replica.leader(), id);
            }
            Err(ChangeError::Group(
                error @ (ConfError::Transferring
                | ConfError::NewTerm
                | ConfError::Pending
                | ConfError::Dropped),
            )) => try_again(&mut out, &format!("the change is not taken now: {error}")),
            Err(error) => encode::error(&mut out, &format!("ERR {error}")),
        }
        Some(out)
    }
}

#[cfg(test)]
mod tests;
