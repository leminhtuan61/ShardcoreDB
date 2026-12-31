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
//!    | `ADD` of an id far above the highest | `-ERR node id 5000 is more than 1000 above the highest id this cluster has had (3); the lowest free id is 4` |
//!    | `ADD` of an id that is not above the highest | `-ERR node id 3 is not above the highest id this cluster has had (4); ids are never reused. The lowest free id is 5` |
//!    | `ADD` at the address of a member | `-ERR the address is that of node 2` |
//!    | `ADD` at ports that do not exist, or that a member on the same host has | `-ERR node 4 at h:65535 needs the ports 65535 to 65536 with 2 threads, and the highest port is 65535`, `-ERR node 4 at h:7001 would take the ports 7001 to 7002, and node 1 at h:7000 has 7000 to 7001` |
//!    | `ADD` while there is a learner | `-ERR there is a learner already (node 4): promote or remove it first` |
//!    | `PROMOTE` of a voter | done already |
//!    | `PROMOTE` of a node that is not a member | `-ERR node 4 is not a learner` |
//!    | `REMOVE` of an id above every id there has been | `-ERR node 9 is not a member` |
//!    | `REMOVE` of any other id that is not a member | done already |
//!    | `REMOVE` of the only voter | `-ERR node 1 is the only member that votes` |
//!
//!    An id is spent when it is added, and ids only go up, so an id typed
//!    wrong takes every id below it with it: the step of [`ID_STEP`] is
//!    what a mistake can cost at most.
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
//! 6. **What the cluster cannot afford**, for `PROMOTE` and `REMOVE`. It
//!    is decided by answers that are newer than the command. What a leader
//!    knows of a member is otherwise up to an election timeout old, and a
//!    voter that died within it would still count: a removal that leans on
//!    it is confirmed by the node that leaves, and leaves voters of which
//!    no majority is there. So the command first has every shard of this
//!    node ask its members with a heartbeat ([`NodeStatus::ask_members`];
//!    the threads of the other shards do it at their next tick) and
//!    waits. It is decided as soon as the answers allow it in every
//!    shard, and refused when an election timeout has passed and they do
//!    not. A node can still die after it has answered: no rule can know.
//!    * `PROMOTE` of a learner that is not caught up in every shard: it
//!      has answered, the leader sends it entries as they come (it is not
//!      being sent a snapshot), and it is within
//!      [`ShardConfig::max_backlog`] entries of the end of the leader's
//!      log. `-ERR node 4 is not caught up: shard 1 is 5210 entries
//!      behind`. This is about availability only: a voter that is behind
//!      is safe, and the command may be sent again.
//!    * `REMOVE` that would leave voters of which no majority has
//!      answered: `-ERR removing node 3 would leave 2 voters of which 1
//!      answers: the cluster would stop`. And one that would leave
//!      voters of which no majority is caught up, as a learner has to
//!      be, in some shard: `-ERR removing node 3 would leave 2 voters of
//!      which 1 is caught up in shard 1: its writes would wait for the
//!      others`.
//!    * `REMOVE` of this node, which leads: the first shard is handed to
//!      the voter that has answered and is sent entries as they come in
//!      every shard, and holds most of the log of the first; the other
//!      shards follow it by the policy of the node, and the reply is
//!      `-TRYAGAIN node 2 is handing leadership to node 1; send the
//!      command there`.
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
//!   it if it was not;
//! * [`WAIT_TIMEOUTS`] election timeouts have passed since the command
//!   came: the same. A shard of this node that cannot follow the first
//!   while the first keeps its term would otherwise keep the client
//!   waiting without an end.
//!
//! A command that waits for the answers of the members (6) has proposed
//!   nothing: it is looked at in the same place, and decided or refused
//!   there.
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
//! [`NodeStatus::ask_members`]: crate::cluster::NodeStatus::ask_members
//! [`ShardConfig::max_backlog`]: shardcoredb_replication::shard::ShardConfig::max_backlog
//! [`Shard::change_members`]: shardcoredb_replication::shard::Shard::change_members
//! [`Body::Abort`]: crate::replies::Body::Abort

use shardcoredb_replication::group::{ConfError, Role};
use shardcoredb_replication::members::{
    MemberChange, MemberError, MemberTable, Standing, lowest_free,
};
use shardcoredb_replication::node::ShardStatus;
use shardcoredb_replication::shard::ChangeError;
use shardcoredb_resp::{Request, encode};

use super::{Replica, Replicated};
use crate::cluster::{MemberFigures, NodeStatus, Peer, ShardMembers, place};
use crate::command;
use crate::dispatch::Ticket;

/// The first shard, whose group is where a change of the cluster begins.
const FIRST: u32 = 0;

/// How far above the highest id the cluster has had the id of a node that
/// is added may be.
pub(in crate::dispatch) const ID_STEP: u64 = 1000;

/// The number of election timeouts after which a command that waits is
/// ended as one whose outcome is not known.
pub(in crate::dispatch) const WAIT_TIMEOUTS: u64 = 10;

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
        let has = "MEMBER has LIST, ADD, PROMOTE and REMOVE.";
        command::unknown_subcommand_of(out, sub, has);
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
///
/// `asked` is the last question to the members that the thread has passed
/// on to its group ([`asked`]): what the figures say of fresh answers is
/// about answers after it.
pub fn describe(
    replica: &Replica,
    members: &mut ShardMembers,
    asked: u64,
    connected: impl Fn(u64) -> bool,
) {
    members.asked = asked;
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

/// Says what the first shard of the node has of its members, and with it
/// what the node says of the cluster, before a client is told that a
/// change is made: the thread of the first shard says both by itself when
/// it next looks, which is after the reply is on its way. `MEMBER LIST`
/// and `INFO` on any thread of the node, asked after the `+OK`, then have
/// the change; the other shards have said theirs, or there would be no
/// `+OK`.
fn say_first(replica: &Replica, node: &NodeStatus) {
    node.set_members(replica.members());
    let asked = node.members_asked();
    node.publish_members(FIRST, |members| {
        // The connections are the thread's to know: as it said last.
        let before = std::mem::take(&mut members.figures);
        let connected = |id: u64| {
            let was = |figures: &MemberFigures| figures.id == id && figures.connected;
            before.iter().any(was)
        };
        describe(replica, members, asked, connected);
    });
}

/// Has the group of a shard ask its members to answer now, if a `MEMBER`
/// command has asked for that since the thread last looked
/// ([`NodeStatus::ask_members`]); `seen` is what the thread has passed on
/// so far. For the thread of a shard other than the first, once per tick
/// and before [`describe`].
pub fn asked(replica: &mut Replica, node: &NodeStatus, seen: &mut u64) {
    let asked = node.members_asked();
    if asked != *seen {
        *seen = asked;
        replica.ask_members();
    }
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

/// What the members `table` say to `change` on a node of `threads`
/// threads; see the [module](self), 2.
fn fit(table: &MemberTable, change: &MemberChange, threads: u32) -> Fit {
    let refused = |error: MemberError| Fit::Refused(error.to_string());
    match change {
        MemberChange::Add { id, address } => match table.get(*id) {
            Some(member) if member.address == *address => Fit::Done,
            Some(_) => Fit::Refused(format!("node {id} is a member at another address")),
            None => {
                let highest = table.highest_id();
                if *id > highest.saturating_add(ID_STEP) {
                    let free = lowest_free(highest).map_or_else(
                        || "no id is free".to_owned(),
                        |free| format!("the lowest free id is {free}"),
                    );
                    return Fit::Refused(format!(
                        "node id {id} is more than {ID_STEP} above the highest id this cluster \
                         has had ({highest}); {free}"
                    ));
                }
                if let Err(error) = table.change(change) {
                    return refused(error);
                }
                if let Err(why) = ports(table, *id, address, threads) {
                    return Fit::Refused(why);
                }
                match table.learners().first() {
                    Some(learner) => Fit::Refused(format!(
                        "there is a learner already (node {learner}): promote or remove it first"
                    )),
                    None => Fit::Fits,
                }
            }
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

/// The ports that node `id` at `address` takes with `threads` threads,
/// as a start checks those of `--peers`: thread `i` is reached at the
/// port of the address plus `i`, so the range has to end at 65535 or
/// below and to be apart from that of every member on the same host.
fn ports(table: &MemberTable, id: u64, address: &str, threads: u32) -> Result<(), String> {
    let Ok(new) = Peer::at(id, address) else {
        // Not an address that a node is dialled at; `parse` lets none
        // through.
        return Ok(());
    };
    let last = |peer: &Peer| u64::from(peer.port) + u64::from(threads.max(1)) - 1;
    let (first, end) = (u64::from(new.port), last(&new));
    if end > u64::from(u16::MAX) {
        return Err(format!(
            "node {id} at {address} needs the ports {first} to {end} with {threads} threads, \
             and the highest port is 65535"
        ));
    }
    for member in table.members() {
        let Ok(other) = Peer::at(member.id, &member.address) else {
            continue;
        };
        if other.host == new.host && u64::from(other.port) <= end && first <= last(&other) {
            return Err(format!(
                "node {id} at {address} would take the ports {first} to {end}, and node {} at \
                 {} has {} to {}",
                member.id,
                member.address,
                other.port,
                last(&other)
            ));
        }
    }
    Ok(())
}

/// What a leader knows of member `id` in a shard, if the member has
/// answered since the members were last asked; this node itself has.
fn fresh(members: &ShardMembers, id: u64) -> Option<shardcoredb_replication::group::Follower> {
    let follower = members.of(id).and_then(|figures| figures.follower);
    follower.filter(|follower| follower.fresh)
}

/// Whether member `id` is caught up in a shard, as a learner has to be
/// before it votes: it has answered since the members were asked, the
/// leader sends it entries as they come, and it is within `max_backlog`
/// entries of the end of the leader's log. The error is what is missing.
fn caught_up(members: &ShardMembers, id: u64, max_backlog: u64) -> Result<(), String> {
    let behind = members.behind(id).unwrap_or(u64::MAX);
    match fresh(members, id) {
        None => Err("has not heard from it".to_owned()),
        Some(follower) if !follower.replicating => {
            Err("is still bringing it to where its log goes on".to_owned())
        }
        Some(_) if behind > max_backlog => Err(format!("is {behind} entries behind")),
        Some(_) => Ok(()),
    }
}

/// Whether the cluster can afford `change` to its members `table`, which
/// fits them, by what the leaders of the shards of node `node`, which
/// leads them all, know of the members since they were asked (`shards`);
/// see the [module](self), 6. The error is the text of the refusal.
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
                if let Err(why) = caught_up(members, *id, max_backlog) {
                    return Err(format!("node {id} is not caught up: shard {shard} {why}"));
                }
            }
            Ok(())
        }
        MemberChange::Remove { id } => {
            let voters = table.voters();
            let left: Vec<u64> = voters.into_iter().filter(|voter| voter != id).collect();
            let count = |counts: &dyn Fn(u64) -> bool| {
                left.iter()
                    .filter(|voter| **voter == node || counts(**voter))
                    .count()
            };
            let answering =
                |members: &ShardMembers| count(&|voter| fresh(members, voter).is_some());
            let fewest = shards.iter().map(answering).min().unwrap_or(0);
            if 2 * fewest <= left.len() {
                return Err(format!(
                    "removing node {id} would leave {} voters of which {fewest} {}: the \
                     cluster would stop",
                    left.len(),
                    if fewest == 1 { "answers" } else { "answer" }
                ));
            }
            // They answer; a majority of them also has to hold the log.
            for (shard, members) in shards.iter().enumerate() {
                let ready = count(&|voter| caught_up(members, voter, max_backlog).is_ok());
                if 2 * ready <= left.len() {
                    return Err(format!(
                        "removing node {id} would leave {} voters of which {ready} {} caught \
                         up in shard {shard}: its writes would wait for the others",
                        left.len(),
                        if ready == 1 { "is" } else { "are" }
                    ));
                }
            }
            Ok(())
        }
    }
}

/// The voter that node `node`, which leads every shard and is to be
/// removed, hands the first shard to: one that has answered since the
/// members were asked and is sent entries as they come, in every shard,
/// and of those the one that holds most of the log of the first.
fn successor(node: u64, table: &MemberTable, shards: &[ShardMembers]) -> Option<u64> {
    let follower = |members: &ShardMembers, voter: u64| {
        fresh(members, voter).filter(|follower| follower.replicating)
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

/// A command that waits; see *The reply that waits* in the
/// [module](self).
#[derive(Debug)]
struct Waiter {
    /// The thread the command came from, or `LOCAL`, and its reply slot.
    from: u16,
    ticket: Ticket,
    change: MemberChange,
    /// The term of the first shard in which the command was taken.
    term: u64,
    /// The tick of the first shard's member at which it was taken.
    began: u64,
    /// It has proposed nothing yet and waits for the answers of the
    /// members to this question ([`NodeStatus::ask_members`]).
    asked: Option<u64>,
    /// The first shard was seen to have applied the change.
    applied: bool,
}

/// How a command that waited ends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Ended {
    /// With this reply.
    Reply(Vec<u8>),
    /// Without a reply: its connection is closed.
    Unknown,
}

/// The commands that wait, on the thread of the first shard.
#[derive(Debug, Default)]
pub(super) struct Changes {
    waiting: Vec<Waiter>,
}

impl Changes {
    /// `true` if no command waits.
    pub(super) fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }
}

/// What is done with a command that changes the members.
#[derive(Debug)]
enum Step {
    /// It is answered.
    Reply(Vec<u8>),
    /// Its change was proposed, or is made and not in every shard yet: it
    /// waits for that.
    Made,
    /// It waits for the answers of the members to this question.
    Ask(u64),
}

impl Replicated {
    /// A command that changes the members, on the thread of the first
    /// shard: `change`, asked for by thread `from` (or `LOCAL`) for the
    /// reply slot `ticket`. Returns the reply if there is one now; `None`
    /// if the command waits, to be ended by
    /// [`settle_changes`](Self::settle_changes). See the [module](self)
    /// for the order of what is looked at.
    pub(super) fn member_change(
        &mut self,
        from: u16,
        ticket: Ticket,
        change: MemberChange,
    ) -> Option<Vec<u8>> {
        let asked = match self.decide(&change, None) {
            Step::Reply(out) => return Some(out),
            Step::Made => None,
            Step::Ask(asked) => Some(asked),
        };
        let group = self.replica.group();
        self.members.waiting.push(Waiter {
            from,
            ticket,
            change,
            term: group.term(),
            began: group.ticks(),
            asked,
            applied: false,
        });
        None
    }

    /// Looks at every command that waits, and gives those that end to
    /// `ended` with where their reply goes: the thread they came from (or
    /// `LOCAL`) and the reply slot.
    pub(super) fn settle_changes(&mut self, mut ended: impl FnMut(u16, Ticket, Ended)) {
        let Some(node) = self.node.clone() else {
            return;
        };
        let timeout = self.replica.config().node.election_ticks as u64;
        for mut waiter in std::mem::take(&mut self.members.waiting) {
            let group = self.replica.group();
            let age = group.ticks().saturating_sub(waiter.began);
            if let Some(asked) = waiter.asked {
                // Nothing was proposed: it is decided now, or says why not.
                match self.decide(&waiter.change, Some((asked, age >= timeout))) {
                    Step::Reply(out) => {
                        ended(waiter.from, waiter.ticket, Ended::Reply(out));
                        continue;
                    }
                    Step::Ask(_) => {
                        self.members.waiting.push(waiter);
                        continue;
                    }
                    Step::Made => {
                        waiter.asked = None;
                        waiter.term = self.replica.group().term();
                    }
                }
            }
            let group = self.replica.group();
            let table = self.replica.members();
            let lost = group.role() != Role::Leader || group.term() != waiter.term;
            if lost || age > WAIT_TIMEOUTS * timeout {
                ended(waiter.from, waiter.ticket, Ended::Unknown);
                continue;
            }
            if fit(table, &waiter.change, node.shards()) == Fit::Done {
                if !std::mem::replace(&mut waiter.applied, true) {
                    place("member-applied");
                }
                if 1 + node.shards_with(table, FIRST) == node.shards() as usize {
                    say_first(&self.replica, &node);
                    ended(
                        waiter.from,
                        waiter.ticket,
                        Ended::Reply(b"+OK\r\n".to_vec()),
                    );
                    continue;
                }
            }
            self.members.waiting.push(waiter);
        }
    }

    /// What is done with `change` now. `asked` is `None` for a command
    /// that has just come; for one that waits for the answers of the
    /// members, the question it asked and whether an election timeout has
    /// passed since.
    fn decide(&mut self, change: &MemberChange, asked: Option<(u64, bool)>) -> Step {
        let mut out = Vec::new();
        let replica = &mut self.replica;
        let Some(node) = self.node.as_deref() else {
            try_again(&mut out, "the node has not said what it is yet");
            return Step::Reply(out);
        };
        debug_assert_eq!(replica.shard(), FIRST, "a change begins in the first shard");
        let id = replica.config().node.id;
        if replica.status() != ShardStatus::Serving {
            not_leading(&mut out, replica.leader(), id);
            return Step::Reply(out);
        }
        let table = replica.members().clone();
        let fit = fit(&table, change, node.shards());
        if let Fit::Refused(why) = &fit {
            encode::error(&mut out, &format!("ERR {why}"));
            return Step::Reply(out);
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
        let now = node.members_asked();
        describe(replica, &mut shards[FIRST as usize], now, connected);
        let with = shards.iter().filter(|shard| shard.table == table).count();
        if fit == Fit::Done {
            if with == shards.len() {
                say_first(replica, node);
                encode::simple_string(&mut out, "OK");
                return Step::Reply(out);
            }
            return Step::Made;
        }
        let in_progress = |epoch: u64, with: usize| {
            format!(
                "a change of the members is in progress (epoch {epoch}, {with} of {} shards)",
                shards.len()
            )
        };
        if replica.group().conf_pending() {
            try_again(&mut out, &in_progress(table.epoch() + 1, 0));
            return Step::Reply(out);
        }
        if with < shards.len() {
            try_again(&mut out, &in_progress(table.epoch(), with));
            return Step::Reply(out);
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
            return Step::Reply(out);
        }
        if !matches!(change, MemberChange::Add { .. }) {
            // By answers that are newer than the command.
            let Some((asked, expired)) = asked else {
                let asked = node.ask_members();
                replica.ask_members();
                return Step::Ask(asked);
            };
            // A shard whose thread has not passed the question on yet
            // knows of nobody but this node.
            for members in shards.iter_mut().filter(|members| members.asked < asked) {
                for figures in members.figures.iter_mut().filter(|of| of.id != id) {
                    if let Some(follower) = &mut figures.follower {
                        follower.fresh = false;
                    }
                }
            }
            let max_backlog = replica.config().max_backlog;
            if let Err(why) = affordable(id, &table, &shards, change, max_backlog) {
                if !expired {
                    return Step::Ask(asked);
                }
                encode::error(&mut out, &format!("ERR {why}"));
                return Step::Reply(out);
            }
            if *change == (MemberChange::Remove { id }) {
                match successor(id, &table, &shards) {
                    Some(to) if replica.hand_over(to) => encode::error(
                        &mut out,
                        &format!(
                            "TRYAGAIN node {id} is handing leadership to node {to}; send the \
                             command there"
                        ),
                    ),
                    None if !expired => return Step::Ask(asked),
                    _ => try_again(&mut out, "no other voter is ready to lead"),
                }
                return Step::Reply(out);
            }
        }
        place("member-propose");
        match replica.change_members(change) {
            Ok(_) => return Step::Made,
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
        Step::Reply(out)
    }
}

#[cfg(test)]
mod tests;
