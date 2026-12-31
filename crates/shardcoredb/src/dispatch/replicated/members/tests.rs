use std::sync::Arc;

use shardcoredb_replication::group::{Follower, silent};
use shardcoredb_replication::node::{NodeConfig, ShardState};
use shardcoredb_replication::shard::{Output, Shard, ShardConfig};
use shardcoredb_resp::{Parsed, Parser};

use super::super::LOCAL;
use super::*;
use crate::dispatch::Dispatcher;
use crate::dispatch::tests::Recording;
use crate::replies::{Body, ReplyQueue};

const NOW_MS: u64 = 1_700_000_000_000;
/// The one connection of these tests.
const CONN: u32 = 7;

fn asked(argv: &[&str]) -> Result<Asked, String> {
    let argv: Vec<&[u8]> = argv.iter().map(|arg| arg.as_bytes()).collect();
    let mut raw = Vec::new();
    encode::command(&mut raw, &argv);
    let mut parser = Parser::new();
    let Ok(Parsed::Request(request)) = parser.parse(&raw) else {
        panic!("incomplete request");
    };
    let mut out = Vec::new();
    parse(request, &mut out).ok_or_else(|| String::from_utf8(out).unwrap())
}

fn add(id: u64, address: &str) -> MemberChange {
    MemberChange::Add {
        id,
        address: address.to_owned(),
    }
}

#[test]
fn a_command_is_read_or_says_what_is_wrong_with_it() {
    assert_eq!(asked(&["MEMBER", "list"]), Ok(Asked::List));
    assert_eq!(
        asked(&["member", "ADD", "4", "Node-4.example:7030"]),
        Ok(Asked::Change(add(4, "node-4.example:7030")))
    );
    assert_eq!(
        asked(&["MEMBER", "add", "5", "[::1]:7040"]),
        Ok(Asked::Change(add(5, "[::1]:7040")))
    );
    assert_eq!(
        asked(&["MEMBER", "Promote", "4"]),
        Ok(Asked::Change(MemberChange::Promote { id: 4 }))
    );
    assert_eq!(
        asked(&["MEMBER", "REMOVE", "3"]),
        Ok(Asked::Change(MemberChange::Remove { id: 3 }))
    );

    let refused = |argv: &[&str], with: &str| {
        let error = asked(argv).unwrap_err();
        assert!(error.starts_with(with), "{argv:?}: {error}");
        assert!(error.ends_with("\r\n"), "{error:?}");
    };
    refused(
        &["MEMBER"],
        "-ERR wrong number of arguments for 'member' command",
    );
    refused(
        &["MEMBER", "DEMOTE", "3"],
        "-ERR unknown subcommand 'DEMOTE'. MEMBER has LIST, ADD, PROMOTE and REMOVE.",
    );
    for (argv, name) in [
        (&["MEMBER", "LIST", "all"][..], "list"),
        (&["MEMBER", "ADD", "4"], "add"),
        (&["MEMBER", "ADD", "4", "a:1", "voter"], "add"),
        (&["MEMBER", "PROMOTE"], "promote"),
        (&["MEMBER", "REMOVE", "3", "now"], "remove"),
    ] {
        refused(
            argv,
            &format!("-ERR wrong number of arguments for 'member|{name}' command"),
        );
    }
    for id in ["0", "four", "-1", "1.5", ""] {
        refused(
            &["MEMBER", "REMOVE", id],
            "-ERR the id of a node is a number, 1 or higher",
        );
        refused(
            &["MEMBER", "ADD", id, "a:1"],
            "-ERR the id of a node is a number, 1 or higher",
        );
    }
    for address in ["nowhere", "a:0", "a:70000", ":7000", "a b:1"] {
        refused(
            &["MEMBER", "ADD", "4", address],
            "-ERR the address of a node is <host>:<port>",
        );
    }
}

/// Voters 1, 2 and 3 at `10.0.0.<id>:7000`, after node 4 was added and
/// removed: the highest id is 4.
fn three() -> MemberTable {
    let table = MemberTable::default();
    let table = table.change(&add(1, "10.0.0.1:7000")).unwrap();
    let mut table = table.change(&MemberChange::Promote { id: 1 }).unwrap();
    for id in [2, 3] {
        table = table
            .change(&add(id, &format!("10.0.0.{id}:7000")))
            .unwrap();
        table = table.change(&MemberChange::Promote { id }).unwrap();
    }
    let table = table.change(&add(4, "10.0.0.4:7000")).unwrap();
    table.change(&MemberChange::Remove { id: 4 }).unwrap()
}

#[test]
fn the_members_say_what_is_done_what_fits_and_what_does_not() {
    let table = three();
    let refused = |text: &str| Fit::Refused(text.to_owned());
    let (promote, remove) = (
        |id| MemberChange::Promote { id },
        |id| MemberChange::Remove { id },
    );

    assert_eq!(fit(&table, &add(5, "10.0.0.5:7000"), 2), Fit::Fits);
    assert_eq!(fit(&table, &add(9, "10.0.0.5:7000"), 2), Fit::Fits);
    assert_eq!(fit(&table, &add(2, "10.0.0.2:7000"), 2), Fit::Done);
    assert_eq!(
        fit(&table, &add(2, "10.0.0.9:7000"), 2),
        refused("node 2 is a member at another address")
    );
    // An id far above the highest: a mistake would spend every id below
    // it. The highest that is taken, and the one above it.
    assert_eq!(fit(&table, &add(1004, "10.0.0.5:7000"), 2), Fit::Fits);
    assert_eq!(
        fit(&table, &add(1005, "10.0.0.5:7000"), 2),
        refused(
            "node id 1005 is more than 1000 above the highest id this cluster has had (4); \
             the lowest free id is 5"
        )
    );
    let last = fit(&table, &add(u64::MAX, "10.0.0.5:7000"), 2);
    assert!(
        matches!(&last, Fit::Refused(why) if why.starts_with("node id 18446744073709551615 is more than 1000 above")),
        "{last:?}"
    );
    // The ports of its threads: they exist, and no member on the same
    // host has one of them.
    assert_eq!(fit(&table, &add(5, "10.0.0.5:65534"), 2), Fit::Fits);
    assert_eq!(
        fit(&table, &add(5, "10.0.0.5:65535"), 2),
        refused(
            "node 5 at 10.0.0.5:65535 needs the ports 65535 to 65536 with 2 threads, and the \
             highest port is 65535"
        )
    );
    assert_eq!(fit(&table, &add(5, "10.0.0.5:65535"), 1), Fit::Fits);
    for (address, takes) in [
        ("10.0.0.2:7001", "7001 to 7002"),
        ("10.0.0.2:6999", "6999 to 7000"),
    ] {
        assert_eq!(
            fit(&table, &add(5, address), 2),
            refused(&format!(
                "node 5 at {address} would take the ports {takes}, and node 2 at 10.0.0.2:7000 \
                 has 7000 to 7001"
            ))
        );
        assert_eq!(fit(&table, &add(5, address), 1), Fit::Fits);
    }
    assert_eq!(fit(&table, &add(5, "10.0.0.2:7002"), 2), Fit::Fits);
    assert_eq!(
        fit(&table, &add(5, "10.0.0.3:7001"), 3),
        refused(
            "node 5 at 10.0.0.3:7001 would take the ports 7001 to 7003, and node 3 at 10.0.0.3:7000 \
         has 7000 to 7002"
        )
    );
    // The id of a node that was removed, whatever the address.
    for address in ["10.0.0.4:7000", "10.0.0.9:7000", "10.0.0.2:7000"] {
        assert_eq!(
            fit(&table, &add(4, address), 2),
            refused(
                "node id 4 is not above the highest id this cluster has had (4); ids are never \
                 reused. The lowest free id is 5"
            )
        );
    }
    assert_eq!(
        fit(&table, &add(5, "10.0.0.2:7000"), 2),
        refused("the address is that of node 2")
    );

    assert_eq!(fit(&table, &promote(2), 2), Fit::Done);
    assert_eq!(
        fit(&table, &promote(4), 2),
        refused("node 4 is not a learner")
    );
    assert_eq!(
        fit(&table, &promote(9), 2),
        refused("node 9 is not a learner")
    );

    assert_eq!(fit(&table, &remove(3), 2), Fit::Fits);
    assert_eq!(fit(&table, &remove(4), 2), Fit::Done);
    assert_eq!(
        fit(&table, &remove(5), 2),
        refused("node 5 is not a member")
    );
    assert_eq!(
        fit(&table, &remove(9), 2),
        refused("node 9 is not a member")
    );

    // With a learner.
    let learning = table.change(&add(5, "10.0.0.5:7000")).unwrap();
    assert_eq!(fit(&learning, &add(5, "10.0.0.5:7000"), 2), Fit::Done);
    assert_eq!(
        fit(&learning, &add(6, "10.0.0.6:7000"), 2),
        refused("there is a learner already (node 5): promote or remove it first")
    );
    // What is wrong with the node that is to be added comes first.
    assert_eq!(
        fit(&learning, &add(6, "10.0.0.1:7000"), 2),
        refused("the address is that of node 1")
    );
    assert_eq!(fit(&learning, &promote(5), 2), Fit::Fits);
    assert_eq!(fit(&learning, &remove(5), 2), Fit::Fits);
    assert_eq!(
        fit(&learning, &remove(6), 2),
        refused("node 6 is not a member")
    );

    // Down to one voter, which stays.
    let two = table.change(&remove(3)).unwrap();
    let one = two.change(&remove(2)).unwrap();
    assert_eq!(fit(&two, &remove(1), 2), Fit::Fits);
    assert_eq!(
        fit(&one, &remove(1), 2),
        refused("node 1 is the only member that votes")
    );
    assert_eq!(fit(&one, &remove(2), 2), Fit::Done);
}

/// What the leader of a shard, node 1, says of the members `table` when
/// the end of its log is `last` and each other member has what `of` says:
/// the entry it is known to hold, whether it is sent entries as they come,
/// and whether it has answered since the members were asked.
fn shard(table: &MemberTable, last: u64, of: &[(u64, u64, bool, bool)]) -> ShardMembers {
    let figures = |member: &shardcoredb_replication::members::Member| {
        let known = of.iter().find(|(id, ..)| *id == member.id);
        let follower = |(_, matched, replicating, answers): &(u64, u64, bool, bool)| Follower {
            matched: *matched,
            replicating: *replicating,
            answers: *answers,
            fresh: *answers,
        };
        MemberFigures {
            id: member.id,
            connected: true,
            follower: match member.id {
                1 => Some(Follower {
                    matched: last,
                    replicating: true,
                    answers: true,
                    fresh: true,
                }),
                _ => known.map(follower),
            },
        }
    };
    ShardMembers {
        table: table.clone(),
        version: 1,
        diverged: false,
        asked: 0,
        last: Some(last),
        figures: table.members().iter().map(figures).collect(),
    }
}

#[test]
fn a_learner_is_promoted_when_every_shard_has_brought_it_up() {
    let table = three().change(&add(5, "10.0.0.5:7000")).unwrap();
    let promote = MemberChange::Promote { id: 5 };
    let up = (5, 9_000, true, true);
    let afford = |shards: &[ShardMembers]| affordable(1, &table, shards, &promote, 4096);

    let both = [shard(&table, 9_000, &[up]), shard(&table, 9_000, &[up])];
    assert_eq!(afford(&both), Ok(()));
    // Within what a member may be behind, and one entry beyond it.
    let near = [
        shard(&table, 9_000, &[up]),
        shard(&table, 9_000 + 4096, &[up]),
    ];
    assert_eq!(afford(&near), Ok(()));
    let far = [
        shard(&table, 9_000, &[up]),
        shard(&table, 9_000 + 5210, &[up]),
    ];
    assert_eq!(
        afford(&far),
        Err("node 5 is not caught up: shard 1 is 5210 entries behind".to_owned())
    );
    // It is sent a snapshot, or the leader is looking for the end of its
    // log: where it has got to says nothing yet.
    let loading = [
        shard(&table, 9_000, &[up]),
        shard(&table, 9_000, &[(5, 9_000, false, true)]),
    ];
    let error = afford(&loading).unwrap_err();
    assert!(
        error.starts_with("node 5 is not caught up: shard 1 is still bringing it"),
        "{error}"
    );
    for silent in [
        shard(&table, 9_000, &[(5, 9_000, true, false)]),
        shard(&table, 9_000, &[]),
    ] {
        assert_eq!(
            afford(&[silent, shard(&table, 9_000, &[up])]),
            Err("node 5 is not caught up: shard 0 has not heard from it".to_owned())
        );
    }
    // Adding costs nothing.
    assert_eq!(
        affordable(1, &three(), &[], &add(5, "10.0.0.5:7000"), 4096),
        Ok(())
    );
}

#[test]
fn a_removal_is_refused_if_no_majority_of_the_voters_it_leaves_answers() {
    let table = three();
    let remove = |id| MemberChange::Remove { id };
    let afford = |shards: &[ShardMembers], id| affordable(1, &table, shards, &remove(id), 4096);
    let (here, gone) = (|id| (id, 100, true, true), |id| (id, 100, false, false));

    // All three answer: any of them can go, the node that leads included.
    let all = [shard(&table, 100, &[here(2), here(3)])];
    for id in [1, 2, 3] {
        assert_eq!(afford(&all, id), Ok(()));
    }
    // Node 3 is down. It can be removed; a node that answers cannot.
    let down = [shard(&table, 100, &[here(2), gone(3)])];
    assert_eq!(afford(&down, 3), Ok(()));
    for id in [1, 2] {
        assert_eq!(
            afford(&down, id),
            Err(format!(
                "removing node {id} would leave 2 voters of which 1 answers: the cluster would \
                 stop"
            ))
        );
    }
    // A voter answers if it does in every shard.
    let one = [
        shard(&table, 100, &[here(2), here(3)]),
        shard(&table, 100, &[here(2), gone(3)]),
    ];
    assert_eq!(afford(&one, 3), Ok(()));
    assert!(afford(&one, 2).is_err());
    // A learner neither counts nor is missed.
    let learning = table.change(&add(5, "10.0.0.5:7000")).unwrap();
    let shards = [shard(&learning, 100, &[here(2), gone(3), here(5)])];
    assert_eq!(affordable(1, &learning, &shards, &remove(5), 4096), Ok(()));
    assert!(affordable(1, &learning, &shards, &remove(2), 4096).is_err());
    // Two voters of which the other is down: nothing is left that answers.
    let two = table.change(&remove(3)).unwrap();
    let shards = [shard(&two, 100, &[gone(2)])];
    assert_eq!(
        affordable(1, &two, &shards, &remove(1), 4096),
        Err(
            "removing node 1 would leave 1 voters of which 0 answer: the cluster would stop".into()
        )
    );
    assert_eq!(affordable(1, &two, &shards, &remove(2), 4096), Ok(()));

    // The voters that stay answer, and no majority of them holds the
    // log: node 3 is being sent a snapshot, or is far behind, in a shard.
    let wait = |ready: &str, shard: usize| {
        Err(format!(
            "removing node 2 would leave 2 voters of which {ready} caught up in shard {shard}: \
             its writes would wait for the others"
        ))
    };
    let loading = [
        shard(&table, 100, &[here(2), here(3)]),
        shard(&table, 100, &[here(2), (3, 100, false, true)]),
    ];
    assert_eq!(afford(&loading, 2), wait("1 is", 1));
    assert_eq!(afford(&loading, 3), Ok(()));
    let behind = [shard(
        &table,
        100 + 4097,
        &[(2, 100 + 4097, true, true), here(3)],
    )];
    assert_eq!(afford(&behind, 2), wait("1 is", 0));
    let near = [shard(
        &table,
        100 + 4096,
        &[(2, 100 + 4096, true, true), here(3)],
    )];
    assert_eq!(afford(&near, 2), Ok(()));
    // Of four that stay, three have to.
    let five = table.change(&add(5, "10.0.0.5:7000")).unwrap();
    let five = five.change(&MemberChange::Promote { id: 5 }).unwrap();
    let five = five.change(&add(6, "10.0.0.6:7000")).unwrap();
    let five = five.change(&MemberChange::Promote { id: 6 }).unwrap();
    let slow = |id| (id, 100, false, true);
    let shards = [shard(&five, 100, &[here(2), here(3), slow(5), slow(6)])];
    assert_eq!(
        affordable(1, &five, &shards, &remove(2), 4096),
        Err(
            "removing node 2 would leave 4 voters of which 2 are caught up in shard 0: its \
             writes would wait for the others"
                .into()
        )
    );
    assert_eq!(affordable(1, &five, &shards, &remove(6), 4096), Ok(()));
}

#[test]
fn leadership_goes_to_a_voter_that_answers_and_holds_most_of_the_log() {
    let table = three().change(&add(5, "10.0.0.5:7000")).unwrap();
    let of = |shards: &[ShardMembers]| successor(1, &table, shards);
    let all = [shard(
        &table,
        100,
        &[
            (2, 90, true, true),
            (3, 100, true, true),
            (5, 100, true, true),
        ],
    )];
    assert_eq!(of(&all), Some(3));
    // Not a voter that is silent in a shard, however much it holds, nor
    // one that is being brought to where its log goes on.
    let silent = [
        shard(&table, 100, &[(2, 90, true, true), (3, 100, true, true)]),
        shard(&table, 100, &[(2, 100, true, true), (3, 100, true, false)]),
    ];
    assert_eq!(of(&silent), Some(2));
    let loading = [
        shard(&table, 100, &[(2, 90, true, true), (3, 100, true, true)]),
        shard(&table, 100, &[(2, 100, true, true), (3, 100, false, true)]),
    ];
    assert_eq!(of(&loading), Some(2));
    // Never a learner, and nobody if no voter answers.
    let none = [shard(&table, 100, &[(5, 100, true, true)])];
    assert_eq!(of(&none), None);
}

/// A node that is alone in its cluster, node 1, with a thread per shard
/// that all serve, and a client on one of them.
struct Node {
    threads: Vec<Dispatcher<Recording>>,
    status: Arc<NodeStatus>,
    queue: ReplyQueue,
    /// Per thread: the last question to the members it has passed on.
    asked: Vec<u64>,
    /// What the node said of its members at the moment each `+OK`
    /// reached the connection: the lines of `MEMBER LIST`, and `INFO`.
    at_ok: Vec<(Vec<String>, String)>,
}

/// Completes a reply slot of the connection, and keeps what the node
/// says of its members if the reply is `+OK`.
fn complete(
    queue: &mut ReplyQueue,
    status: &NodeStatus,
    at_ok: &mut Vec<(Vec<String>, String)>,
    ticket: Ticket,
    body: Body<'_>,
) {
    assert_eq!(ticket.conn, CONN);
    if matches!(&body, Body::Bytes(reply) if *reply == OK.as_bytes()) {
        let mut info = String::new();
        status.info_section(&mut info);
        at_ok.push((status.member_lines(), info));
    }
    queue.complete(ticket.slot, body);
}

impl Node {
    fn new(shards: usize) -> Self {
        let status = Arc::new(NodeStatus::new(1, 1, shards as u32));
        let thread = |shard: usize| {
            let node = NodeConfig::new(1, &[1], shards as u32);
            let config = ShardConfig::new(node, shard as u32);
            let (mut replica, start) = Shard::open(config, None, &[], &silent()).unwrap();
            replica.wal_synced(start.segment, start.end);
            let mut dispatcher = Dispatcher::new(shard, shards, Recording::default());
            dispatcher.replicate(replica);
            dispatcher.set_node(Arc::clone(&status));
            dispatcher
        };
        let mut node = Self {
            threads: (0..shards).map(thread).collect(),
            status,
            queue: ReplyQueue::new(),
            asked: vec![0; shards],
            at_ok: Vec::new(),
        };
        for _ in 0..2000 {
            if node.status.view.report().shards_served as usize == shards {
                return node;
            }
            node.round();
        }
        panic!("the node does not come to serve every shard");
    }

    /// The end of an iteration of thread `thread`, with what its loop does
    /// around it: the log is synced, and the thread says what its shard
    /// is.
    fn finish(&mut self, thread: usize) {
        let dispatcher = &mut self.threads[thread];
        let mut out = Output::new();
        let (queue, status, at_ok) = (&mut self.queue, &*self.status, &mut self.at_ok);
        dispatcher
            .finish_iteration(NOW_MS, &mut out, |ticket, body| {
                complete(queue, status, at_ok, ticket, body);
            })
            .unwrap();
        let (segment, end) = (out.wal_segment, out.wal_end());
        let replica = dispatcher.replica_mut().unwrap();
        replica.wal_synced(segment, end);
        let group = replica.group();
        let state = ShardState {
            leader: group.leader(),
            term: group.term(),
            led: group.role() == Role::Leader,
            serving: replica.status() == ShardStatus::Serving,
        };
        self.status.view.publish(thread as u32, state);
        let replica = self.threads[thread].replica().unwrap();
        let asked = self.asked[thread];
        (self.status).publish_members(thread as u32, |members| {
            describe(replica, members, asked, |_| false);
        });
    }

    /// Hands what thread `from` has for thread `to` over.
    fn pass(&mut self, from: usize, to: usize) {
        let mut batch = std::mem::take(self.threads[from].outgoing_mut(to));
        let (queue, status, at_ok) = (&mut self.queue, &*self.status, &mut self.at_ok);
        self.threads[to].receive(from, &mut batch, |ticket, body| {
            complete(queue, status, at_ok, ticket, body);
        });
    }

    /// A tick and an iteration of every thread, and what they have for
    /// each other.
    fn round(&mut self) {
        for thread in 0..self.threads.len() {
            let replica = self.threads[thread].replica_mut().unwrap();
            if thread != 0 {
                super::asked(replica, &self.status, &mut self.asked[thread]);
            }
            replica.tick(&self.status.view);
            self.finish(thread);
        }
        for from in 0..self.threads.len() {
            for to in (0..self.threads.len()).filter(|to| *to != from) {
                self.pass(from, to);
            }
        }
    }

    /// Sends a command on the connection, which is one of thread `thread`.
    fn send(&mut self, thread: usize, argv: &[&str]) {
        let argv: Vec<&[u8]> = argv.iter().map(|arg| arg.as_bytes()).collect();
        let mut raw = Vec::new();
        encode::command(&mut raw, &argv);
        let mut parser = Parser::new();
        let request = parser.parse(&raw).unwrap().request().unwrap();
        self.threads[thread].dispatch_replicated(CONN, &mut self.queue, request, &raw);
    }

    /// What the connection has been answered since the last call.
    fn replies(&mut self) -> String {
        String::from_utf8(std::mem::take(self.queue.ready_mut())).unwrap()
    }

    /// Sends a command and waits for its reply.
    fn call(&mut self, thread: usize, argv: &[&str]) -> String {
        self.send(thread, argv);
        for _ in 0..2000 {
            if self.queue.is_settled() {
                return self.replies();
            }
            self.round();
        }
        panic!("{argv:?} is not answered");
    }

    /// The number of changes the node had made by each `+OK` since the
    /// last call, as the client would have read it right then; what
    /// `MEMBER LIST` and `INFO` said at that moment was of every shard.
    fn epochs_at_ok(&mut self) -> Vec<u64> {
        let shards = self.threads.len();
        let epoch = |(lines, info): (Vec<String>, String)| {
            let epoch = lines[0].split(' ').next().unwrap().to_owned();
            let all = format!(" shards={shards}/{shards} ");
            for line in &lines[1..] {
                assert!(line.contains(&all), "{lines:?}");
            }
            let epoch = epoch.strip_prefix("epoch=").expect(&lines[0]);
            assert!(
                info.contains(&format!("\r\nmembers_epoch:{epoch}\r\n")),
                "{info}"
            );
            let of_shard = format!(",members_epoch={epoch}\r\n");
            assert_eq!(info.matches(&of_shard).count(), shards, "{info}");
            let learner = |line: &&String| line.contains(" role=learner ");
            let learners = lines[1..].iter().filter(learner).count();
            let counts = format!(
                "\r\ncluster_voters:{}\r\ncluster_learners:{learners}\r\n",
                lines.len() - 1 - learners
            );
            assert!(info.contains(&counts), "{info}");
            epoch.parse().unwrap()
        };
        std::mem::take(&mut self.at_ok)
            .into_iter()
            .map(epoch)
            .collect()
    }

    fn table(&self, thread: usize) -> &MemberTable {
        self.threads[thread].replica().unwrap().members()
    }

    fn list(&mut self, thread: usize) -> Vec<String> {
        let reply = self.call(thread, &["MEMBER", "LIST"]);
        let mut lines = reply.split("\r\n");
        let count = lines.next().unwrap().strip_prefix('*').unwrap();
        let lines: Vec<String> = lines
            .filter(|line| !line.starts_with('$') && !line.is_empty())
            .map(str::to_owned)
            .collect();
        assert_eq!(count.parse::<usize>().unwrap(), lines.len(), "{reply}");
        lines
    }
}

const OK: &str = "+OK\r\n";

#[test]
fn the_commands_change_the_members_and_answer_again_what_they_answered() {
    let mut node = Node::new(1);
    assert_eq!(
        node.list(0),
        [
            "epoch=0 highest_id=1 leader=1",
            "id=1 addr= role=voter shards=1/1 connected=1 behind=0",
        ]
    );
    assert_eq!(node.call(0, &["MEMBER", "ADD", "2", "10.0.0.2:7000"]), OK);
    assert_eq!(node.table(0).learners(), [2]);
    // Sent again, as after a reply that was lost.
    assert_eq!(node.call(0, &["MEMBER", "ADD", "2", "10.0.0.2:7000"]), OK);
    assert_eq!(node.table(0).epoch(), 1);
    assert_eq!(
        node.call(0, &["MEMBER", "ADD", "2", "10.0.0.9:7000"]),
        "-ERR node 2 is a member at another address\r\n"
    );
    assert_eq!(
        node.call(0, &["MEMBER", "ADD", "3", "10.0.0.3:7000"]),
        "-ERR there is a learner already (node 2): promote or remove it first\r\n"
    );
    let lines = node.list(0);
    assert_eq!(lines[0], "epoch=1 highest_id=2 leader=1");
    // Nobody is there under that address.
    assert!(
        lines[2].starts_with("id=2 addr=10.0.0.2:7000 role=learner shards=1/1 connected=0 behind="),
        "{lines:?}"
    );
    assert_eq!(
        node.call(0, &["MEMBER", "PROMOTE", "2"]),
        "-ERR node 2 is not caught up: shard 0 has not heard from it\r\n"
    );
    assert_eq!(
        node.call(0, &["MEMBER", "PROMOTE", "3"]),
        "-ERR node 3 is not a learner\r\n"
    );
    assert_eq!(node.call(0, &["MEMBER", "PROMOTE", "1"]), OK);

    assert_eq!(node.call(0, &["MEMBER", "REMOVE", "2"]), OK);
    assert_eq!(node.call(0, &["MEMBER", "REMOVE", "2"]), OK);
    assert_eq!((node.table(0).epoch(), node.table(0).highest_id()), (2, 2));
    assert_eq!(
        node.call(0, &["MEMBER", "REMOVE", "9"]),
        "-ERR node 9 is not a member\r\n"
    );
    assert_eq!(
        node.call(0, &["MEMBER", "REMOVE", "1"]),
        "-ERR node 1 is the only member that votes\r\n"
    );
    let used = "-ERR node id 2 is not above the highest id this cluster has had (2); ids are \
                never reused. The lowest free id is 3\r\n";
    assert_eq!(node.call(0, &["MEMBER", "ADD", "2", "10.0.0.2:7000"]), used);
    // The commands on keys go on as they did.
    assert_eq!(node.call(0, &["SET", "k", "v"]), OK);
    assert_eq!(node.call(0, &["GET", "k"]), "$1\r\nv\r\n");
}

#[test]
fn a_change_is_answered_when_every_shard_of_the_node_has_it() {
    let mut node = Node::new(3);
    // On a thread that is not the first: handed over, and not answered
    // by what the first shard alone has done.
    node.send(2, &["MEMBER", "ADD", "2", "10.0.0.2:7000"]);
    assert!(!node.queue.is_settled());
    node.pass(2, 0);
    while node.table(0).epoch() == 0 {
        node.finish(0);
    }
    for _ in 0..5 {
        node.finish(0);
        node.pass(0, 2);
    }
    assert!(!node.queue.is_settled());
    assert_eq!((node.table(1).epoch(), node.table(2).epoch()), (0, 0));

    // Meanwhile: one change at a time, whichever thread is asked; and the
    // same command again waits with the first.
    node.send(0, &["MEMBER", "REMOVE", "2"]);
    node.send(0, &["MEMBER", "ADD", "2", "10.0.0.2:7000"]);
    node.send(0, &["MEMBER", "LIST"]);
    assert!(!node.queue.is_settled());

    for _ in 0..2000 {
        if node.queue.is_settled() {
            break;
        }
        node.round();
    }
    let replies = node.replies();
    let rest = replies.strip_prefix(OK).expect(&replies);
    let rest = rest
        .strip_prefix(
            "-TRYAGAIN a change of the members is in progress (epoch 1, 1 of 3 shards); nothing \
             was done, try again\r\n",
        )
        .expect(&replies);
    let rest = rest.strip_prefix(OK).expect(&replies);
    // At either `+OK`, every thread had said that it has the change.
    assert_eq!(node.epochs_at_ok(), [1, 1]);
    // The list is what the threads had said when it was asked for.
    assert!(
        rest.contains("id=2 addr=10.0.0.2:7000 role=learner shards=1/3 "),
        "{replies}"
    );
    for thread in 0..3 {
        assert_eq!(node.table(thread).learners(), [2], "shard {thread}");
    }
    let lines = node.list(1);
    assert!(
        lines[2].starts_with("id=2 addr=10.0.0.2:7000 role=learner shards=3/3 "),
        "{lines:?}"
    );

    // Removed, it is in no shard's members when the reply is there.
    assert_eq!(node.call(1, &["MEMBER", "REMOVE", "2"]), OK);
    for thread in 0..3 {
        assert_eq!(node.table(thread).members().len(), 1, "shard {thread}");
        assert_eq!(node.table(thread).epoch(), 2, "shard {thread}");
    }
    assert_eq!(node.call(2, &["MEMBER", "REMOVE", "2"]), OK);
    assert_eq!(node.epochs_at_ok(), [2, 2]);
}

/// The dispatcher of the first shard of node `id` of a cluster of three,
/// which has heard from nobody.
fn follower(id: u64) -> (Dispatcher<Recording>, Arc<NodeStatus>) {
    let config = ShardConfig::new(NodeConfig::new(id, &[1, 2, 3], 1), 0);
    let (mut replica, start) = Shard::open(config, None, &[], &silent()).unwrap();
    replica.wal_synced(start.segment, start.end);
    let mut dispatcher = Dispatcher::new(0, 1, Recording::default());
    dispatcher.replicate(replica);
    let status = Arc::new(NodeStatus::new(id, 3, 1));
    dispatcher.set_node(Arc::clone(&status));
    (dispatcher, status)
}

#[test]
fn a_node_that_does_not_lead_changes_nothing_and_lists_what_it_has() {
    let (mut dispatcher, status) = follower(2);
    let mut queue = ReplyQueue::new();
    let mut send = |dispatcher: &mut Dispatcher<Recording>, argv: &[&str]| {
        let argv: Vec<&[u8]> = argv.iter().map(|arg| arg.as_bytes()).collect();
        let mut raw = Vec::new();
        encode::command(&mut raw, &argv);
        let mut parser = Parser::new();
        let request = parser.parse(&raw).unwrap().request().unwrap();
        dispatcher.dispatch_replicated(CONN, &mut queue, request, &raw);
        String::from_utf8(std::mem::take(queue.ready_mut())).unwrap()
    };
    for argv in [
        &["MEMBER", "ADD", "4", "10.0.0.4:7000"][..],
        &["MEMBER", "PROMOTE", "4"],
        &["MEMBER", "REMOVE", "3"],
        // Also what the members would refuse, or call done: this node
        // may not have the members of today.
        &["MEMBER", "REMOVE", "9"],
        &["MEMBER", "PROMOTE", "1"],
    ] {
        let reply = send(&mut dispatcher, argv);
        assert!(
            reply.starts_with("-TRYAGAIN the cluster has no leader that serves it right now;"),
            "{reply}"
        );
    }
    let mut out = Vec::new();
    not_leading(&mut out, 3, 2);
    assert_eq!(
        String::from_utf8(out).unwrap(),
        "-READONLY Node 3 leads the cluster; nothing was done, send the command there\r\n"
    );

    // The list is that of the node, as its threads have said it.
    let replica = dispatcher.replica().unwrap();
    status.publish_members(0, |members| describe(replica, members, 0, |node| node == 3));
    let reply = send(&mut dispatcher, &["MEMBER", "LIST"]);
    let lines: Vec<&str> = reply
        .split("\r\n")
        .filter(|line| !line.starts_with(['$', '*']) && !line.is_empty())
        .collect();
    assert_eq!(
        lines,
        [
            "epoch=0 highest_id=3 leader=0",
            "id=1 addr= role=voter shards=1/1 connected=0",
            "id=2 addr= role=voter shards=1/1 connected=1",
            "id=3 addr= role=voter shards=1/1 connected=1",
        ]
    );
}

#[test]
fn a_command_that_waits_on_a_node_that_stops_leading_gets_no_reply() {
    // A member that does not lead stands for one that led when the
    // command was taken.
    let (mut dispatcher, _status) = follower(1);
    let state = dispatcher.replicated.as_deref_mut().unwrap();
    let term = state.replica.group().term();
    let waiter = |slot: u64, change: MemberChange| Waiter {
        from: LOCAL,
        ticket: Ticket { conn: CONN, slot },
        change,
        term,
        began: 0,
        asked: None,
        applied: false,
    };
    assert!(state.members.is_empty());
    let waiting = &mut state.members.waiting;
    waiting.push(waiter(0, add(4, "10.0.0.4:7000")));
    waiting.push(waiter(1, MemberChange::Remove { id: 3 }));
    // One that had proposed nothing yet is told where to go.
    waiting.push(Waiter {
        asked: Some(1),
        ..waiter(2, MemberChange::Remove { id: 3 })
    });
    let mut ended = Vec::new();
    state.settle_changes(|from, ticket, end| ended.push((from, ticket.slot, end)));
    assert_eq!(ended.len(), 3, "{ended:?}");
    assert_eq!(ended[0], (LOCAL, 0, Ended::Unknown));
    assert_eq!(ended[1], (LOCAL, 1, Ended::Unknown));
    let Ended::Reply(reply) = &ended[2].2 else {
        panic!("{ended:?}");
    };
    assert!(reply.starts_with(b"-TRYAGAIN the cluster has no leader"));
    assert!(state.members.is_empty());

    // The reply slot of such a command closes its connection.
    let mut queue = ReplyQueue::new();
    let slot = queue.pending();
    queue.complete(slot, Body::Abort { keys: 1 });
    assert!(queue.is_aborted());
}
