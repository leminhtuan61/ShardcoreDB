//! What is under way to a follower: the limit in bytes, and that every way
//! in which a message can end gives back what it held.

use super::*;
use crate::log::ENTRY_OVERHEAD;

/// The limit in these tests, and the payload of most entries. Five of them
/// reach the limit.
const LIMIT: u64 = 1000;
const PAYLOAD: usize = 200;
const ENTRY: u64 = PAYLOAD as u64 + ENTRY_OVERHEAD;
const FIT: usize = 5;

/// A leader with this limit, and its two followers. Nothing is under way.
fn led(seed: u64) -> (Cluster, u64, u64, u64) {
    let mut cluster = Cluster::new(3, seed);
    let leader = cluster.elect();
    for id in 1..=3 {
        cluster.group(id).max_under_way = LIMIT;
    }
    let followers: Vec<u64> = (1..=3).filter(|id| *id != leader).collect();
    cluster.propose(leader, b"first");
    cluster.pump();
    (cluster, leader, followers[0], followers[1])
}

/// Proposes `count` entries one after the other and lets the leader hand
/// out its messages, which stay in the network.
fn propose_held(cluster: &mut Cluster, leader: u64, count: usize) {
    cluster.hold = true;
    for _ in 0..count {
        cluster.propose(leader, &[7; PAYLOAD]);
        cluster.process(leader);
    }
}

/// The messages with entries on their way to `to`.
fn appends(cluster: &Cluster, to: u64) -> Vec<&Message> {
    let of = |message: &&Message| message.to == to && !message.entries.is_empty();
    cluster.network.iter().filter(of).collect()
}

/// What the messages on their way to `to` hold, counted as the limit counts.
fn bytes_to(cluster: &Cluster, to: u64) -> u64 {
    let size = |entry: &raft::eraftpb::Entry| entry.data.len() as u64 + ENTRY_OVERHEAD;
    let messages = appends(cluster, to);
    let entries = messages.iter().flat_map(|message| message.entries.iter());
    entries.map(size).sum()
}

/// The messages to `to` are lost.
fn lose(cluster: &mut Cluster, to: u64) {
    cluster.network.retain(|message| message.to != to);
}

fn is_full(cluster: &mut Cluster, leader: u64, id: u64) -> bool {
    let group = cluster.group(leader);
    group.full.iter().any(|full| full.id == id)
}

/// Everything proposed gets to every member, and nothing is counted then.
fn assert_all_arrive(cluster: &mut Cluster, ticks: usize) {
    cluster.hold = false;
    cluster.pump();
    cluster.ticks(ticks);
    let leader = cluster.leader().unwrap();
    let last = cluster.group(leader).log().last_index();
    // That they all apply the same is looked at as they apply it. One that
    // was sent a snapshot has not applied what the snapshot holds.
    for id in 1..=3 {
        assert_eq!(cluster.node(id).last_applied(), last, "member {id}");
    }
    for id in (1..=3).filter(|id| *id != leader) {
        assert_eq!(cluster.group(leader).under_way(id), 0);
        assert!(!is_full(cluster, leader, id));
    }
}

#[test]
fn a_follower_is_sent_no_more_than_the_limit_and_one_message() {
    let (mut cluster, leader, follower, other) = led(101);
    propose_held(&mut cluster, leader, 4 * FIT);
    for id in [follower, other] {
        assert_eq!(appends(&cluster, id).len(), FIT);
        assert_eq!(cluster.group(leader).under_way(id), FIT as u64 * ENTRY);
        assert_eq!(bytes_to(&cluster, id), FIT as u64 * ENTRY);
        assert!(is_full(&mut cluster, leader, id));
    }
    assert_all_arrive(&mut cluster, 0);
}

#[test]
fn one_answer_does_not_have_the_whole_backlog_sent() {
    let (mut cluster, leader, behind, other) = led(102);
    cluster.cut.push(behind);
    for _ in 0..100 {
        cluster.propose(leader, &[7; PAYLOAD]);
        cluster.pump();
    }
    cluster.group(leader).unreachable(behind);
    cluster.group(leader).raw.raft.max_msg_size = 2 * ENTRY;
    cluster.cut.clear();
    let mut most = 0;
    for _ in 0..1000 {
        // One message at a time, and never more on its way than allowed.
        for id in [leader, behind, other] {
            cluster.process(id);
        }
        most = most.max(bytes_to(&cluster, behind));
        match cluster.network.pop_front() {
            Some(message) => cluster.deliver(message),
            None if cluster.node(behind).last_applied() > 100 => break,
            None => {
                cluster.hold = true;
                cluster.tick();
            }
        }
    }
    assert!(most >= LIMIT, "the limit was reached: {most}");
    assert!(most < LIMIT + 2 * ENTRY, "{most} bytes on their way");
    assert_all_arrive(&mut cluster, 1);
}

#[test]
fn an_entry_longer_than_the_limit_is_sent_when_nothing_else_is_under_way() {
    let (mut cluster, leader, follower, _) = led(103);
    cluster.hold = true;
    for _ in 0..3 {
        cluster.propose(leader, &[9; 10 * LIMIT as usize]);
        cluster.process(leader);
    }
    assert_eq!(appends(&cluster, follower).len(), 1);
    assert_all_arrive(&mut cluster, 0);
}

#[test]
fn small_entries_are_limited_by_the_number_of_messages_alone() {
    let (mut cluster, leader, follower, _) = led(104);
    cluster.group(leader).max_under_way = MAX_UNDER_WAY_BYTES;
    cluster.hold = true;
    for _ in 0..300 {
        cluster.propose(leader, b"small");
        cluster.process(leader);
    }
    assert_eq!(appends(&cluster, follower).len(), 256);
    assert!(!is_full(&mut cluster, leader, follower));
    assert_all_arrive(&mut cluster, 0);
}

#[test]
fn an_answer_gives_back_what_it_acknowledges() {
    let (mut cluster, leader, follower, _) = led(105);
    propose_held(&mut cluster, leader, 2 * FIT);
    // The first two arrive and are answered.
    for _ in 0..2 {
        let at = |message: &Message| message.to == follower && !message.entries.is_empty();
        let message = cluster.network.iter().position(at).unwrap();
        let message = cluster.network.remove(message).unwrap();
        cluster.deliver(message);
    }
    cluster.process(follower);
    let acknowledges = |message: &Message| {
        message.from == follower && message.get_msg_type() == MessageType::MsgAppendResponse
    };
    cluster.deliver_where(acknowledges);
    cluster.process(leader);
    // Three are still on their way, and as many as fit were sent at once.
    assert_eq!(appends(&cluster, follower).len(), 3 + 1);
    assert_eq!(bytes_to(&cluster, follower), 3 * ENTRY + 5 * ENTRY);
    assert_eq!(
        cluster.group(leader).under_way(follower),
        bytes_to(&cluster, follower)
    );
    assert_all_arrive(&mut cluster, 0);
}

#[test]
fn a_refusal_gives_back_everything() {
    let (mut cluster, leader, follower, _) = led(106);
    propose_held(&mut cluster, leader, 2);
    lose(&mut cluster, follower);
    assert_eq!(cluster.group(leader).under_way(follower), 2 * ENTRY);
    // The follower misses the two in front of this one, and says so.
    propose_held(&mut cluster, leader, 1);
    cluster.deliver_where(|message| message.to == follower);
    cluster.process(follower);
    let refuses = |message: &Message| message.from == follower && message.reject;
    assert!(cluster.network.iter().any(refuses));
    cluster.deliver_where(refuses);
    assert_eq!(cluster.group(leader).under_way(follower), 0);
    assert_all_arrive(&mut cluster, 0);
}

#[test]
fn entries_that_were_dropped_or_lost_with_their_connection_are_given_back() {
    let (mut cluster, leader, follower, _) = led(107);
    propose_held(&mut cluster, leader, 2 * FIT);
    assert!(is_full(&mut cluster, leader, follower));
    lose(&mut cluster, follower);
    cluster.group(leader).unreachable(follower);
    assert_eq!(cluster.group(leader).under_way(follower), 0);
    assert!(!is_full(&mut cluster, leader, follower));
    // With the next answer to a heartbeat.
    assert_all_arrive(&mut cluster, 2);
}

/// A follower that holds everything goes on counting as one that does when
/// its connection is replaced, also if nothing is written afterwards.
#[test]
fn a_follower_that_has_everything_is_not_probed_after_a_new_connection() {
    let (mut cluster, leader, follower, _) = led(112);
    assert!(
        cluster
            .group(leader)
            .follower(follower)
            .unwrap()
            .replicating
    );
    cluster.group(leader).unreachable(follower);
    assert!(
        cluster
            .group(leader)
            .follower(follower)
            .unwrap()
            .replicating
    );

    // With entries on their way it is, until it has answered.
    propose_held(&mut cluster, leader, 1);
    lose(&mut cluster, follower);
    cluster.group(leader).unreachable(follower);
    assert!(
        !cluster
            .group(leader)
            .follower(follower)
            .unwrap()
            .replicating
    );
    assert_all_arrive(&mut cluster, 2);
    assert!(
        cluster
            .group(leader)
            .follower(follower)
            .unwrap()
            .replicating
    );
}

#[test]
fn a_change_of_the_leader_gives_everything_back() {
    let (mut cluster, leader, follower, other) = led(108);
    propose_held(&mut cluster, leader, 2 * FIT);
    assert!(is_full(&mut cluster, leader, follower));
    cluster.network.clear();
    // The others elect one of them without this leader.
    cluster.hold = false;
    cluster.cut.push(leader);
    let next = cluster.elect();
    assert!(next == follower || next == other);
    cluster.propose(next, b"of the new leader");
    cluster.cut.clear();
    cluster.ticks(3);
    assert_eq!(cluster.group(leader).role(), Role::Follower);
    for id in 1..=3 {
        assert_eq!(cluster.group(leader).under_way(id), 0);
    }
    // And it can lead again, with nothing left of the time before.
    cluster.group(next).transfer_leader(leader);
    cluster.pump();
    cluster.ticks(2);
    assert_eq!(cluster.leader(), Some(leader));
    propose_held(&mut cluster, leader, 2 * FIT);
    assert_eq!(appends(&cluster, follower).len(), FIT);
    assert_all_arrive(&mut cluster, 1);
}

#[test]
fn a_follower_that_is_sent_a_snapshot_has_no_entries_under_way() {
    let (mut cluster, leader, follower, _) = led(109);
    propose_held(&mut cluster, leader, 2 * FIT);
    assert!(is_full(&mut cluster, leader, follower));
    lose(&mut cluster, follower);
    // The other one acknowledges all of it, and the leader's log is cut.
    cluster.cut.push(follower);
    cluster.hold = false;
    cluster.pump();
    cluster.ticks(1);
    cluster.checkpoint(leader);
    cluster.group(leader).unreachable(follower);
    cluster.cut.clear();
    cluster.hold = true;
    let mut named = false;
    for _ in 0..50 {
        cluster.tick();
        named |= cluster
            .network
            .iter()
            .any(|message| message.get_msg_type() == MessageType::MsgSnapshot);
        if named {
            break;
        }
        cluster.deliver_where(|_| true);
    }
    assert!(named, "the follower is sent a snapshot");
    assert_eq!(cluster.group(leader).under_way(follower), 0);
    propose_held(&mut cluster, leader, 2 * FIT);
    assert_eq!(appends(&cluster, follower).len(), 0);
    assert_all_arrive(&mut cluster, 2);
}

/// The time after which a full follower's entries are taken for lost.
fn patience(cluster: &Cluster) -> usize {
    LOST_AFTER_ELECTIONS as usize * cluster.election_ticks
}

#[test]
fn entries_lost_without_a_word_are_given_back_after_ten_election_timeouts() {
    let (mut cluster, leader, follower, _) = led(110);
    propose_held(&mut cluster, leader, 2 * FIT);
    assert!(is_full(&mut cluster, leader, follower));
    lose(&mut cluster, follower);
    let patience = patience(&cluster);
    cluster.hold = false;
    cluster.ticks(patience - 1);
    assert!(is_full(&mut cluster, leader, follower), "not given up yet");
    assert_eq!(cluster.leader(), Some(leader), "heartbeats go on");
    assert_all_arrive(&mut cluster, 3);
}

/// An answer that acknowledges nothing new has the leader look at what it
/// may send, and is no reason to wait any longer.
#[test]
fn an_answer_that_acknowledges_nothing_does_not_begin_the_wait_again() {
    let (mut cluster, leader, follower, _) = led(113);
    propose_held(&mut cluster, leader, 2 * FIT);
    lose(&mut cluster, follower);
    let patience = patience(&cluster);
    cluster.hold = false;
    cluster.ticks(patience / 2);
    assert!(is_full(&mut cluster, leader, follower));
    let group = cluster.group(leader);
    let mut old = Message::default();
    old.set_msg_type(MessageType::MsgAppendResponse);
    (old.from, old.to, old.term) = (follower, leader, group.term());
    old.index = group.matched(follower).unwrap();
    group.step(old).unwrap();
    cluster.ticks(patience - patience / 2 - 1);
    assert!(is_full(&mut cluster, leader, follower), "not given up yet");
    assert_all_arrive(&mut cluster, 3);
}

/// A follower behind a link that the load fills, whose machine takes
/// nothing for one and a half election timeouts. What is on its way is only
/// late. Were it taken for lost, it would be sent again into a connection
/// that is full, which drops it, and so on for as long as the load lasts.
#[test]
fn a_stall_on_a_busy_link_does_not_have_entries_sent_again_and_again() {
    const MESSAGE: u64 = 1000;
    /// What the connection holds before it drops a batch that does not fit.
    const OUTPUT: u64 = 8 * MESSAGE;
    /// Entries a tick, which are one message, as much as the link takes.
    const LOAD: usize = 4;
    const ENTRIES: usize = 800;
    let (mut cluster, leader, slow, _) = led(7);
    let stall = 30..30 + 3 * cluster.election_ticks / 2;
    let group = cluster.group(leader);
    group.max_under_way = 6 * MESSAGE;
    group.raw.raft.max_msg_size = MESSAGE;
    let payload = MESSAGE as usize / LOAD - ENTRY_OVERHEAD as usize;
    let size = |message: &Message| -> u64 {
        let entries = message.entries.iter();
        entries.map(|e| e.data.len() as u64 + ENTRY_OVERHEAD).sum()
    };
    cluster.hold = true;
    let mut link: VecDeque<Message> = VecDeque::new();
    let (mut proposed, mut sent, mut dropped) = (0, 0, 0);
    for tick in 1.. {
        assert!(tick < 20 * ENTRIES / LOAD, "the follower gets there");
        for _ in 0..LOAD.min(ENTRIES - proposed) {
            cluster.propose(leader, &vec![7; payload]);
            proposed += 1;
        }
        for id in 1..=3 {
            cluster.group(id).tick();
        }
        let mut room = MESSAGE;
        for _ in 0..20 {
            for id in 1..=3 {
                cluster.process(id);
            }
            let (batch, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut cluster.network)
                .into_iter()
                .partition(|message| message.to == slow);
            for message in rest {
                cluster.deliver(message);
            }
            // What leaves together is one batch, which fits or is dropped.
            let queued: u64 = link.iter().map(size).sum();
            let bytes: u64 = batch.iter().map(size).sum();
            if queued > 0 && queued + bytes > OUTPUT {
                dropped += 1;
                cluster.group(leader).unreachable(slow);
            } else {
                sent += bytes;
                link.extend(batch);
            }
            while !stall.contains(&tick)
                && let Some(message) = link.pop_front_if(|message| size(message) <= room)
            {
                room -= size(&message);
                cluster.deliver(message);
            }
        }
        let last = cluster.group(leader).log().last_index();
        if proposed == ENTRIES && cluster.group(leader).matched(slow) == Some(last) {
            break;
        }
    }
    let log = ENTRIES as u64 * MESSAGE / LOAD as u64;
    assert!(
        sent < log + log / 10,
        "{sent} bytes were sent of a log of {log}, {dropped} batches were dropped"
    );
}

#[test]
fn heartbeats_go_to_a_follower_that_is_full() {
    let (mut cluster, leader, follower, _) = led(111);
    propose_held(&mut cluster, leader, 2 * FIT);
    cluster.network.clear();
    cluster.tick();
    let beats = |message: &Message| {
        message.to == follower && message.get_msg_type() == MessageType::MsgHeartbeat
    };
    assert!(cluster.network.iter().any(beats));
    assert_eq!(appends(&cluster, follower).len(), 0);
}
