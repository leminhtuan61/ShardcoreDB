//! What a shard waits for the sync of, with entries synced before they
//! are acknowledged and without.

use raft::eraftpb::Entry as RaftEntry;

use super::*;
use crate::peer::Frame;

fn lazy(config: &mut ShardConfig) {
    config.sync_entries = false;
}

/// Ends an iteration of a shard, appends what it writes to the file and
/// reports nothing.
fn finish(host: &mut Host) -> Output<u32> {
    let mut out = Output::new();
    host.node.shard_mut(0).finish(0, &mut out).unwrap();
    assert_eq!(out.wal_offset as usize, host.files[0].len());
    host.files[0].extend_from_slice(&out.wal);
    assert!(
        out.sync || !out.must_sync,
        "never the one without the other"
    );
    out
}

/// The messages among the frames of an output.
fn messages(out: &Output<u32>) -> Vec<Message> {
    let mut messages = Vec::new();
    for (_, frames) in &out.frames {
        let mut rest = &frames[..];
        while let Some((frame, len)) = Frame::decode(rest).unwrap() {
            assert_eq!(frame.kind, FrameKind::Message);
            messages.push(Message::decode(frame.payload).unwrap());
            rest = &rest[len..];
        }
    }
    messages
}

fn frame(host: &mut Host, message: Message) {
    let payload = message.encode_to_vec();
    host.shard(0).frame(FrameKind::Message, 0, &payload);
}

/// Node 2 asks node 1 for its vote in `term`.
fn ask_for_vote(host: &mut Host, term: u64) {
    let mut message = Message::default();
    message.set_msg_type(MessageType::MsgRequestVote);
    (message.from, message.to, message.term) = (2, 1, term);
    frame(host, message);
}

/// Node 2, the leader of `term`, sends node 1 the entry `index`, which
/// follows an entry of `log_term`.
fn append(host: &mut Host, term: u64, index: u64, log_term: u64) {
    let mut payload = Vec::new();
    EntryWriter::new(&mut payload, 1_000).command(b"SET a 1");
    let mut message = Message::default();
    message.set_msg_type(MessageType::MsgAppend);
    (message.from, message.to, message.term) = (2, 1, term);
    (message.index, message.log_term) = (index - 1, log_term);
    message.entries.push(RaftEntry {
        term,
        index,
        data: payload,
        ..Default::default()
    });
    frame(host, message);
}

fn follower(tune: fn(&mut ShardConfig)) -> Host {
    let mut host = Host::open(1, vec![None], tune);
    host.start();
    assert!(finish(&mut host).is_empty());
    host
}

#[test]
fn a_vote_leaves_only_after_its_sync_whatever_entries_wait_for() {
    for tune in [lazy, |_: &mut ShardConfig| {}] {
        let mut host = follower(tune);
        ask_for_vote(&mut host, 5);
        let out = finish(&mut host);
        assert!(!out.wal.is_empty(), "the term and the vote are written");
        assert!(out.sync && out.must_sync);
        assert_eq!(messages(&out), [], "and nothing is said yet");

        // Written is not enough.
        let end = out.wal_end();
        host.shard(0).wal_written(0, end);
        let out = finish(&mut host);
        assert_eq!(messages(&out), [], "the vote is not on the disk");
        assert!(out.is_empty());

        host.shard(0).wal_synced(0, end);
        let out = finish(&mut host);
        let sent = messages(&out);
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].get_msg_type(), MessageType::MsgRequestVoteResponse);
        assert!(!sent[0].reject);
        assert_eq!((sent[0].to, sent[0].term), (2, 5));
    }
}

/// A member that has voted in term 5 and whose file is synced.
fn voted(tune: fn(&mut ShardConfig)) -> Host {
    let mut host = follower(tune);
    ask_for_vote(&mut host, 5);
    let out = finish(&mut host);
    host.shard(0).wal_synced(0, out.wal_end());
    finish(&mut host);
    host
}

fn acknowledgements(out: &Output<u32>) -> Vec<u64> {
    messages(out)
        .iter()
        .filter(|message| message.get_msg_type() == MessageType::MsgAppendResponse)
        .map(|message| {
            assert!(!message.reject);
            message.index
        })
        .collect()
}

#[test]
fn entries_are_acknowledged_after_their_sync_by_default() {
    let mut host = voted(|_| {});
    append(&mut host, 5, 1, 0);
    let out = finish(&mut host);
    assert!(out.sync && !out.must_sync, "entries, and no vote");
    assert_eq!(acknowledgements(&out), []);
    let end = out.wal_end();
    host.shard(0).wal_written(0, end);
    assert_eq!(acknowledgements(&finish(&mut host)), []);
    host.shard(0).wal_synced(0, end);
    assert_eq!(acknowledgements(&finish(&mut host)), [1]);
}

#[test]
fn entries_are_acknowledged_when_written_if_the_owner_chose_so() {
    let mut host = voted(lazy);
    append(&mut host, 5, 1, 0);
    let out = finish(&mut host);
    // An owner that syncs everything is still told to.
    assert!(out.sync && !out.must_sync, "entries, and no vote");
    assert_eq!(acknowledgements(&out), [], "not before they are written");
    let end = out.wal_end();
    host.shard(0).wal_written(0, end);
    assert_eq!(acknowledgements(&finish(&mut host)), [1]);

    // An entry that comes with a new term waits for the sync of the term.
    append(&mut host, 7, 2, 5);
    let out = finish(&mut host);
    assert!(out.sync && out.must_sync);
    assert_eq!(messages(&out), []);
    let end = out.wal_end();
    host.shard(0).wal_written(0, end);
    assert_eq!(messages(&finish(&mut host)), []);
    host.shard(0).wal_synced(0, end);
    assert_eq!(acknowledgements(&finish(&mut host)), [2]);
}

#[test]
fn a_new_segment_is_synced_whatever_entries_wait_for() {
    fn small_and_lazy(config: &mut ShardConfig) {
        small(config);
        lazy(config);
    }
    let mut cluster = Cluster::with(1, small_and_lazy);
    let (leader, ..) = cluster.roles();
    cluster.host(leader).hold_snapshots = true;
    let mut ticket = 0;
    while cluster.host(leader).taken[0].is_none() {
        cluster.write(leader, ticket);
        ticket += 1;
    }
    cluster.host(leader).keep_snapshot(0);
    let mut out = Output::new();
    let host = cluster.host(leader);
    host.node.shard_mut(0).finish(0, &mut out).unwrap();
    assert_eq!(out.wal_segment, 1, "the log is cut");
    assert!(out.sync && out.must_sync);
    // The files of the segments before go only when it is synced.
    assert_eq!(out.remove_segments, []);
    host.shard(0).wal_written(1, out.wal_end());
    let mut next = Output::new();
    host.node.shard_mut(0).finish(0, &mut next).unwrap();
    assert_eq!(next.remove_segments, []);
    host.shard(0).wal_synced(1, out.wal_end());
    host.node.shard_mut(0).finish(0, &mut next).unwrap();
    assert_eq!(next.remove_segments, [0]);
}
