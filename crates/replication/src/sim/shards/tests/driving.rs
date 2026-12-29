//! What the ways an owner may drive a shard leave of its guarantees: a
//! node that syncs its log only now and then, under a power loss.

use super::votes::{Votes, identity, voted_in};
use super::*;
use crate::wal::Replay;

/// The entries that the bytes of the first segment of a log hold, by
/// index.
fn entries(node: NodeId, bytes: &[u8]) -> Vec<(u64, EntryId)> {
    let mut replay = Replay::new(identity(node, 0, 1));
    replay.segment(bytes).expect("a segment");
    let log = replay.state();
    let Some(last) = log.last_index() else {
        return Vec::new();
    };
    (1..=last)
        .filter_map(|index| {
            let entry = log.entry(index)?;
            Some((index, EntryId::of(entry.term, &entry.data)))
        })
        .collect()
}

/// Runs three nodes that sync late, with clients and with links that are
/// cut and healed, so that leaders change and nobody goes down. Then
/// takes every node down with `crash` and returns, per node, how many
/// entries its file held, how many of those were synced, how many are
/// left, and the number of votes that were looked at.
fn down_after_a_while(seed: u64, crash: Crash) -> (Vec<[usize; 3]>, usize) {
    let node = ShardNodeConfig {
        lazy_sync: true,
        admit_early: true,
        ..ShardNodeConfig::default()
    };
    let mut world: World<ShardNode> = World::new(seed, partitions(seed, 3, node));
    let checkers = Rc::new(RefCell::new(ShardCheckers::new(3, 1)));
    let votes = Rc::new(RefCell::new(Votes::new(3, 1)));
    let (watching, voting) = (Rc::clone(&checkers), Rc::clone(&votes));
    world.watch(move |world| {
        watching.borrow_mut().observe(world)?;
        voting.borrow_mut().observe(world)
    });
    world.run_for(4 * SECOND + seed * 137_000).unwrap();

    let file = segment_file(0, 0);
    let mut logs = Vec::new();
    for node in 0..3 {
        let said = world.node(node).expect("nobody went down").votes().to_vec();
        let disk = world.disk(node);
        let written = entries(node, disk.read(&file).expect("a log"));
        let synced = entries(node, disk.durable(&file).expect("a log that was synced"));
        world.crash(node, crash);
        let bytes = world.disk(node).read(&file).expect("a log");
        let left = entries(node, bytes);

        // What is left is what was there, up to some entry: at least
        // what was synced.
        assert!(left.len() >= synced.len(), "node {node}, seed {seed}");
        let both = left.len().min(written.len());
        assert_eq!(left[..both], written[..both], "node {node}, seed {seed}");
        // Every vote the node has said is there, or a later term.
        let (term, vote) = voted_in(identity(node, 0, 1), &[bytes]).unwrap_or((0, 0));
        for (_, said_term, voted_for) in said {
            assert!(
                term > said_term || (term == said_term && vote == voted_for),
                "node {node}, seed {seed}: said {voted_for} in term {said_term}, the disk \
                 holds {vote} in term {term}"
            );
        }
        logs.push([written.len(), synced.len(), left.len()]);
    }
    let seen = votes.borrow().len();
    (logs, seen)
}

#[test]
fn a_power_loss_takes_entries_that_were_synced_late_and_never_a_vote() {
    let (mut unsynced, mut lost, mut votes) = (0, 0, 0);
    for seed in 0..12 {
        let (logs, seen) = down_after_a_while(seed, Crash::Power);
        for [written, synced, left] in logs {
            unsynced += usize::from(synced < written);
            lost += usize::from(left < written);
        }
        votes += seen;
    }
    // Nodes had acknowledged entries that were not synced, and lost some
    // of them with the power.
    assert!(unsynced > 5 && lost > 0, "{unsynced} unsynced, {lost} lost");
    // More votes than one election per run takes.
    assert!(votes > 12 * 2, "{votes} votes");
}

#[test]
fn a_crash_of_the_process_takes_nothing_that_was_written() {
    let mut unsynced = 0;
    for seed in 0..12 {
        let (logs, _) = down_after_a_while(seed, Crash::Process);
        for [written, synced, left] in logs {
            unsynced += usize::from(synced < written);
            assert!(left >= written, "seed {seed}: {left} of {written} entries");
        }
    }
    assert!(unsynced > 5, "{unsynced} unsynced");
}

#[test]
fn a_vote_said_before_its_sync_by_a_node_that_syncs_late_is_caught() {
    let (_, how) = caught(Fault::VoteBeforeSync, PARTITIONS, 40);
    let violation = how.expect("a violation, not a panic");
    assert_eq!(violation.kind, Kind::ElectionSafety, "{violation}");
    assert!(
        violation
            .detail
            .contains("a power loss would take the vote")
    );
}
