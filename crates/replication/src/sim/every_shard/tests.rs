//! Tests of the checks of every shard, on nodes written by hand.

use super::*;

/// One shard of a node: its term, whether it leads, its log as pairs of
/// term and payload, and how far it is committed and applied.
#[derive(Clone, Debug, Default)]
struct FakeShard {
    term: u64,
    leader: bool,
    log: Vec<(u64, &'static str)>,
    commit: u64,
    applied: u64,
}

fn shard(term: u64, log: &[(u64, &'static str)], commit: u64, applied: u64) -> FakeShard {
    FakeShard {
        term,
        leader: false,
        log: log.to_vec(),
        commit,
        applied,
    }
}

#[derive(Clone, Debug)]
struct Fake(Vec<FakeShard>);

impl Sharded for Fake {
    fn shard_view(&self, shard: u32) -> View {
        let shard = &self.0[shard as usize];
        View {
            term: shard.term,
            leader: shard.leader,
            first_index: 1,
            last_index: shard.log.len() as u64,
            commit: shard.commit,
        }
    }

    fn shard_entry(&self, shard: u32, index: u64) -> Option<EntryId> {
        let &(term, payload) = self.0[shard as usize]
            .log
            .get(index.checked_sub(1)? as usize)?;
        Some(EntryId::of(term, payload.as_bytes()))
    }

    fn shard_digest(&self, shard: u32) -> u64 {
        self.0[shard as usize].applied
    }

    fn shard_applied(&self, shard: u32) -> u64 {
        self.0[shard as usize].applied
    }
}

fn observe(checkers: &mut ShardCheckers, nodes: &[Fake], starts: &[u64]) -> Result<(), Violation> {
    let nodes: Vec<Option<&Fake>> = nodes.iter().map(Some).collect();
    checkers.observe_nodes(&nodes, starts)
}

const GOOD: [(u64, &str); 3] = [(1, "a"), (1, "b"), (2, "c")];

#[test]
fn a_violation_in_any_shard_is_found_and_names_the_shard() {
    let good = shard(2, &GOOD, 3, 3);
    // The same index and term as the others, and another entry before it.
    let bad_log = shard(2, &[(1, "a"), (1, "x"), (2, "c")], 0, 0);
    for bad in 0..3 {
        let mut checkers = ShardCheckers::new(2, 3);
        let mut second = Fake(vec![good.clone(); 3]);
        second.0[bad] = bad_log.clone();
        let nodes = [Fake(vec![good.clone(); 3]), second];
        let violation = observe(&mut checkers, &nodes, &[1, 1]).unwrap_err();
        assert_eq!(violation.kind, Kind::LogMatching, "{violation}");
        assert!(
            violation.detail.starts_with(&format!("shard {bad}: ")),
            "{violation}"
        );
    }
    let mut checkers = ShardCheckers::new(2, 3);
    let nodes = [Fake(vec![good.clone(); 3]), Fake(vec![good.clone(); 3])];
    observe(&mut checkers, &nodes, &[1, 1]).unwrap();
    assert_eq!(checkers.checker(2).committed_index(), 3);
    assert_eq!(checkers.checker(2).applied_index(1), Some(3));
}

#[test]
fn each_shard_has_its_own_terms_and_leaders() {
    let mut checkers = ShardCheckers::new(2, 2);
    let leader = FakeShard {
        leader: true,
        ..shard(2, &GOOD, 3, 3)
    };
    let follower = shard(2, &GOOD, 3, 3);
    // Node 0 leads shard 0 and node 1 leads shard 1, both in term 2.
    let mut nodes = [
        Fake(vec![leader.clone(), follower.clone()]),
        Fake(vec![follower.clone(), leader.clone()]),
    ];
    observe(&mut checkers, &nodes, &[1, 1]).unwrap();
    assert_eq!(checkers.checker(0).terms_led(), 1);
    // A second leader of shard 1 in that term.
    nodes[0].0[1] = leader;
    let violation = observe(&mut checkers, &nodes, &[1, 1]).unwrap_err();
    assert_eq!(violation.kind, Kind::ElectionSafety, "{violation}");
    assert!(violation.detail.starts_with("shard 1: "), "{violation}");
}

#[test]
fn what_a_state_machine_applied_is_read_from_its_log() {
    let mut checkers = ShardCheckers::new(2, 1);
    // Nothing is known to be committed; node 0 has applied two entries.
    let mut nodes = [
        Fake(vec![shard(1, &[(1, "a"), (1, "b")], 0, 2)]),
        Fake(vec![shard(1, &[(1, "a")], 0, 0)]),
    ];
    observe(&mut checkers, &nodes, &[1, 1]).unwrap();
    assert_eq!(checkers.checker(0).applied_index(0), Some(2));
    assert_eq!(checkers.checker(0).applied_index(1), None);

    // Node 1 applies another entry at index 2.
    nodes[1].0[0] = shard(2, &[(1, "a"), (2, "c")], 0, 2);
    let violation = observe(&mut checkers, &nodes, &[1, 1]).unwrap_err();
    assert_eq!(violation.kind, Kind::StateMachineSafety, "{violation}");
    assert!(violation.detail.contains("index 2"), "{violation}");
}

#[test]
fn a_state_machine_goes_back_only_with_a_restart() {
    let mut checkers = ShardCheckers::new(1, 1);
    let mut nodes = [Fake(vec![shard(1, &GOOD, 3, 3)])];
    observe(&mut checkers, &nodes, &[1]).unwrap();

    nodes[0].0[0].applied = 1;
    let violation = observe(&mut checkers.clone_for_test(), &nodes, &[1]).unwrap_err();
    assert_eq!(violation.kind, Kind::StateMachineSafety, "{violation}");

    // The node was taken down and started: it applies its log again, and
    // may know less of it to be committed.
    nodes[0].0[0].commit = 1;
    observe(&mut checkers, &nodes, &[3]).unwrap();
    assert_eq!(checkers.checker(0).applied_index(0), Some(1));

    // An entry it has applied and does not hold.
    nodes[0].0[0].applied = 4;
    let violation = observe(&mut checkers, &nodes, &[3]).unwrap_err();
    assert_eq!(violation.kind, Kind::StateMachineSafety, "{violation}");
    assert!(violation.detail.contains("does not hold"), "{violation}");
}

impl ShardCheckers {
    fn clone_for_test(&self) -> Self {
        Self {
            shards: self
                .shards
                .iter()
                .map(|shard| Shard {
                    checker: shard.checker.clone(),
                    marks: shard.marks.clone(),
                })
                .collect(),
            starts: self.starts.clone(),
        }
    }
}
