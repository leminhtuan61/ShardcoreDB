use std::collections::BTreeSet;

use crate::wal::{EntryRef, HardState, Identity, RecordWriter, Replay, SegmentHeader, Stop};

use super::check::{Checker, Kind, Violation};
use super::clock::{NodeClock, WALL_EPOCH_MS};
use super::disk::{Crash, Disk, DiskConfig, DiskError, DiskOp};
use super::net::{Net, NetConfig};
use super::store::{ApplyError, KvStore, Op};
use super::toy::{Bug, Toy, ToyConfig};
use super::world::{Config, Nemesis, Workload, World};
use super::{Boot, EntryId, Input, Node, NodeId, Now, Output, Replica, Rng, View};

const SECOND: u64 = 1_000_000;

// ---- the parts on their own ----

#[test]
fn a_generator_repeats_itself_for_a_seed() {
    let (mut a, mut b, mut c) = (Rng::new(7), Rng::new(7), Rng::new(8));
    let first: Vec<u64> = (0..100).map(|_| a.next_u64()).collect();
    let second: Vec<u64> = (0..100).map(|_| b.next_u64()).collect();
    let other: Vec<u64> = (0..100).map(|_| c.next_u64()).collect();
    assert_eq!(first, second);
    assert_ne!(first, other);
    for _ in 0..1000 {
        assert!(a.below(7) < 7);
        assert!((3..=5).contains(&a.between(3, 5)));
    }
    assert_eq!(a.below(0), 0);
    assert_eq!(a.between(9, 2), 9);
    assert!(!a.chance(0));
    assert!(a.chance(1000));
}

#[test]
fn clocks_run_at_their_own_rate_and_the_wall_clock_jumps() {
    let mut clock = NodeClock::new(100_000, 250);
    assert_eq!(clock.monotonic(10 * SECOND), 11 * SECOND);
    let now = clock.now(10 * SECOND);
    assert_eq!(now.monotonic_ms, 11_000);
    assert_eq!(now.wall_ms, WALL_EPOCH_MS + 11_000 + 250);
    // 110 ms on this clock are 100 ms of simulated time.
    assert_eq!(clock.simulated(110_000), 100_000);

    // A new rate takes effect from now on, and the clock does not jump.
    clock.set_rate(10 * SECOND, -500_000);
    assert_eq!(clock.monotonic(10 * SECOND), 11 * SECOND);
    assert_eq!(clock.monotonic(12 * SECOND), 12 * SECOND);

    clock.jump(-60_000);
    let later = clock.now(12 * SECOND);
    assert_eq!(later.monotonic_ms, 12_000);
    assert_eq!(later.wall_ms, WALL_EPOCH_MS + 12_000 + 250 - 60_000);
    assert!(later.wall_ms < now.wall_ms, "the wall clock went back");
}

fn write(file: &str, offset: u64, data: &[u8]) -> DiskOp {
    DiskOp::Write {
        file: file.to_owned(),
        offset,
        data: data.to_vec(),
    }
}

fn sync(file: &str) -> DiskOp {
    DiskOp::Sync {
        file: file.to_owned(),
    }
}

#[test]
fn a_disk_carries_out_operations_in_order() {
    let mut rng = Rng::new(1);
    let mut disk = Disk::new(DiskConfig::default());
    assert!(disk.submit(10, write("a", 0, b"hello")));
    assert!(!disk.submit(11, write("a", 7, b"!")));
    assert!(!disk.submit(12, sync("a")));
    assert!(!disk.submit(13, sync("missing")));
    assert_eq!(disk.read("a"), None, "nothing happens before its time");
    assert!(disk.latency(&mut rng).is_some());

    assert_eq!(disk.complete(&mut rng), Some((10, Ok(()))));
    assert_eq!(disk.read("a"), Some(&b"hello"[..]));
    assert_eq!(disk.durable("a"), None);
    assert_eq!(disk.complete(&mut rng), Some((11, Ok(()))));
    assert_eq!(disk.read("a"), Some(&b"hello\0\0!"[..]));
    assert_eq!(disk.complete(&mut rng), Some((12, Ok(()))));
    assert_eq!(disk.durable("a"), Some(&b"hello\0\0!"[..]));
    assert_eq!(
        disk.complete(&mut rng),
        Some((13, Err(DiskError::NotFound)))
    );
    assert_eq!(disk.complete(&mut rng), None);
    assert_eq!(disk.latency(&mut rng), None);

    let cut = DiskOp::Truncate {
        file: "a".to_owned(),
        len: 2,
    };
    disk.apply(cut).unwrap();
    assert_eq!(disk.read("a"), Some(&b"he"[..]));
    assert_eq!(disk.files().collect::<Vec<_>>(), ["a"]);
    let remove = DiskOp::Remove {
        file: "a".to_owned(),
    };
    disk.apply(remove.clone()).unwrap();
    assert_eq!(disk.read("a"), None);
    assert_eq!(disk.apply(remove), Err(DiskError::NotFound));
}

#[test]
fn a_process_crash_keeps_what_was_written_and_a_power_loss_what_was_synced() {
    let mut outcomes = BTreeSet::new();
    for seed in 0..200 {
        let mut rng = Rng::new(seed);
        let mut disk = Disk::new(DiskConfig::default());
        disk.apply(write("a", 0, b"synced.")).unwrap();
        disk.apply(sync("a")).unwrap();
        disk.apply(write("a", 7, b"first.")).unwrap();
        disk.apply(write("a", 13, b"second.")).unwrap();
        disk.apply(write("new", 0, b"never synced")).unwrap();

        disk.crash(&mut rng, Crash::Process);
        assert_eq!(disk.read("a"), Some(&b"synced.first.second."[..]));
        assert_eq!(disk.read("new"), Some(&b"never synced"[..]));

        disk.crash(&mut rng, Crash::Power);
        let left = disk.read("a").expect("a synced file survives").to_vec();
        assert!(left.starts_with(b"synced."), "seed {seed}: {left:?}");
        assert!(
            b"synced.first.second.".starts_with(&left),
            "seed {seed}: {left:?}"
        );
        assert_eq!(disk.durable("a"), Some(left.as_slice()));
        if let Some(new) = disk.read("new") {
            assert!(!new.is_empty() && b"never synced".starts_with(new));
        }
        outcomes.insert((left.len(), disk.read("new").map(<[u8]>::len)));

        // What a power loss left stays through the next one.
        disk.crash(&mut rng, Crash::Power);
        assert_eq!(disk.read("a"), Some(left.as_slice()));
    }
    let lens: BTreeSet<usize> = outcomes.iter().map(|&(len, _)| len).collect();
    // Nothing of the unsynced writes, the first, both, and cuts inside.
    assert!(lens.contains(&7) && lens.contains(&13) && lens.contains(&20));
    assert!(
        lens.iter().any(|len| ![7, 13, 20].contains(len)),
        "no torn write in {lens:?}"
    );
    assert!(outcomes.iter().any(|(_, new)| new.is_none()));
    assert!(outcomes.iter().any(|(_, new)| *new == Some(12)));
}

#[test]
fn a_power_loss_without_torn_writes_keeps_whole_writes() {
    for seed in 0..100 {
        let mut rng = Rng::new(seed);
        let mut disk = Disk::new(DiskConfig {
            torn_writes: false,
            ..DiskConfig::default()
        });
        disk.apply(write("a", 0, b"one")).unwrap();
        disk.apply(sync("a")).unwrap();
        disk.apply(write("a", 3, b"two")).unwrap();
        disk.apply(write("a", 0, b"ONE")).unwrap();
        disk.crash(&mut rng, Crash::Power);
        let left = disk.read("a").unwrap();
        assert!(
            [&b"one"[..], b"onetwo", b"ONEtwo"].contains(&left),
            "{left:?}"
        );
    }
}

#[test]
fn operations_in_progress_at_a_crash_happen_in_order_or_not_at_all() {
    let mut seen = BTreeSet::new();
    for seed in 0..100 {
        let mut rng = Rng::new(seed);
        let mut disk = Disk::new(DiskConfig::default());
        disk.submit(1, write("a", 0, b"ab"));
        disk.submit(2, write("a", 2, b"cd"));
        disk.submit(3, sync("a"));
        disk.crash(&mut rng, Crash::Process);
        assert_eq!(disk.queued(), 0);
        let left = disk.read("a").map(<[u8]>::to_vec);
        let durable = disk.durable("a").map(<[u8]>::to_vec);
        assert!(durable.is_none() || durable == Some(b"abcd".to_vec()));
        seen.insert((left, durable.is_some()));
    }
    let expected = BTreeSet::from([
        (None, false),
        (Some(b"ab".to_vec()), false),
        (Some(b"abcd".to_vec()), false),
        (Some(b"abcd".to_vec()), true),
    ]);
    assert_eq!(seen, expected);
}

#[test]
fn a_disk_fails_writes_and_syncs_when_told_to() {
    let mut rng = Rng::new(3);
    let mut disk = Disk::new(DiskConfig {
        write_error_permille: 1000,
        sync_error_permille: 1000,
        ..DiskConfig::default()
    });
    disk.submit(1, write("a", 0, b"lost"));
    assert_eq!(disk.complete(&mut rng), Some((1, Err(DiskError::Io))));
    assert_eq!(disk.read("a"), None, "a failed write leaves nothing");
    disk.apply(write("a", 0, b"kept")).unwrap();
    disk.submit(2, sync("a"));
    assert_eq!(disk.complete(&mut rng), Some((2, Err(DiskError::Io))));
    assert_eq!(disk.durable("a"), None, "a failed sync makes nothing safe");
    assert_eq!(disk.config().sync_error_permille, 1000);
}

#[test]
fn a_flipped_bit_is_one_bit() {
    let mut rng = Rng::new(5);
    let mut disk = Disk::new(DiskConfig::default());
    assert_eq!(disk.flip_bit(&mut rng), None);
    let content = vec![0x5a; 64];
    disk.apply(write("a", 0, &content)).unwrap();
    disk.apply(sync("a")).unwrap();
    let (file, bit) = disk.flip_bit(&mut rng).unwrap();
    assert_eq!(file, "a");
    let now = disk.read("a").unwrap();
    let changed: u32 = now
        .iter()
        .zip(&content)
        .map(|(a, b)| (a ^ b).count_ones())
        .sum();
    assert_eq!(changed, 1);
    assert_ne!(now[(bit / 8) as usize], 0x5a);
    assert_eq!(disk.durable("a"), Some(now));
}

/// A segment of the write-ahead log, written record by record, read back
/// after a power loss at every point: what was synced is always there, and
/// what follows it is a clean cut of the rest.
#[test]
fn a_log_segment_survives_a_power_loss_up_to_a_torn_tail() {
    let identity = Identity {
        cluster: 1,
        node: 1,
        shard: 0,
        shards: 1,
    };
    let header = SegmentHeader {
        identity,
        sequence: 0,
        first_index: 1,
    };
    let (mut torn, mut most) = (0, 0);
    for seed in 0..300 {
        let mut rng = Rng::new(seed);
        let mut disk = Disk::new(DiskConfig::default());
        let mut bytes = Vec::new();
        let mut writer = RecordWriter::new(header.encode(&mut bytes));
        let mut offset = 0;
        let synced = rng.between(0, 6);
        for index in 1..=6u64 {
            let start = bytes.len();
            let data = vec![index as u8; rng.index(40)];
            let entry = EntryRef {
                term: 1,
                kind: 0,
                data: &data,
            };
            writer.entries(&mut bytes, index, [entry]);
            if rng.chance(300) {
                let state = HardState {
                    term: 1,
                    vote: 1,
                    commit: index,
                };
                writer.hard_state(&mut bytes, state);
            }
            // The first write also carries the header.
            let from = if index == 1 { 0 } else { start };
            disk.apply(write("wal", offset, &bytes[from..])).unwrap();
            offset = bytes.len() as u64;
            if index == synced {
                disk.apply(sync("wal")).unwrap();
            }
        }
        disk.crash(&mut rng, Crash::Power);

        let Some(left) = disk.read("wal") else {
            assert_eq!(synced, 0, "seed {seed}: a synced file is gone");
            continue;
        };
        assert!(
            bytes.starts_with(left),
            "seed {seed}: not a prefix of what was written"
        );
        let mut replay = Replay::new(identity);
        let Ok(report) = replay.segment(left) else {
            assert_eq!(synced, 0, "seed {seed}: the header was synced");
            continue;
        };
        let last = replay.state().last_index().unwrap_or(0);
        assert!(
            last >= synced,
            "seed {seed}: entry {synced} was synced, {last} is left"
        );
        if matches!(report.stop, Stop::Invalid(_)) {
            torn += 1;
            assert!(report.valid_len < left.len());
        }
        most = most.max(last);
    }
    assert!(torn > 20, "only {torn} torn tails");
    assert_eq!(most, 6);
}

#[test]
fn a_network_delays_loses_and_duplicates() {
    let mut rng = Rng::new(11);
    let mut net = Net::new(3, NetConfig::reliable());
    for _ in 0..100 {
        let sent = net.send(&mut rng, 0, 1);
        assert_eq!(sent.copies(), 1);
        assert!((200..=2_000).contains(&sent.delays[0].unwrap()));
    }

    net.set_config(NetConfig {
        drop_permille: 200,
        duplicate_permille: 200,
        ..NetConfig::lossy()
    });
    let (mut lost, mut twice, mut late) = (0, 0, 0);
    for _ in 0..1000 {
        let sent = net.send(&mut rng, 0, 1);
        match sent.copies() {
            0 => lost += 1,
            2 => twice += 1,
            _ => {}
        }
        late += sent
            .delays
            .iter()
            .flatten()
            .filter(|&&delay| delay > 20_000)
            .count();
    }
    assert!((100..300).contains(&lost), "{lost} lost");
    assert!((60..260).contains(&twice), "{twice} duplicated");
    assert!(late > 10, "{late} held back");
}

#[test]
fn links_are_cut_and_healed() {
    let mut rng = Rng::new(12);
    let mut net = Net::new(4, NetConfig::reliable());
    let open = |net: &Net| -> Vec<(NodeId, NodeId)> {
        (0..4)
            .flat_map(|from| (0..4).map(move |to| (from, to)))
            .filter(|&(from, to)| from != to && !net.is_blocked(from, to))
            .collect()
    };
    assert_eq!(open(&net).len(), 12);

    net.partition(&[&[0, 1], &[2]]);
    assert_eq!(open(&net), [(0, 1), (1, 0)], "node 3 is in no group");
    assert_eq!(net.send(&mut rng, 0, 2).copies(), 0);
    assert_eq!(net.send(&mut rng, 0, 1).copies(), 1);

    net.heal();
    net.block(0, 1);
    assert!(
        net.is_blocked(0, 1) && !net.is_blocked(1, 0),
        "one way only"
    );
    net.unblock(0, 1);
    net.isolate(3);
    assert_eq!(open(&net).len(), 6);
    net.heal();
    assert_eq!(open(&net).len(), 12);

    // A message on its way does not survive a cut or a reset of its link.
    let sent = net.send(&mut rng, 0, 1);
    assert!(net.arrives(0, 1, sent.epoch));
    net.block(0, 1);
    assert!(!net.arrives(0, 1, sent.epoch));
    net.heal();
    assert!(net.arrives(0, 1, sent.epoch));
    net.reset(1, 0);
    assert!(!net.arrives(0, 1, sent.epoch));
    let again = net.send(&mut rng, 0, 1);
    assert!(net.arrives(0, 1, again.epoch));
    assert!(net.arrives(0, 2, sent.epoch), "other links are not reset");
}

#[test]
fn a_store_applies_entries_in_order() {
    let mut store = KvStore::new();
    let set = |key: &str, value: &str| Op::Set {
        key: key.into(),
        value: value.into(),
    };
    let append = |key: &str, value: &str| Op::Append {
        key: key.into(),
        value: value.into(),
    };
    store.apply(1, &set("a", "1").encode()).unwrap();
    store.apply(2, &append("a", "2").encode()).unwrap();
    store.apply(3, &append("b", "x").encode()).unwrap();
    store.apply(4, &[]).unwrap();
    assert_eq!(store.get(b"a"), Some(&b"12"[..]));
    assert_eq!((store.len(), store.applied()), (2, 4));
    assert_eq!(
        store.apply(6, &[]),
        Err(ApplyError::OutOfOrder {
            expected: 5,
            found: 6
        })
    );
    assert_eq!(store.apply(5, &[9, 9]), Err(ApplyError::Malformed));
    assert_eq!(store.applied(), 4);
    store
        .apply(5, &Op::Delete { key: "b".into() }.encode())
        .unwrap();
    assert_eq!(store.get(b"b"), None);

    // The same contents by another way have the same digest; the same
    // operations in another order do not.
    let mut other = KvStore::new();
    other.apply(1, &set("a", "12").encode()).unwrap();
    assert_eq!(other.digest(), store.digest());
    let mut swapped = KvStore::new();
    swapped.apply(1, &append("a", "2").encode()).unwrap();
    swapped.apply(2, &append("a", "1").encode()).unwrap();
    assert_ne!(swapped.digest(), store.digest());
    assert!(KvStore::new().is_empty());

    let mut rng = Rng::new(1);
    for number in 0..200 {
        let payload = Op::random(&mut rng, number);
        let op = Op::decode(&payload).expect("a random operation is one");
        assert_eq!(op.encode(), payload);
    }
    assert_eq!(Op::decode(&[1, 9, 0, 0, 0, b'k']), None);
}

// ---- the checks, on replicas written by hand ----

/// A replica that is what the test says it is.
#[derive(Clone, Default)]
struct Fake {
    term: u64,
    leader: bool,
    first: u64,
    /// Term and payload of the entries from `first` on.
    log: Vec<(u64, &'static str)>,
    commit: u64,
    digest: u64,
}

impl Fake {
    fn new(term: u64, log: &[(u64, &'static str)]) -> Self {
        Self {
            term,
            first: 1,
            log: log.to_vec(),
            ..Self::default()
        }
    }

    fn leader(mut self) -> Self {
        self.leader = true;
        self
    }

    fn commit(mut self, commit: u64) -> Self {
        self.commit = commit;
        self
    }
}

impl Replica for Fake {
    fn view(&self) -> View {
        View {
            term: self.term,
            leader: self.leader,
            first_index: self.first,
            last_index: self.first + self.log.len() as u64 - 1,
            commit: self.commit,
        }
    }

    fn entry(&self, index: u64) -> Option<EntryId> {
        let (term, payload) = self.log.get(index.checked_sub(self.first)? as usize)?;
        Some(EntryId::of(*term, payload.as_bytes()))
    }

    fn state_digest(&self) -> u64 {
        self.digest
    }
}

/// Shows every replica to the checker in turn, as steps without applied
/// entries.
fn observe(checker: &mut Checker, replicas: &[Fake]) -> Result<(), Violation> {
    let shown: Vec<Option<&Fake>> = replicas.iter().map(Some).collect();
    (0..replicas.len()).try_for_each(|node| checker.observe(node, &[], &shown))
}

fn kind(result: Result<(), Violation>) -> Option<Kind> {
    result.err().map(|violation| violation.kind)
}

const A: (u64, &str) = (1, "a");
const B: (u64, &str) = (1, "b");
const C: (u64, &str) = (2, "c");
const D: (u64, &str) = (2, "d");

#[test]
fn two_leaders_in_one_term_violate_election_safety() {
    let mut checker = Checker::new(3);
    let group = [
        Fake::new(1, &[]).leader(),
        Fake::new(2, &[]).leader(),
        Fake::new(2, &[]),
    ];
    assert_eq!(
        observe(&mut checker, &group),
        Ok(()),
        "leaders of different terms"
    );
    assert_eq!(checker.terms_led(), 2);

    // The leader of term 1 is gone; another node claims the term later.
    let group = [
        Fake::new(2, &[]),
        Fake::new(2, &[]).leader(),
        Fake::new(1, &[]).leader(),
    ];
    let violation = observe(&mut checker, &group).unwrap_err();
    assert_eq!(violation.kind, Kind::ElectionSafety);
    assert!(
        violation
            .to_string()
            .starts_with("election safety: node 2 and node 0")
    );
}

#[test]
fn logs_that_agree_on_an_entry_and_not_before_it_violate_log_matching() {
    let mut checker = Checker::new(2);
    // Different entries of different terms at the end: one will give way.
    let group = [
        Fake::new(2, &[A, B, C]),
        Fake::new(3, &[A, B, (3, "x"), (3, "y")]),
    ];
    assert_eq!(observe(&mut checker, &group), Ok(()));
    // The same term at index 3, and index 2 differs.
    let group = [Fake::new(2, &[A, B, C]), Fake::new(2, &[A, A, C])];
    assert_eq!(kind(observe(&mut checker, &group)), Some(Kind::LogMatching));
    // The same term and another payload at one index.
    let group = [Fake::new(2, &[A, C]), Fake::new(2, &[A, D])];
    assert_eq!(kind(observe(&mut checker, &group)), Some(Kind::LogMatching));

    // Entries that a snapshot replaced are not compared.
    let mut short = Fake::new(2, &[C]);
    short.first = 3;
    let group = [Fake::new(2, &[A, B, C]), short];
    assert_eq!(observe(&mut Checker::new(2), &group), Ok(()));
}

#[test]
fn a_committed_entry_that_changes_violates_commit_safety() {
    let mut checker = Checker::new(2);
    let group = [Fake::new(1, &[A]).commit(1), Fake::new(1, &[A])];
    assert_eq!(observe(&mut checker, &group), Ok(()));
    assert_eq!(checker.committed_index(), 1);

    // Another replica commits something else at the index.
    let group = [Fake::new(1, &[A]).commit(1), Fake::new(2, &[C]).commit(1)];
    assert_eq!(
        kind(observe(&mut checker, &group)),
        Some(Kind::CommitSafety)
    );

    // A commit index goes back.
    let mut checker = Checker::new(1);
    assert_eq!(
        observe(&mut checker, &[Fake::new(1, &[A, B]).commit(2)]),
        Ok(())
    );
    let back = observe(&mut checker, &[Fake::new(1, &[A, B]).commit(1)]);
    assert_eq!(kind(back), Some(Kind::CommitSafety));
    // Not after a restart: the node may have to learn it again.
    let mut checker = Checker::new(1);
    assert_eq!(
        observe(&mut checker, &[Fake::new(1, &[A, B]).commit(2)]),
        Ok(())
    );
    checker.restarted(0);
    assert_eq!(
        observe(&mut checker, &[Fake::new(1, &[A, B]).commit(1)]),
        Ok(())
    );
    // But it must come back with the same entries.
    checker.restarted(0);
    let changed = observe(&mut checker, &[Fake::new(1, &[A, A]).commit(2)]);
    assert_eq!(kind(changed), Some(Kind::CommitSafety));

    // A commit index beyond the log.
    let beyond = observe(&mut Checker::new(1), &[Fake::new(1, &[A]).commit(2)]);
    assert_eq!(kind(beyond), Some(Kind::CommitSafety));
}

#[test]
fn a_leader_without_a_committed_entry_violates_leader_completeness() {
    let mut checker = Checker::new(3);
    let group = [
        Fake::new(1, &[A, B]).leader().commit(2),
        Fake::new(1, &[A, B]),
        Fake::new(1, &[A]),
    ];
    assert_eq!(observe(&mut checker, &group), Ok(()));

    // A leader of a later term that holds everything committed.
    let mut group = group.to_vec();
    group[0].leader = false;
    group[1] = Fake::new(2, &[A, B, C]).leader();
    assert_eq!(observe(&mut checker, &group), Ok(()));

    // A leader of a later term that does not.
    group[1] = Fake::new(2, &[A, B, C]);
    group[2] = Fake::new(3, &[A, (3, "x")]).leader();
    let violation = observe(&mut checker, &group).unwrap_err();
    assert_eq!(violation.kind, Kind::LeaderCompleteness, "{violation}");

    // A leader of an earlier term that has not heard of a later one, and
    // lacks what was committed since, violates nothing.
    let mut checker = Checker::new(2);
    let group = [
        Fake::new(1, &[A]).leader(),
        Fake::new(2, &[A, C]).leader().commit(2),
    ];
    assert_eq!(observe(&mut checker, &group), Ok(()));
    assert_eq!(observe(&mut checker, &group), Ok(()));
}

#[test]
fn replicas_that_apply_different_entries_violate_state_machine_safety() {
    let a = EntryId::of(1, b"a");
    let b = EntryId::of(1, b"b");
    let c = EntryId::of(2, b"c");
    let group = [Fake::new(1, &[A, B]), Fake::new(1, &[A, B])];
    let shown: Vec<Option<&Fake>> = group.iter().map(Some).collect();

    let mut checker = Checker::new(2);
    assert_eq!(checker.observe(0, &[(1, a), (2, b)], &shown), Ok(()));
    assert_eq!(checker.applied_index(0), Some(2));
    assert_eq!(checker.observe(1, &[(1, a)], &shown), Ok(()));
    let differs = checker.observe(1, &[(2, c)], &shown);
    assert_eq!(kind(differs), Some(Kind::StateMachineSafety));

    // Out of order, and with a gap.
    let mut checker = Checker::new(2);
    assert_eq!(checker.observe(0, &[(1, a)], &shown), Ok(()));
    let again = checker.observe(0, &[(1, a)], &shown);
    assert_eq!(kind(again), Some(Kind::StateMachineSafety));
    let mut checker = Checker::new(2);
    let gap = checker.observe(0, &[(1, a), (3, c)], &shown);
    assert_eq!(kind(gap), Some(Kind::StateMachineSafety));

    // A replica that starts again applies its log again, and must apply
    // the same.
    let mut checker = Checker::new(2);
    assert_eq!(checker.observe(0, &[(1, a), (2, b)], &shown), Ok(()));
    checker.restarted(0);
    assert_eq!(checker.observe(0, &[(1, a)], &shown), Ok(()));
    let other = checker.observe(0, &[(2, c)], &shown);
    assert_eq!(kind(other), Some(Kind::StateMachineSafety));

    // An applied entry that is not the one committed at its index.
    let mut checker = Checker::new(2);
    let committed = [Fake::new(1, &[A, B]).commit(2), Fake::new(1, &[A, B])];
    let shown: Vec<Option<&Fake>> = committed.iter().map(Some).collect();
    let uncommitted = checker.observe(0, &[(1, a), (2, c)], &shown);
    assert_eq!(kind(uncommitted), Some(Kind::StateMachineSafety));
}

#[test]
fn state_machines_that_differ_after_an_index_violate_state_machine_safety() {
    use super::StoreEvent::{Applied, Restored};
    let applied = |index, state| Applied {
        index,
        state,
        time: None,
    };
    let mut checker = Checker::new(3);
    let first = [applied(1, 11), applied(2, 22), applied(3, 33)];
    assert_eq!(checker.observe_store(0, &first), Ok(()));
    assert_eq!(checker.observe_store(1, &first[..2]), Ok(()));
    // A state machine that is loaded from a snapshot goes on behind it,
    // and holds what the others held there.
    let restored = Restored {
        index: 3,
        state: 33,
    };
    assert_eq!(checker.observe_store(2, &[restored]), Ok(()));
    assert_eq!(checker.observe_store(2, &[applied(4, 44)]), Ok(()));
    assert_eq!(checker.observe_store(0, &[applied(4, 44)]), Ok(()));
    // Also one that had applied entries before.
    assert_eq!(checker.observe_store(1, &[restored]), Ok(()));

    let safety = Some(Kind::StateMachineSafety);
    // Another state after the same index, applied or loaded.
    assert_eq!(kind(checker.observe_store(1, &[applied(4, 45)])), safety);
    let other = Restored {
        index: 4,
        state: 45,
    };
    assert_eq!(kind(checker.observe_store(1, &[other])), safety);
    // An entry applied twice, one left out, and a snapshot of the past.
    assert_eq!(kind(checker.observe_store(0, &[applied(4, 44)])), safety);
    assert_eq!(kind(checker.observe_store(0, &[applied(6, 66)])), safety);
    assert_eq!(kind(checker.observe_store(0, &[restored])), safety);
    assert_eq!(kind(checker.restored(0, 3)), None);
    let entry = EntryId::of(1, b"e");
    assert_eq!(checker.observe_applied(0, &[(4, entry)]), Ok(()));
    assert_eq!(kind(checker.restored(0, 3)), safety);
    // A node that starts again applies from where its disk says.
    checker.restarted(0);
    assert_eq!(checker.observe_store(0, &first[..1]), Ok(()));
}

#[test]
fn the_times_of_entries_do_not_go_back_along_the_log() {
    use super::StoreEvent::Applied;
    let applied = |index, time| Applied {
        index,
        state: index,
        time,
    };
    let mut checker = Checker::new(2);
    let log = [
        applied(1, Some(500)),
        applied(2, None),
        applied(3, Some(500)),
        applied(4, Some(900)),
    ];
    assert_eq!(checker.observe_store(0, &log), Ok(()));
    assert_eq!(checker.observe_store(1, &log[..2]), Ok(()));
    let time = Some(Kind::EntryTime);
    // Another time for the same entry, and a time before an earlier one.
    assert_eq!(
        kind(checker.observe_store(1, &[applied(3, Some(501))])),
        time
    );
    assert_eq!(
        kind(checker.observe_store(0, &[applied(5, Some(899))])),
        time
    );
}

#[test]
fn a_group_has_converged_when_all_agree_on_everything() {
    let a = EntryId::of(1, b"a");
    let c = EntryId::of(2, b"c");
    let agreed = [
        Fake::new(2, &[A, C]).leader().commit(2),
        Fake::new(2, &[A, C]).commit(2),
        Fake::new(2, &[A, C]).commit(2),
    ];
    let check = |group: &[Fake], down: Option<usize>, applied: u64| {
        // What the nodes applied is reported while the group is in order.
        let mut checker = Checker::new(3);
        let before: Vec<Option<&Fake>> = agreed.iter().map(Some).collect();
        for node in 0..3 {
            let entries = [(1, a), (2, c)];
            let entries = &entries[..if node == 2 { applied as usize } else { 2 }];
            checker.observe(node, entries, &before).unwrap();
        }
        let mut shown: Vec<Option<&Fake>> = group.iter().map(Some).collect();
        if let Some(down) = down {
            shown[down] = None;
        }
        checker.converged(&shown).map_err(|violation| {
            assert_eq!(violation.kind, Kind::NotConverged);
            violation.detail
        })
    };
    assert_eq!(check(&agreed, None, 2), Ok(()));

    let failure = |change: fn(&mut [Fake]), down: Option<usize>, applied: u64| {
        let mut group = agreed.to_vec();
        change(&mut group);
        check(&group, down, applied).unwrap_err()
    };
    assert_eq!(failure(|_| {}, Some(1), 2), "node 1 is down");
    assert_eq!(
        failure(|group| group[0].leader = false, None, 2),
        "the leaders are []"
    );
    assert_eq!(
        failure(|group| group[1].leader = true, None, 2),
        "the leaders are [0, 1]"
    );
    assert!(failure(|group| group[2].term = 3, None, 2).contains("node 2 is in term 3"));
    assert!(failure(|group| group[0].commit = 1, None, 2).contains("committed 1 of 2"));
    assert!(failure(|group| group[1].commit = 1, None, 2).contains("node 1 holds 2 entries"));
    assert!(failure(|group| group[1].log.truncate(1), None, 2).contains("node 1 holds 1 entries"));
    assert!(failure(|_| {}, None, 1).contains("node 2 has applied 1 of 2"));
    assert!(failure(|group| group[2].digest = 9, None, 2).contains("state machines of node 2"));
}

// ---- the scheduler, with a node that does as it is told ----

/// Writes every proposal to its disk, syncs it, and then sends it to every
/// other node; keeps a record of what happened to it.
struct Scripted {
    id: NodeId,
    nodes: usize,
    seed: u64,
    found_on_disk: Option<Vec<u8>>,
    ticks: Vec<Now>,
    received: Vec<(NodeId, Vec<u8>)>,
    completions: Vec<(u64, Result<(), DiskError>)>,
    pending: Vec<u8>,
}

impl Replica for Scripted {
    fn view(&self) -> View {
        View::default()
    }

    fn entry(&self, _index: u64) -> Option<EntryId> {
        None
    }

    fn state_digest(&self) -> u64 {
        0
    }
}

impl Node for Scripted {
    type Message = Vec<u8>;
    type Config = ();

    fn start(boot: Boot<'_, ()>, _out: &mut Output<Vec<u8>>) -> Self {
        Self {
            id: boot.id,
            nodes: boot.nodes,
            seed: boot.seed,
            found_on_disk: boot.disk.read("file").map(<[u8]>::to_vec),
            ticks: Vec::new(),
            received: Vec::new(),
            completions: Vec::new(),
            pending: Vec::new(),
        }
    }

    fn step(&mut self, now: Now, input: Input<Vec<u8>>, out: &mut Output<Vec<u8>>) {
        match input {
            Input::Tick => self.ticks.push(now),
            Input::Receive { from, message } => self.received.push((from, message)),
            Input::Propose(payload) if payload == b"exit" => out.exit(),
            Input::Propose(payload) => {
                out.write(1, "file", 0, payload.clone());
                out.sync(2, "file");
                self.pending = payload;
            }
            Input::Storage { token, result } => {
                self.completions.push((token, result));
                if token == 2 {
                    for peer in (0..self.nodes).filter(|&peer| peer != self.id) {
                        out.send(peer, self.pending.clone());
                    }
                }
            }
        }
    }
}

#[test]
fn a_node_is_driven_by_ticks_messages_and_completions() {
    let mut world: World<Scripted> = World::new(1, Config::new(3, ()));
    world.propose(0, b"payload".to_vec()).unwrap();
    assert_eq!(world.disk(0).read("file"), None, "the write takes time");
    world.run_for(SECOND).unwrap();
    assert_eq!(world.now(), SECOND);

    let node = world.node(0).unwrap();
    assert_eq!(node.completions, [(1, Ok(())), (2, Ok(()))]);
    assert_eq!(world.disk(0).durable("file"), Some(&b"payload"[..]));
    for peer in [1, 2] {
        assert_eq!(
            world.node(peer).unwrap().received,
            [(0, b"payload".to_vec())]
        );
    }
    // A tick every 100 ms on the node's own clock, the first after less.
    for node in 0..3 {
        let ticks = &world.node(node).unwrap().ticks;
        assert!((9..=10).contains(&ticks.len()), "{} ticks", ticks.len());
        for pair in ticks.windows(2) {
            assert_eq!(pair[1].monotonic_ms - pair[0].monotonic_ms, 100);
            assert_eq!(pair[1].wall_ms - pair[0].wall_ms, 100);
        }
    }
    assert!(world.steps() > 30);
}

#[test]
fn a_node_starts_again_from_its_disk() {
    let mut world: World<Scripted> = World::new(2, Config::new(2, ()));
    world.propose(0, b"kept".to_vec()).unwrap();
    world.run_for(SECOND).unwrap();
    let seed = world.node(0).unwrap().seed;
    assert_ne!(seed, world.node(1).unwrap().seed);

    world.crash(0, Crash::Power);
    assert!(!world.is_up(0) && world.node(0).is_none());
    // Requests and messages to a node that is down go nowhere.
    world.propose(0, b"lost".to_vec()).unwrap();
    world.propose(1, b"unheard".to_vec()).unwrap();
    world.run_for(SECOND).unwrap();
    world.restart(0).unwrap();
    let node = world.node(0).unwrap();
    assert_eq!(node.found_on_disk.as_deref(), Some(&b"kept"[..]));
    assert!(node.received.is_empty() && node.ticks.is_empty());
    assert_ne!(node.seed, seed, "every start has its own seed");

    // A node that gives up is down, with what it wrote still there.
    world.propose(1, b"exit".to_vec()).unwrap();
    assert!(!world.is_up(1));
    world.restart(1).unwrap();
    assert_eq!(
        world.node(1).unwrap().found_on_disk.as_deref(),
        Some(&b"unheard"[..])
    );

    // With every node down and nothing on its way, nothing is left to do.
    world.crash(0, Crash::Process);
    world.crash(1, Crash::Process);
    while world.step().unwrap() {}
    assert!(!world.step().unwrap());
}

#[test]
fn a_stalled_node_finds_its_events_afterwards() {
    let mut world: World<Scripted> = World::new(3, Config::new(2, ()));
    world.run_for(SECOND).unwrap();
    let before = world.node(1).unwrap().ticks.len();
    world.stall(1, 3 * SECOND);
    world.propose(0, b"while stalled".to_vec()).unwrap();
    world.run_for(2 * SECOND).unwrap();
    let node = world.node(1).unwrap();
    assert_eq!(node.ticks.len(), before, "a stalled node does not tick");
    assert!(node.received.is_empty());

    world.run_for(2 * SECOND).unwrap();
    let node = world.node(1).unwrap();
    assert_eq!(node.received, [(0, b"while stalled".to_vec())]);
    // One tick was waiting; it shows how much time has passed.
    let gap = node.ticks[before].monotonic_ms - node.ticks[before - 1].monotonic_ms;
    assert!((3_000..3_200).contains(&gap), "a gap of {gap} ms");
    assert!((9..=11).contains(&(node.ticks.len() - before)));
}

#[test]
fn clocks_of_nodes_differ_and_can_be_changed() {
    let config = Config {
        clock_skew_ppm: 100_000,
        wall_offset_ms: 10_000,
        ..Config::new(4, ())
    };
    let mut world: World<Scripted> = World::new(4, config);
    world.run_for(10 * SECOND).unwrap();
    let clocks: Vec<Now> = (0..4).map(|node| world.clock(node)).collect();
    for (node, now) in clocks.iter().enumerate() {
        assert!((9_000..=11_000).contains(&now.monotonic_ms));
        // Ticks follow the node's clock, not simulated time.
        let ticks = world.node(node).unwrap().ticks.len() as u64;
        assert!(
            ticks.abs_diff(now.monotonic_ms / 100) <= 1,
            "{ticks} ticks at {now:?}"
        );
    }
    let rates: BTreeSet<u64> = clocks.iter().map(|now| now.monotonic_ms).collect();
    let walls: BTreeSet<u64> = clocks
        .iter()
        .map(|now| now.wall_ms - now.monotonic_ms)
        .collect();
    assert!(
        rates.len() > 1 && walls.len() > 1,
        "the clocks agree: {clocks:?}"
    );

    let before = world.clock(0);
    world.jump_wall_clock(0, -3_600_000);
    world.set_clock_rate(0, 1_000_000);
    world.run_for(SECOND).unwrap();
    let after = world.clock(0);
    assert_eq!(after.monotonic_ms - before.monotonic_ms, 2_000);
    assert_eq!(before.wall_ms - after.wall_ms, 3_600_000 - 2_000);
    let ticks = &world.node(0).unwrap().ticks;
    assert!(ticks.last().unwrap().wall_ms < before.wall_ms);
}

#[test]
fn messages_do_not_cross_a_cut_and_are_lost_with_a_reset() {
    let mut world: World<Scripted> = World::new(5, Config::new(3, ()));
    world.partition(&[&[0, 1], &[2]]);
    world.propose(0, b"one".to_vec()).unwrap();
    world.run_for(SECOND).unwrap();
    assert_eq!(world.node(1).unwrap().received.len(), 1);
    assert!(world.node(2).unwrap().received.is_empty());
    assert!(world.net().is_blocked(0, 2));

    world.heal();
    world.block(0, 1);
    world.propose(0, b"two".to_vec()).unwrap();
    world.run_for(SECOND).unwrap();
    assert_eq!(world.node(1).unwrap().received.len(), 1);
    assert_eq!(world.node(2).unwrap().received, [(0, b"two".to_vec())]);

    // Sent and still on its way when the connection is reset.
    world.heal();
    world.set_net(NetConfig {
        delay: (50_000, 50_000),
        ..NetConfig::reliable()
    });
    world.propose(0, b"three".to_vec()).unwrap();
    world.run_for(10_000).unwrap();
    world.reset_link(0, 1);
    world.isolate(2);
    world.run_for(SECOND).unwrap();
    assert_eq!(world.node(1).unwrap().received.len(), 1);
    assert_eq!(world.node(2).unwrap().received.len(), 1);
}

#[test]
fn a_duplicated_message_arrives_twice() {
    let config = Config {
        net: NetConfig {
            duplicate_permille: 1000,
            ..NetConfig::reliable()
        },
        ..Config::new(2, ())
    };
    let mut world: World<Scripted> = World::new(6, config);
    world.propose(0, b"twice".to_vec()).unwrap();
    world.run_for(SECOND).unwrap();
    assert_eq!(
        world.node(1).unwrap().received,
        vec![(0, b"twice".to_vec()); 2]
    );
}

// ---- a protocol under the simulation ----

fn toy(bug: Bug) -> ToyConfig {
    ToyConfig { tick_ms: 100, bug }
}

/// The settings of a group of toy nodes under every fault.
fn chaos_config(seed: u64, bug: Bug, nodes: usize) -> Config<ToyConfig> {
    // In some runs a majority may be down at once, even all nodes.
    let max_down = [nodes / 2, nodes / 2, nodes][(seed % 3) as usize];
    Config::chaos(nodes, toy(bug), max_down)
}

/// A group of toy nodes under every fault for a while.
fn chaos(seed: u64, bug: Bug, nodes: usize, span: u64) -> (World<Toy>, Result<(), Violation>) {
    let mut world = World::new(seed, chaos_config(seed, bug, nodes));
    let result = world.run_for(span);
    (world, result)
}

#[test]
fn a_quiet_group_elects_a_leader_and_replicates() {
    let config = Config {
        workload: Some(Workload::default()),
        ..Config::new(3, toy(Bug::None))
    };
    let mut world: World<Toy> = World::new(1, config);
    world.run_for(20 * SECOND).unwrap();
    world.settle(5 * SECOND).unwrap();
    let committed = world.checker().committed_index();
    assert!(committed > 50, "{committed} entries committed");
    assert_eq!(
        world.checker().terms_led(),
        1,
        "no reason for a second election"
    );
    let store = world.node(0).unwrap().store();
    assert_eq!(store.applied(), committed);
    assert!(!store.is_empty());
    for node in 1..3 {
        assert_eq!(world.node(node).unwrap().store(), store);
    }
}

#[test]
fn a_group_survives_the_loss_of_its_leader() {
    let config = Config {
        workload: Some(Workload::default()),
        ..Config::new(3, toy(Bug::None))
    };
    let mut world: World<Toy> = World::new(2, config);
    world.run_for(5 * SECOND).unwrap();
    let leader = (0..3)
        .find(|&node| world.node(node).unwrap().view().leader)
        .expect("a leader after five seconds");
    let before = world.checker().committed_index();
    world.crash(leader, Crash::Power);
    world.run_for(10 * SECOND).unwrap();
    assert!(
        world.checker().committed_index() > before + 10,
        "no progress without node {leader}"
    );
    assert_eq!(
        world.check_converged().unwrap_err().kind,
        Kind::NotConverged
    );
    world.settle(5 * SECOND).unwrap();
    assert!(world.checker().terms_led() >= 2);
}

#[test]
fn the_same_seed_gives_the_same_trace() {
    let run = |seed: u64, steps: u64| {
        let config = Config {
            record_trace: true,
            ..Config::chaos(3, toy(Bug::None), 3)
        };
        let mut world: World<Toy> = World::new(seed, config);
        while world.steps() < steps {
            assert!(world.step().expect("the protocol is correct"));
        }
        (world.trace().to_vec(), world.trace_hash(), world.now())
    };
    let mut hashes = BTreeSet::new();
    let mut everything = String::new();
    for seed in 0..8 {
        let (trace, hash, now) = run(seed, 4_000);
        let (again, hash_again, now_again) = run(seed, 4_000);
        if let Some(at) = (0..trace.len().min(again.len())).find(|&at| trace[at] != again[at]) {
            panic!(
                "seed {seed}: line {at} is {:?} and then {:?}",
                trace[at], again[at]
            );
        }
        assert_eq!(trace.len(), again.len(), "seed {seed}");
        assert_eq!((hash, now), (hash_again, now_again), "seed {seed}");
        assert!(trace.len() > 4_000);

        // A run is a prefix of a longer run with the same seed.
        let (longer, longer_hash, _) = run(seed, 5_000);
        assert_eq!(longer[..trace.len()], trace[..], "seed {seed}");
        assert_ne!(longer_hash, hash);

        hashes.insert(hash);
        everything.extend(trace);
    }
    assert_eq!(hashes.len(), 8, "different seeds give different runs");
    // The runs were not quiet ones.
    for event in [
        "crash Power",
        "crash Process",
        "start",
        "partition",
        "isolate",
        "block",
        "reset",
        "heal",
        "stall",
        "wall clock",
        "clock rate",
        "lost on the way",
        "to a node that is down",
        "propose",
        "applied",
        "disk",
        "[None, None]",
    ] {
        assert!(everything.contains(event), "no {event:?} in eight runs");
    }
}

#[test]
fn the_trace_is_only_kept_when_asked_for() {
    let mut world: World<Toy> = World::new(9, Config::chaos(3, toy(Bug::None), 1));
    let start = world.trace_hash();
    world.run_for(SECOND).unwrap();
    assert!(world.trace().is_empty());
    assert_ne!(world.trace_hash(), start);
}

#[test]
fn a_correct_protocol_violates_nothing_and_converges() {
    let (mut committed, mut terms, mut restarts) = (0, 0, 0);
    for seed in 0..60 {
        let nodes = [3, 3, 5, 4][(seed % 4) as usize];
        let (mut world, result) = chaos(seed, Bug::None, nodes, 30 * SECOND);
        if let Err(violation) = result {
            panic!("seed {seed}, {nodes} nodes: {violation}");
        }
        restarts += (0..nodes).filter(|&node| !world.is_up(node)).count();
        if let Err(violation) = world.settle(20 * SECOND) {
            panic!("seed {seed}, {nodes} nodes, after the faults: {violation}");
        }
        committed += world.checker().committed_index();
        terms += world.checker().terms_led();
    }
    // The faults left room for work, and made work for the protocol.
    assert!(committed > 60 * 20, "{committed} entries committed in all");
    assert!(terms > 60 * 3, "{terms} terms led in all");
    assert!(
        restarts > 10,
        "{restarts} nodes down at the end of the faults"
    );
}

/// The first seed with which a protocol with this bug is caught, and what
/// it is caught at.
fn caught(bug: Bug, expected: Option<Kind>) -> Option<(u64, Violation)> {
    (0..300).find_map(|seed| {
        let (_, result) = chaos(seed, bug, 3, 30 * SECOND);
        let violation = result.err()?;
        expected
            .is_none_or(|kind| kind == violation.kind)
            .then_some((seed, violation))
    })
}

#[test]
fn a_node_that_votes_twice_breaks_election_safety() {
    let (seed, violation) = caught(Bug::DoubleVote, Some(Kind::ElectionSafety)).expect("caught");
    println!("seed {seed}: {violation}");
}

#[test]
fn a_node_that_votes_for_a_stale_log_breaks_leader_completeness() {
    let found = caught(Bug::StaleVote, Some(Kind::LeaderCompleteness));
    let (seed, violation) = found.expect("caught");
    println!("seed {seed}: {violation}");
}

#[test]
fn a_follower_that_does_not_check_its_log_breaks_log_matching() {
    let (seed, violation) = caught(Bug::SkipPrevCheck, Some(Kind::LogMatching)).expect("caught");
    println!("seed {seed}: {violation}");
}

#[test]
fn a_node_that_applies_what_is_not_committed_breaks_state_machine_safety() {
    let found = caught(Bug::ApplyUncommitted, Some(Kind::StateMachineSafety));
    let (seed, violation) = found.expect("caught");
    println!("seed {seed}: {violation}");
}

/// Disks that take long to sync, and crashes that are mostly power losses
/// of any number of nodes: what it takes to lose something that was
/// acknowledged too early.
fn slow_disks(seed: u64, bug: Bug) -> Config<ToyConfig> {
    let nemesis = Nemesis {
        interval: (50_000, 500_000),
        max_down: 3,
        stalls: false,
        clocks: false,
        ..Nemesis::all(3)
    };
    Config {
        disk: DiskConfig {
            sync_latency: (20_000, 300_000),
            ..DiskConfig::default()
        },
        nemesis: Some(nemesis),
        ..chaos_config(seed, bug, 3)
    }
}

#[test]
fn a_node_that_does_not_wait_for_its_disk_is_caught() {
    let found = (0..300).find_map(|seed| {
        let mut world: World<Toy> = World::new(seed, slow_disks(seed, Bug::AckBeforeSync));
        Some((seed, world.run_for(30 * SECOND).err()?))
    });
    let (seed, violation) = found.expect("caught");
    println!("seed {seed}: {violation}");

    // The same disks and faults do nothing to a node that waits.
    for seed in 0..30 {
        let mut world: World<Toy> = World::new(seed, slow_disks(seed, Bug::None));
        if let Err(violation) = world.run_for(30 * SECOND) {
            panic!("seed {seed}: {violation}");
        }
        if let Err(violation) = world.settle(20 * SECOND) {
            panic!("seed {seed}, after the faults: {violation}");
        }
    }
}

#[test]
fn a_violation_is_found_again_with_its_seed() {
    let (seed, violation) = caught(Bug::DoubleVote, None).expect("caught");
    let (world, again) = chaos(seed, Bug::DoubleVote, 3, 30 * SECOND);
    assert_eq!(again, Err(violation));
    let (other, _) = chaos(seed, Bug::DoubleVote, 3, 30 * SECOND);
    assert_eq!(
        (world.trace_hash(), world.steps()),
        (other.trace_hash(), other.steps())
    );
}

#[test]
fn a_node_whose_disk_fails_gives_up_and_recovers() {
    let config = Config {
        workload: Some(Workload::default()),
        ..Config::new(3, toy(Bug::None))
    };
    let mut world: World<Toy> = World::new(4, config);
    world.run_for(3 * SECOND).unwrap();
    let failing = DiskConfig {
        sync_error_permille: 1000,
        ..DiskConfig::default()
    };
    world.disk_mut(1).set_config(failing);
    world.run_for(3 * SECOND).unwrap();
    assert!(!world.is_up(1), "the node went on after a failed sync");
    world.run_for(3 * SECOND).unwrap();
    world.settle(5 * SECOND).unwrap();
    assert!(world.is_up(1));
}

#[test]
fn a_flipped_bit_on_a_disk_is_part_of_the_run() {
    let nemesis = Nemesis {
        corruption: true,
        partitions: false,
        stalls: false,
        clocks: false,
        ..Nemesis::all(1)
    };
    let run = |seed: u64| {
        let config = Config {
            nemesis: Some(nemesis),
            record_trace: true,
            ..Config::chaos(3, toy(Bug::None), 1)
        };
        let mut world: World<Toy> = World::new(seed, config);
        // The protocol does not claim to survive this; only the harness
        // is looked at.
        let _ = world.run_for(20 * SECOND);
        let flips = world
            .trace()
            .iter()
            .filter(|line| line.contains("corrupt Some"))
            .count();
        (flips, world.trace_hash())
    };
    let flips: usize = (0..5).map(|seed| run(seed).0).sum();
    assert!(flips > 0, "no bit was flipped in five runs");
    assert_eq!(run(1), run(1));
}
