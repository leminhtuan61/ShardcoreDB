//! The shards of a node under the faults that need more than a network
//! and a power switch: disks that fail, write short and cannot be read,
//! and bits that flip on a disk; and what the checks of every shard and of
//! the clients' history catch.
//!
//! The run with flipped bits is not one that violates nothing, so it is
//! not among the presets of `many_seeds`. `flipped_bit_seeds` runs it on
//! many seeds and prints how each ended; `one_seed` knows it as
//! `corruption`:
//!
//! ```sh
//! SIM_SEEDS=0..300 cargo test -p shardcoredb-replication --release -- --ignored flipped_bit_seeds --nocapture
//! SIM_PRESET=corruption SIM_SEED=17 cargo test -p shardcoredb-replication -- --ignored one_seed --nocapture
//! ```

use std::collections::BTreeMap;

use super::*;
use crate::commit::{CommitQueue, Step};
use crate::wal::{Identity, Replay, ReplayError, Stop};

/// A nemesis that only takes nodes down and starts them.
fn crashing(max_down: usize, power_loss: bool) -> Nemesis {
    Nemesis {
        crashes: true,
        power_loss,
        ..only(Nemesis::all(max_down))
    }
}

/// Disks on which five writes in a thousand fail, five end early and five
/// syncs fail, and one start in twenty cannot read its files, under power
/// losses of a minority. A shard stops at the first error of its file and
/// its node ends; the nemesis starts it again.
fn disk_errors(seed: u64, nodes: usize, node: ShardNodeConfig) -> Settings {
    Config {
        disk: DiskConfig {
            write_error_permille: 5,
            sync_error_permille: 5,
            short_write_permille: 5,
            read_error_permille: 50,
            ..DiskConfig::default()
        },
        nemesis: Some(Nemesis {
            interval: (100_000, 1_000_000),
            ..crashing(nodes / 2, true)
        }),
        ..quiet(seed, nodes, node)
    }
}

/// Processes that die, a minority at a time; one in five finds a bit of
/// one of its files flipped when it starts again.
fn corruption(seed: u64, nodes: usize, node: ShardNodeConfig) -> Settings {
    Config {
        nemesis: Some(Nemesis {
            interval: (100_000, 1_000_000),
            corruption: true,
            ..crashing(nodes / 2, false)
        }),
        ..quiet(seed, nodes, node)
    }
}

pub(super) const DISK_ERRORS: Preset = ("disk-errors", disk_errors);
pub(super) const CORRUPTION: Preset = ("corruption", corruption);

/// How a run ended.
#[derive(Clone, Debug)]
enum End {
    Clean(Tally),
    Violation(Violation),
    /// A node refused to go on: the message of its panic.
    Panic(String),
}

fn run_caught(seed: u64, settings: Settings) -> End {
    let run = std::panic::AssertUnwindSafe(|| run(seed, settings).1);
    match std::panic::catch_unwind(run) {
        Ok(Ok(tally)) => End::Clean(tally),
        Ok(Err(violation)) => End::Violation(violation),
        Err(panic) => End::Panic(
            panic
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
                .unwrap_or_default(),
        ),
    }
}

// ---- every shard is checked ----

/// A fault that loses part of a log is caught in a shard that the node
/// does not show to the checks of the world: the nodes show their first
/// shard, and the violation is in another.
#[test]
fn a_lost_log_is_caught_in_a_shard_the_world_does_not_look_at() {
    let node = |fault| ShardNodeConfig {
        shards: 3,
        checked_shard: 0,
        fault,
        ..ShardNodeConfig::default()
    };
    let mut found = Vec::new();
    for fault in [Fault::KeepTornTail, Fault::SendBeforePersist] {
        for seed in 0..40 {
            let End::Violation(violation) = run_caught(seed, power(seed, 3, node(fault))) else {
                continue;
            };
            let elsewhere = ["shard 1: ", "shard 2: "]
                .iter()
                .any(|shard| violation.detail.starts_with(shard));
            if elsewhere {
                println!("{fault:?}, seed {seed}: {violation}");
                assert!(
                    !matches!(violation.kind, Kind::NotConverged | Kind::Linearizability),
                    "{violation}"
                );
                // The same seed without the fault violates nothing.
                let clean = run_caught(seed, power(seed, 3, node(Fault::None)));
                assert!(matches!(clean, End::Clean(_)), "seed {seed}: {clean:?}");
                found.push((fault, seed));
                break;
            }
        }
    }
    assert!(!found.is_empty(), "no violation outside the first shard");
}

// ---- disks that fail ----

/// The node a line of a trace is about, if the line is about one.
fn node_of_line(line: &str) -> Option<&str> {
    line.split_whitespace()
        .find(|word| word.starts_with('n') && word[1..].parse::<usize>().is_ok())
}

/// A shard stops at the first error of its file, and its node ends and
/// starts over from what the disk holds: the part of a record that a
/// short write left is cut off like a torn tail, and nothing that was
/// acknowledged depended on an operation that failed. The preset is among
/// those that `every_preset_violates_nothing` runs; this looks at one run
/// of it more closely.
#[test]
fn a_node_ends_after_every_error_of_its_disk() {
    let seed = 1;
    let settings = Config {
        record_trace: true,
        ..disk_errors(seed, nodes_of(seed), node_of(seed))
    };
    let (world, result) = run(seed, settings);
    let tally = result.unwrap();
    assert!(tally.done > 30, "{tally:?}");

    let trace = world.trace();
    let failed = |line: &str| line.contains(" disk ") && line.contains("Err(");
    let short = trace
        .iter()
        .filter(|line| line.contains("Err(Short"))
        .count();
    let errors = trace.iter().filter(|line| failed(line)).count();
    assert!(
        short > 0 && errors > short,
        "{errors} errors, {short} short"
    );
    // What comes next for the node of an error is its end, not a start.
    for (at, line) in trace.iter().enumerate().filter(|(_, line)| failed(line)) {
        let node = node_of_line(line).expect("a node");
        let fate = trace[at + 1..].iter().find(|line| {
            node_of_line(line) == Some(node)
                && [" exit", " crash ", " start"]
                    .iter()
                    .any(|fate| line.contains(fate))
        });
        let fate = fate.expect("the node went on after an error");
        assert!(!fate.contains(" start"), "{line}, then {fate}");
    }
}

/// A node that cannot read a file when it starts does nothing, to no
/// file, and ends.
#[test]
fn a_node_that_cannot_read_its_files_does_not_start() {
    let mut world: World<ShardNode> = World::new(5, quiet(5, 3, node(Fault::None)));
    world.run_for(3 * SECOND).unwrap();
    world.crash(1, Crash::Process);
    let held = world.disk(1).read(&segment_file(0, 0)).unwrap().to_vec();
    world.disk_mut(1).set_config(DiskConfig {
        read_error_permille: 1000,
        ..DiskConfig::default()
    });
    world.restart(1).unwrap();
    assert!(!world.is_up(1), "the node started without its files");
    world.run_for(SECOND).unwrap();
    assert_eq!(world.disk(1).read(&segment_file(0, 0)).unwrap(), held);

    world.disk_mut(1).set_config(DiskConfig::default());
    world.restart(1).unwrap();
    world.run_for(SECOND).unwrap();
    assert!(world.is_up(1));
    finish(&mut world).unwrap();
}

/// A node that takes a failed write or sync for done acknowledges records
/// that its file does not hold, and loses them when it starts again.
#[test]
fn a_failed_disk_operation_that_is_taken_as_done_is_caught() {
    lost_log(caught(Fault::TrustFailedDisk, DISK_ERRORS, 40).1);
}

// ---- a read and the applied index ----

/// A member that has just become the leader and is behind with applying:
/// `committed` appends of earlier leaders are in its log, all of them
/// acknowledged to their clients, and its store holds the first `applied`
/// of them. A read arrives, with an append behind it, and the read index
/// comes back as the commit index. The member applies one entry at a time
/// and answers when its [`CommitQueue`] says so.
///
/// With `wait` the queue is given the read index. Without, it is told
/// that the read may run at once, which is what a member does that takes
/// the confirmation that it leads for all a read needs.
///
/// Returns what the history of the clients checks as.
fn late_apply(committed: u64, applied: u64, wait: bool) -> Result<(), Violation> {
    let key = || b"k".to_vec();
    let element = |id: u64| format!("{id};").into_bytes();
    let mut history = History::new();
    let mut store = Vec::new();
    for id in 1..=committed {
        let action = Action::Append {
            key: key(),
            element: element(id),
        };
        history.invoke(id, id * 10, action);
        history.complete(id, id * 10 + 5, Outcome::Done(Vec::new()));
        if id <= applied {
            store.extend(element(id));
        }
    }
    let (read, append) = (committed + 1, committed + 2);
    let mut now = 1_000;
    let mut queue: CommitQueue<u64> = CommitQueue::new(applied);
    history.invoke(read, now, Action::Read { key: key() });
    queue.push_read(read);
    let action = Action::Append {
        key: key(),
        element: element(append),
    };
    history.invoke(append, now, action);
    queue.push_write(append);
    // The entry this member began its term with is behind those of the
    // earlier leaders, and the append behind that.
    queue.proposed(2, committed + 2, 1);
    let batch = queue.seal_reads().expect("a read was queued");
    queue.read_confirmed(batch, if wait { committed } else { 0 });

    let answer = |queue: &mut CommitQueue<u64>, history: &mut History, store: &[u8], now| {
        while let Some(id) = queue.next_read() {
            history.complete(id, now, Outcome::Done(store.to_vec()));
        }
    };
    answer(&mut queue, &mut history, &store, now);
    for index in applied + 1..=committed + 2 {
        now += 10;
        let term = if index <= committed { 1 } else { 2 };
        queue.begin_entry(term, index);
        // An entry of an earlier leader holds one append; the first entry
        // of this term holds nothing.
        if index != committed + 1 {
            loop {
                match queue.next_op() {
                    Step::Read(id) => history.complete(id, now, Outcome::Done(store.clone())),
                    Step::Apply(ticket) => {
                        let id = if index <= committed { index } else { append };
                        store.extend(element(id));
                        if let Some(id) = ticket {
                            history.complete(id, now, Outcome::Done(Vec::new()));
                        }
                        break;
                    }
                    Step::Hold => panic!("the read is confirmed"),
                }
            }
        }
        queue.end_entry();
        answer(&mut queue, &mut history, &store, now);
    }
    assert!(queue.is_empty());
    assert_eq!(history.outcomes(), (committed as usize + 2, 0, 0));
    history.check()
}

/// A read must not run before the member has applied its log up to the
/// read index: the entries below it may hold writes that an earlier
/// leader acknowledged. A member that lets it is caught by the check of
/// the clients' history whenever it was behind.
#[test]
fn a_read_that_does_not_wait_for_its_read_index_is_caught_whenever_the_store_is_behind() {
    let mut caught = 0;
    for committed in 1..=6 {
        for applied in 0..=committed {
            late_apply(committed, applied, true).unwrap();
            let hasty = late_apply(committed, applied, false);
            if applied == committed {
                // Nothing to wait for: the same run.
                hasty.unwrap();
                continue;
            }
            let violation = hasty.expect_err("a read of a store that is behind");
            assert_eq!(violation.kind, Kind::Linearizability, "{violation}");
            caught += 1;
        }
    }
    assert_eq!(caught, 21);
}

/// The same in a whole run. In the driver the store is never behind a
/// read index that is confirmed, so the nodes here are made to be: they
/// apply their entries three seconds late and answer reads at once.
#[test]
fn a_read_answered_before_its_read_index_is_applied_is_caught() {
    let violation = caught(Fault::ReadBeforeApplied, PARTITIONS, 40).1.unwrap();
    assert_eq!(violation.kind, Kind::Linearizability, "{violation}");
}

// ---- bits that flip ----

/// Index, term and payload of an entry read back.
type ReadEntry = (u64, u64, Vec<u8>);

/// What reading a member's log back gives: the length of its valid part
/// and the entries it holds, or `None` if the header is not one.
fn read_back(identity: Identity, bytes: &[u8]) -> Option<(usize, Stop, Vec<ReadEntry>)> {
    let mut replay = Replay::new(identity);
    match replay.segment(bytes) {
        Ok(report) => {
            let entries = replay
                .state()
                .entries()
                .map(|(index, entry)| (index, entry.term, entry.data.clone()))
                .collect();
            Some((report.valid_len, report.stop, entries))
        }
        Err(ReplayError::Header(_)) => None,
        Err(error) => panic!("a damaged log read as: {error}"),
    }
}

/// Every single flipped bit in the log file of a member is noticed when
/// the file is read back: the header is refused, or the records end
/// before the one with the bit, and what is read is a beginning of what
/// was written, never anything else.
#[test]
fn a_flipped_bit_in_a_log_is_noticed_wherever_it_is() {
    let mut world: World<ShardNode> = World::new(3, quiet(3, 3, node(Fault::None)));
    world.run_for(8 * SECOND).unwrap();
    world.crash(0, Crash::Process);
    let identity = Identity {
        cluster: 1,
        node: 1,
        shard: 0,
        shards: 1,
    };
    let whole = world.disk(0).read(&segment_file(0, 0)).unwrap().to_vec();
    let (valid, stop, entries) = read_back(identity, &whole).expect("a log");
    assert_eq!((valid, stop), (whole.len(), Stop::End));
    assert!(entries.len() > 10, "{} entries", entries.len());

    let (mut headers, mut tails) = (0, 0);
    let mut damaged = whole.clone();
    for bit in (0..whole.len() * 8).step_by(5) {
        let (byte, mask) = (bit / 8, 1u8 << (bit % 8));
        damaged[byte] ^= mask;
        match read_back(identity, &damaged) {
            None => headers += 1,
            Some((valid, stop, read)) => {
                assert!(valid <= byte, "bit {bit}: {valid} bytes are valid");
                assert!(matches!(stop, Stop::Invalid(_)), "bit {bit}: {stop:?}");
                assert_eq!(read, entries[..read.len()], "bit {bit}");
                tails += 1;
            }
        }
        damaged[byte] ^= mask;
    }
    assert!(headers > 0 && tails > headers, "{headers} and {tails}");
}

/// What becomes of groups whose members find a bit flipped in their log
/// when they start.
///
/// The flipped bit is noticed (the test above), and that is all: a member
/// cuts its log at the damage, as it does with what a power loss left of
/// a write, and comes back without the records behind it, entries and
/// votes that it had acknowledged among them. What follows is not safe.
/// Most often the protocol stops the member: its leader tells it to commit
/// an entry that it acknowledged and no longer holds, and it refuses to go
/// on. Now and then enough members have forgotten the same entry to elect
/// a leader without it, and a committed entry is gone; the checks report
/// that (the scripted test below shows it).
///
/// This test holds what can be held today: a run in which no bit that
/// matters is flipped violates nothing, and every other run is stopped by
/// the protocol or by a check of the logs.
#[test]
fn groups_with_flipped_bits_are_stopped_or_caught() {
    let (mut clean, mut stopped, mut caught) = (Tally::default(), 0, 0);
    for seed in 0..12 {
        let (nodes, node) = (nodes_of(seed), node_of(seed));
        match run_caught(seed, corruption(seed, nodes, node)) {
            End::Clean(tally) => clean.add(tally),
            End::Panic(message) => {
                assert!(refuses_to_go_on(&message), "seed {seed}: {message}");
                stopped += 1;
            }
            End::Violation(violation) => {
                assert_ne!(
                    violation.kind,
                    Kind::NotConverged,
                    "seed {seed}: {violation}"
                );
                caught += 1;
            }
        }
    }
    println!("corruption: {clean:?}, {stopped} stopped, {caught} caught");
    assert!(clean.runs > 0 && clean.done > 100, "{clean:?}");
    assert!(stopped > 0, "no member was stopped");
}

/// The panic of a member that will not go on: the protocol's, when a
/// leader tells it to commit what it does not hold, or the node's, which
/// names itself, when the log it read back cannot be used.
fn refuses_to_go_on(message: &str) -> bool {
    message.contains("out of range") || message.starts_with("node ")
}

#[test]
#[ignore = "long: flipped bits on hundreds of seeds; see the top of this file"]
fn flipped_bit_seeds() {
    let start = std::time::Instant::now();
    let mut clean = Tally::default();
    let mut ends: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    for seed in seeds_from_env() {
        let (nodes, node) = (nodes_of(seed), node_of(seed));
        let kind = match run_caught(seed, corruption(seed, nodes, node)) {
            End::Clean(tally) => {
                clean.add(tally);
                continue;
            }
            End::Violation(violation) => {
                println!("corruption, seed {seed}: {violation}");
                format!("{:?}", violation.kind)
            }
            End::Panic(message) => {
                println!("corruption, seed {seed}: panic: {message}");
                "panic".to_owned()
            }
        };
        ends.entry(kind).or_default().push(seed);
    }
    println!("corruption: {clean:?} in {:?}", start.elapsed());
    for (kind, seeds) in ends {
        println!("corruption: {kind} with {} seeds: {seeds:?}", seeds.len());
    }
}

/// Two of three members hold an entry, and its append was acknowledged.
/// One of the two finds a bit flipped in the record of that entry when it
/// starts again; the other is gone. Returns what the checks say about the
/// two members that are left, and whether the acknowledged append is read
/// in the end.
fn forgotten_entry(seed: u64) -> Result<(), Violation> {
    let mut world: World<ShardNode> = World::new(seed, Config::new(3, node(Fault::None)));
    let shards = ShardCheckers::watch(&mut world, 1);
    world.run_for(5 * SECOND)?;
    let leader = (0..3)
        .find(|&node| world.node(node).is_some_and(|node| node.shards_led() == 1))
        .expect("a leader after five seconds");
    let (keeper, absent) = ((leader + 1) % 3, (leader + 2) % 3);
    world.crash(absent, Crash::Power);
    world.run_for(SECOND)?;

    let written = world
        .disk(keeper)
        .read(&segment_file(0, 0))
        .map_or(0, <[u8]>::len);
    let mut request = Vec::new();
    let action = Action::Append {
        key: b"key0".to_vec(),
        element: b"1;".to_vec(),
    };
    Request { id: 1, action }.encode(&mut request);
    world.propose(leader, request)?;
    world.run_for(SECOND)?;
    let acknowledged = world
        .client_log()
        .iter()
        .filter(|event| event.reply)
        .filter_map(|event| Reply::decode(&event.payload))
        .any(|reply| reply.id == 1 && reply.result.is_ok());
    assert!(acknowledged, "the append was not acknowledged");

    // The first bit of what the keeper wrote for the append.
    world.crash(keeper, Crash::Process);
    assert!(
        world
            .disk_mut(keeper)
            .flip(&segment_file(0, 0), written as u64 * 8)
    );
    world.crash(leader, Crash::Power);
    world.restart(keeper)?;
    world.restart(absent)?;
    world.run_for(10 * SECOND)?;

    world.settle(20 * SECOND)?;
    ShardCheckers::come_to_rest(&shards, &mut world, 5 * SECOND)?;
    last_reads(&mut world)?;
    history(world.client_log()).check()
}

/// What a member that finds its log damaged must not do: come back with
/// less than it acknowledged. It may refuse to start; then the run ends
/// with its panic, which names the node.
#[test]
#[ignore = "known defect: a member cuts its log at a flipped bit and forgets what it acknowledged"]
fn a_member_does_not_come_back_with_less_than_it_acknowledged() {
    for seed in 0..5 {
        let run = std::panic::AssertUnwindSafe(|| forgotten_entry(seed));
        match std::panic::catch_unwind(run) {
            Ok(result) => result.unwrap_or_else(|violation| panic!("seed {seed}: {violation}")),
            Err(panic) => {
                let message = panic.downcast_ref::<String>().cloned().unwrap_or_default();
                assert!(message.starts_with("node "), "seed {seed}: {message}");
            }
        }
    }
}
