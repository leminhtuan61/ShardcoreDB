//! The shards of a node under the faults that need more than a network
//! and a power switch: disks that fail, write short and cannot be read,
//! and bits that flip on a disk; and what the checks of every shard and of
//! the clients' history catch.
//!
//! A run with flipped bits does not end like the others: a member that
//! finds its log damaged where it had been synced does not start, and
//! stays down. So it is not among the presets of `many_seeds`, and there
//! are two of it, by where the bits are flipped:
//!
//! * `corruption`: anywhere before the last sync mark of a log file. Every
//!   such bit is found, and nothing is violated. `flipped_bit_seeds` runs
//!   it on many seeds and fails at the first violation or panic.
//! * `corruption-unguarded`: from the last sync mark of a log file on,
//!   where damage is not told from the tail of an interrupted write. This
//!   is the limit of what a log file says, and such runs are not safe.
//!   `flipped_bits_behind_the_last_sync_mark_seeds` prints how each ended.
//!
//! ```sh
//! SIM_SEEDS=0..1000 cargo test -p shardcoredb-replication --release -- --ignored flipped_bit_seeds --nocapture
//! SIM_SEEDS=0..300 cargo test -p shardcoredb-replication --release -- --ignored flipped_bits_behind_the_last_sync_mark_seeds --nocapture
//! SIM_PRESET=corruption SIM_SEED=17 cargo test -p shardcoredb-replication -- --ignored one_seed --nocapture
//! ```

use std::collections::BTreeMap;

use super::*;
use crate::commit::{CommitQueue, Step};
use crate::wal::{Identity, Replay, ReplayError, Stop, last_sync_mark};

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
/// one of its log files flipped when it starts again, somewhere before
/// the last sync mark of the file.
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

/// The same with the bit somewhere from the last sync mark of the file
/// on.
fn corruption_unguarded(seed: u64, nodes: usize, node: ShardNodeConfig) -> Settings {
    let mut settings = corruption(seed, nodes, node);
    if let Some(nemesis) = &mut settings.nemesis {
        nemesis.corruption_unguarded = true;
    }
    settings
}

pub(super) const DISK_ERRORS: Preset = ("disk-errors", disk_errors);
pub(super) const CORRUPTION: Preset = ("corruption", corruption);
pub(super) const CORRUPTION_UNGUARDED: Preset = ("corruption-unguarded", corruption_unguarded);

/// How a run ended.
#[derive(Clone, Debug)]
enum End {
    Clean,
    Violation(Violation),
    /// A node refused to go on.
    Panic,
}

fn caught_as<T>(
    run: impl FnOnce() -> Result<T, Violation>,
) -> Result<Result<T, Violation>, String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)).map_err(|panic| {
        panic
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
            .unwrap_or_default()
    })
}

fn run_caught(seed: u64, settings: Settings) -> End {
    match caught_as(|| run(seed, settings).1) {
        Ok(Ok(_)) => End::Clean,
        Ok(Err(violation)) => End::Violation(violation),
        Err(_) => End::Panic,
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
                assert!(matches!(clean, End::Clean), "seed {seed}: {clean:?}");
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

/// A node goes down before the file of its founding is synced, reads the
/// file at its next start and goes on as founded. A power loss must not
/// take the file then and leave the log that was written since: the node
/// would be told of the founding a second time, with a group that has
/// begun. In these runs it did, until a start synced the file it had read:
/// in the first when it was found, in the second with the writes that a
/// node makes at its start since.
#[test]
fn a_founding_that_a_start_has_read_outlasts_a_power_loss() {
    for seed in [1264, 2164] {
        let (_, result) = run(seed, settings_of(DISK_ERRORS, seed));
        result.unwrap_or_else(|violation| panic!("seed {seed}: {violation:?}"));
    }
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
        ..settings_of(DISK_ERRORS, seed)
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
/// that its file does not hold, and loses them when it starts again: it
/// is caught like any member that lost part of its log, or by itself,
/// when it finds records behind the place of a write that failed (of a
/// header, or of records that a sync mark follows) and will not start
/// from such a file.
#[test]
fn a_failed_disk_operation_that_is_taken_as_done_is_caught() {
    lost_log_or_refused(Fault::TrustFailedDisk, DISK_ERRORS);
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
    queue.proposed(2, committed + 2, 1).unwrap();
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
    // Few seeds show it, about one in fifty: the first is 14.
    let violation = caught_among(Fault::ReadBeforeApplied, PARTITIONS, 10..50)
        .1
        .unwrap();
    assert_eq!(violation.kind, Kind::Linearizability, "{violation}");
}

// ---- bits that flip ----

/// Index, term and payload of an entry read back.
type ReadEntry = (u64, u64, Vec<u8>);

/// What reading a member's log back gives.
enum ReadBack {
    /// The header is not one.
    Header,
    /// The log is damaged where it was synced: where it stops reading,
    /// and where the sync mark is that says so.
    Damaged(usize, usize),
    /// The length of the valid part, why it ends, and the entries.
    Read(usize, Stop, Vec<ReadEntry>),
}

fn read_back(identity: Identity, bytes: &[u8]) -> ReadBack {
    let mut replay = Replay::new(identity);
    match replay.segment(bytes) {
        Ok(report) => {
            let entries = replay
                .state()
                .entries()
                .map(|(index, entry)| (index, entry.term, entry.data.to_vec()))
                .collect();
            ReadBack::Read(report.valid_len, report.stop, entries)
        }
        Err(ReplayError::Header(_)) => ReadBack::Header,
        Err(ReplayError::Damaged { offset, synced }) => ReadBack::Damaged(offset, synced),
        Err(error) => panic!("a damaged log read as: {error}"),
    }
}

/// Every single flipped bit in the log file of a member is noticed when
/// the file is read back, and what is read is never anything but a
/// beginning of what was written. Before the last sync mark of the file
/// the log is refused: its header, or the record with the bit, which a
/// sync mark follows. From the last sync mark on the records end before
/// the one with the bit.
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
    let ReadBack::Read(valid, stop, entries) = read_back(identity, &whole) else {
        panic!("the log does not read");
    };
    assert_eq!((valid, stop), (whole.len(), Stop::End));
    assert!(entries.len() > 10, "{} entries", entries.len());
    let last = last_sync_mark(&whole).expect("a sync mark");
    assert_eq!(
        ShardNode::guarded_len(world.disk(0), &segment_file(0, 0)),
        last
    );
    // Nearly all of the file is before its last sync mark.
    assert!(whole.len() - last < 200, "{} of {}", last, whole.len());

    let (mut headers, mut refused, mut tails) = (0, 0, 0);
    let mut damaged = whole.clone();
    for bit in (0..whole.len() * 8).step_by(5) {
        let (byte, mask) = (bit / 8, 1u8 << (bit % 8));
        damaged[byte] ^= mask;
        match read_back(identity, &damaged) {
            ReadBack::Header => {
                assert!(byte < crate::wal::SEGMENT_HEADER_LEN, "bit {bit}");
                headers += 1;
            }
            ReadBack::Damaged(offset, synced) => {
                assert!(offset <= byte && byte < synced, "bit {bit}");
                assert!(byte < last, "bit {bit}");
                refused += 1;
            }
            ReadBack::Read(valid, stop, read) => {
                assert!(byte >= last, "bit {bit} was not noticed as damage");
                assert!(valid <= byte, "bit {bit}: {valid} bytes are valid");
                assert!(matches!(stop, Stop::Invalid(_)), "bit {bit}: {stop:?}");
                assert_eq!(read, entries[..read.len()], "bit {bit}");
                tails += 1;
            }
        }
        damaged[byte] ^= mask;
    }
    assert!(
        headers > 0 && refused > headers && tails > 0,
        "{headers}, {refused} and {tails}"
    );
}

/// How a run ended in which members may have refused to start.
#[derive(Clone, Debug)]
pub(super) struct Refusing {
    /// What the run did. If the members that are left are not a majority
    /// nothing is asked of them in the end, and this counts nothing.
    pub(super) tally: Tally,
    /// The members that did not start from what their disk holds.
    pub(super) refused: Vec<NodeId>,
    /// Whether the members that are left are a majority.
    pub(super) majority: bool,
}

/// Like [`run`], for a run in which a member that finds its log damaged
/// stays down. At the end every node that is down must be one that will
/// not start from its files ([`refusal`]). If the others are a majority
/// they have to come to rest in agreement, answer the last reads and have
/// given their clients the replies of a single store, like the members of
/// any run. If they are not, they can do nothing, and must only have done
/// nothing wrong: the logs are checked at every step as always, and the
/// history of the clients as far as it goes.
pub(super) fn run_refusing(
    seed: u64,
    settings: Settings,
) -> (World<ShardNode>, Result<Refusing, Violation>) {
    let (nodes, config) = (settings.nodes, settings.node);
    let mut world: World<ShardNode> = World::new(seed, settings);
    let checkers = ShardCheckers::watch(&mut world, config.shards);
    let result = (|| {
        let down_at = faults(&mut world)?;
        let before = counters(&world);
        world.quiesce(rest_of(&config))?;
        let refused: Vec<NodeId> = (0..nodes).filter(|&node| !world.is_up(node)).collect();
        for &node in &refused {
            if refusal(node, nodes, &config, world.disk(node)).is_none() {
                return Err(not_converged(format!(
                    "node {node} is down, and its files can be opened"
                )));
            }
        }
        let majority = (nodes - refused.len()) * 2 > nodes;
        let tally = if majority {
            world.check_converged_up()?;
            ShardCheckers::come_to_rest_up(&checkers, &mut world, 5 * SECOND)?;
            conclude(&mut world, before, down_at)?
        } else {
            history(world.client_log()).check()?;
            Tally::default()
        };
        Ok(Refusing {
            tally,
            refused,
            majority,
        })
    })();
    (world, result)
}

/// The node of a line of the trace that says a bit was flipped, or that a
/// node ended over a file it will not open.
fn node_with(line: &str, what: &str) -> Option<NodeId> {
    line.contains(what)
        .then(|| node_of_line(line).and_then(|node| node[1..].parse().ok()))
        .flatten()
}

/// Groups whose members find a bit flipped in a log file when they start,
/// anywhere before the last sync mark of the file.
///
/// Every such bit is found, and the member whose file it is in does not
/// start: it ends at once, every time it is started, with the file and
/// the offset, and is still down when the run is over. It never comes
/// back with less than it acknowledged, so nothing is violated: the
/// others, if they are a majority, serve their clients and agree in the
/// end.
#[test]
fn a_member_with_a_flipped_bit_before_its_last_sync_mark_does_not_start() {
    let mut clean = Tally::default();
    let (mut refusals, mut without_majority) = (0, 0);
    for seed in 0..12 {
        let (nodes, node) = (nodes_of(seed), node_of(seed));
        let settings = Config {
            record_trace: true,
            ..corruption(seed, nodes, node)
        };
        let (world, result) = run_refusing(seed, settings);
        let end = result.unwrap_or_else(|violation| panic!("seed {seed}: {violation}"));
        clean.add(end.tally);
        refusals += end.refused.len();
        without_majority += u64::from(!end.majority);

        // The members with a flipped bit are those that are down, and
        // every one of them said why each time it was started.
        let trace = world.trace();
        let mut flipped: Vec<NodeId> = trace
            .iter()
            .filter_map(|line| node_with(line, " corrupt Some"))
            .collect();
        flipped.sort_unstable();
        flipped.dedup();
        assert_eq!(flipped, end.refused, "seed {seed}");
        for &node in &end.refused {
            let reason = refusal(node, nodes, &node_of(seed), world.disk(node)).unwrap();
            let named = reason.starts_with(&format!("node {node}, file wal-"));
            let place = reason.contains("damaged at offset ") || reason.contains("header");
            assert!(named && place, "seed {seed}: {reason}");
            let exits = trace
                .iter()
                .filter(|line| node_with(line, &format!(" exit: {reason}")) == Some(node))
                .count();
            assert!(exits >= 2, "seed {seed}: node {node} ended {exits} times");
        }
    }
    println!("corruption: {clean:?}, {refusals} refusals, {without_majority} without a majority");
    assert!(refusals > 5, "{refusals} members refused to start");
    assert!(clean.runs > 5 && clean.done > 100, "{clean:?}");
}

#[test]
#[ignore = "long: flipped bits on hundreds of seeds; see the top of this file"]
fn flipped_bit_seeds() {
    let start = std::time::Instant::now();
    let mut clean = Tally::default();
    let (mut refusals, mut with_refusals, mut without_majority) = (0, 0, 0);
    for seed in seeds_from_env() {
        let (nodes, node) = (nodes_of(seed), node_of(seed));
        let run = || run_refusing(seed, corruption(seed, nodes, node)).1;
        match caught_as(run) {
            Ok(Ok(end)) => {
                clean.add(end.tally);
                refusals += end.refused.len();
                with_refusals += u64::from(!end.refused.is_empty());
                without_majority += u64::from(!end.majority);
            }
            Ok(Err(violation)) => panic!("corruption, seed {seed}, {nodes} nodes: {violation}"),
            Err(panic) => panic!("corruption, seed {seed}, {nodes} nodes: panic: {panic}"),
        }
    }
    println!(
        "corruption: {clean:?}, {refusals} members refused to start in {with_refusals} runs, \
         {without_majority} runs ended without a majority, in {:?}",
        start.elapsed()
    );
}

/// The limit: bits flipped from the last sync mark of a log file on. A
/// member takes such damage for the tail of an interrupted write, cuts
/// its log there, and comes back without the records behind it, entries
/// and votes that it had acknowledged among them. Most often the protocol
/// stops the member when its leader tells it to commit an entry that it
/// acknowledged and no longer holds; now and then a committed entry is
/// gone, and the checks report that. This prints how the runs ended.
#[test]
#[ignore = "the limit of what a log file says: flipped bits behind its last sync mark; see the top of this file"]
fn flipped_bits_behind_the_last_sync_mark_seeds() {
    let start = std::time::Instant::now();
    let mut clean = Tally::default();
    let mut ends: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    for seed in seeds_from_env() {
        let (nodes, node) = (nodes_of(seed), node_of(seed));
        let run = || run_refusing(seed, corruption_unguarded(seed, nodes, node)).1;
        let kind = match caught_as(run) {
            Ok(Ok(end)) => {
                clean.add(end.tally);
                continue;
            }
            Ok(Err(violation)) => {
                println!("corruption-unguarded, seed {seed}: {violation}");
                format!("{:?}", violation.kind)
            }
            Err(panic) => {
                println!("corruption-unguarded, seed {seed}: panic: {panic}");
                "panic".to_owned()
            }
        };
        ends.entry(kind).or_default().push(seed);
    }
    println!("corruption-unguarded: {clean:?} in {:?}", start.elapsed());
    for (kind, seeds) in ends {
        println!(
            "corruption-unguarded: {kind} with {} seeds: {seeds:?}",
            seeds.len()
        );
    }
}

/// Two of three members hold an entry, and its append was acknowledged.
/// One of the two finds a bit flipped in the record of that entry when it
/// starts again, and the other is gone for a while; the third member has
/// never held the entry. Returns the member with the flipped bit, and
/// what the checks say about the run.
fn forgotten_entry(seed: u64) -> (World<ShardNode>, NodeId, Result<(), Violation>) {
    let mut world: World<ShardNode> = World::new(seed, Config::new(3, node(Fault::None)));
    let shards = ShardCheckers::watch(&mut world, 1);
    let mut keeper = 0;
    let result = (|| {
        world.run_for(5 * SECOND)?;
        let leader = (0..3)
            .find(|&node| world.node(node).is_some_and(|node| node.shards_led() == 1))
            .expect("a leader after five seconds");
        let absent = (leader + 2) % 3;
        keeper = (leader + 1) % 3;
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

        // The first bit of what the keeper wrote for the append. The
        // keeper has heard since that the entry is committed and has
        // written that behind it.
        world.crash(keeper, Crash::Process);
        let held = world.disk(keeper).read(&segment_file(0, 0)).unwrap();
        assert!(last_sync_mark(held).is_some_and(|last| last > written));
        assert!(
            world
                .disk_mut(keeper)
                .flip(&segment_file(0, 0), written as u64 * 8)
        );
        world.crash(leader, Crash::Power);
        world.restart(keeper)?;
        world.restart(absent)?;
        // The keeper and the member without the entry would be a
        // majority.
        world.run_for(10 * SECOND)?;

        world.quiesce(20 * SECOND)?;
        world.check_converged_up()?;
        ShardCheckers::come_to_rest_up(&shards, &mut world, 5 * SECOND)?;
        last_reads(&mut world)?;
        history(world.client_log()).check()
    })();
    (world, keeper, result)
}

/// What a member that finds its log damaged must not do: come back with
/// less than it acknowledged. It does not come back at all: it ends every
/// time it is started, naming the file and the offset, and its file is
/// left as it is. The entry is still committed when the member that led
/// is back, and the append that was acknowledged is read in the end.
#[test]
fn a_member_does_not_come_back_with_less_than_it_acknowledged() {
    for seed in 0..5 {
        let (world, keeper, result) = forgotten_entry(seed);
        result.unwrap_or_else(|violation| panic!("seed {seed}: {violation}"));
        let up: Vec<NodeId> = (0..3).filter(|&node| world.is_up(node)).collect();
        assert_eq!(up.len(), 2, "seed {seed}");
        assert!(!up.contains(&keeper), "seed {seed}: the keeper started");
        let config = node(Fault::None);
        let reason = refusal(keeper, 3, &config, world.disk(keeper)).expect("a refusal");
        let expected = format!("node {keeper}, file wal-0-00000000: the log is damaged at offset ");
        assert!(reason.starts_with(&expected), "seed {seed}: {reason}");
        // The append is in the store of the two that serve.
        for &node in &up {
            let store = world.node(node).unwrap().store();
            assert_eq!(store.get(b"key0"), Some(&b"1;"[..]), "seed {seed}");
        }
    }
}
