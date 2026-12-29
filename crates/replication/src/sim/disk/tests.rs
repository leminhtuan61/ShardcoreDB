//! Tests of the directory of the simulated disk (renames, removals and
//! their sync) and of the errors a disk can be told to make.

use std::collections::BTreeSet;

use super::*;
use crate::sim::world::{Config, World};
use crate::sim::{Boot, EntryId, Input, Node, Now, Output, Replica, View};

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

fn rename(from: &str, to: &str) -> DiskOp {
    DiskOp::Rename {
        from: from.to_owned(),
        to: to.to_owned(),
    }
}

fn remove(file: &str) -> DiskOp {
    DiskOp::Remove {
        file: file.to_owned(),
    }
}

/// A disk on which these operations were carried out.
fn disk_with(ops: &[DiskOp]) -> Disk {
    let mut disk = Disk::new(DiskConfig::default());
    for op in ops {
        disk.apply(op.clone()).unwrap();
    }
    disk
}

/// The files of a disk with their contents.
fn contents(disk: &Disk) -> Vec<(String, Vec<u8>)> {
    disk.files()
        .map(|file| (file.to_owned(), disk.read(file).unwrap().to_vec()))
        .collect()
}

/// What a power loss can leave of a disk: every outcome over many seeds.
fn after_power_loss(disk: &Disk) -> BTreeSet<Vec<(String, Vec<u8>)>> {
    (0..300)
        .map(|seed| {
            let mut disk = disk.clone();
            disk.crash(&mut Rng::new(seed), Crash::Power);
            assert_eq!(disk.unsynced_dir_changes(), 0);
            // What a power loss left, the next one leaves.
            let left = contents(&disk);
            disk.crash(&mut Rng::new(seed + 1), Crash::Power);
            assert_eq!(contents(&disk), left);
            left
        })
        .collect()
}

fn files(list: &[(&str, &[u8])]) -> Vec<(String, Vec<u8>)> {
    list.iter()
        .map(|&(name, data)| (name.to_owned(), data.to_vec()))
        .collect()
}

#[test]
fn a_rename_takes_effect_at_once_and_replaces() {
    let mut disk = disk_with(&[write("a", 0, b"new"), write("b", 0, b"old")]);
    disk.apply(rename("a", "b")).unwrap();
    assert_eq!(contents(&disk), files(&[("b", b"new")]));
    assert_eq!(disk.unsynced_dir_changes(), 1);

    assert_eq!(disk.apply(rename("a", "c")), Err(DiskError::NotFound));
    // A file renamed to its own name stays what it is.
    disk.apply(rename("b", "b")).unwrap();
    assert_eq!(contents(&disk), files(&[("b", b"new")]));
    assert_eq!(disk.unsynced_dir_changes(), 1);

    // The file keeps what was written to it under its old name, and what
    // is written under the new one goes to the same file.
    disk.apply(write("b", 3, b"er")).unwrap();
    disk.apply(sync("b")).unwrap();
    assert_eq!(disk.durable("b"), Some(&b"newer"[..]));
    assert_eq!(rename("a", "b").file(), "a");
    assert_eq!(DiskOp::SyncDir.file(), "");
}

#[test]
fn a_rename_without_a_directory_sync_may_be_lost_in_a_power_loss() {
    let disk = disk_with(&[
        write("cur", 0, b"old"),
        sync("cur"),
        write("tmp", 0, b"new"),
        sync("tmp"),
        rename("tmp", "cur"),
        // Syncing the file does nothing for its name.
        sync("cur"),
    ]);
    let renamed = files(&[("cur", b"new")]);
    let undone = files(&[("cur", b"old"), ("tmp", b"new")]);
    assert_eq!(after_power_loss(&disk), BTreeSet::from([renamed, undone]));

    // A process that dies loses nothing, and what it left can still be
    // lost with the power.
    let mut crashed = disk.clone();
    crashed.crash(&mut Rng::new(1), Crash::Process);
    assert_eq!(contents(&crashed), files(&[("cur", b"new")]));
    assert_eq!(after_power_loss(&crashed).len(), 2);
}

#[test]
fn a_rename_survives_a_power_loss_after_a_directory_sync() {
    let disk = disk_with(&[
        write("cur", 0, b"old"),
        sync("cur"),
        write("tmp", 0, b"new"),
        sync("tmp"),
        rename("tmp", "cur"),
        DiskOp::SyncDir,
    ]);
    assert_eq!(disk.unsynced_dir_changes(), 0);
    let renamed = files(&[("cur", b"new")]);
    assert_eq!(after_power_loss(&disk), BTreeSet::from([renamed]));
}

#[test]
fn renames_are_lost_from_the_latest_back() {
    let disk = disk_with(&[
        write("a", 0, b"1"),
        sync("a"),
        rename("a", "b"),
        rename("b", "c"),
        write("a", 0, b"2"),
        sync("a"),
    ]);
    assert_eq!(contents(&disk), files(&[("a", b"2"), ("c", b"1")]));
    // The second file was created under the name the first had left. With
    // the first rename undone, that name is the first file's again.
    let outcomes = BTreeSet::from([
        files(&[("a", b"1")]),
        files(&[("a", b"2"), ("b", b"1")]),
        files(&[("a", b"2"), ("c", b"1")]),
    ]);
    assert_eq!(after_power_loss(&disk), outcomes);
}

#[test]
fn a_removal_without_a_directory_sync_may_be_undone_by_a_power_loss() {
    let disk = disk_with(&[
        write("a", 0, b"synced"),
        sync("a"),
        write("a", 6, b"+more"),
        remove("a"),
    ]);
    assert_eq!(disk.read("a"), None);
    let outcomes = after_power_loss(&disk);
    assert!(outcomes.contains(&files(&[])), "{outcomes:?}");
    // The file that comes back holds what the disk held, and may hold
    // some of what was written since.
    assert!(outcomes.contains(&files(&[("a", b"synced")])));
    assert!(outcomes.contains(&files(&[("a", b"synced+more")])));
    for outcome in &outcomes {
        assert!(outcome.len() <= 1);
        if let Some((_, data)) = outcome.first() {
            assert!(data.starts_with(b"synced"), "{outcome:?}");
        }
    }

    let mut synced = disk.clone();
    synced.apply(DiskOp::SyncDir).unwrap();
    assert_eq!(after_power_loss(&synced), BTreeSet::from([files(&[])]));

    let mut crashed = disk.clone();
    crashed.crash(&mut Rng::new(1), Crash::Process);
    assert_eq!(crashed.read("a"), None);
}

#[test]
fn a_directory_sync_keeps_a_file_that_was_never_synced() {
    let unsynced = disk_with(&[write("a", 0, b"x")]);
    assert!(after_power_loss(&unsynced).contains(&files(&[])));

    let linked = disk_with(&[write("a", 0, b"x"), DiskOp::SyncDir]);
    let outcomes = after_power_loss(&linked);
    // The file is there; its contents were not synced.
    assert_eq!(
        outcomes,
        BTreeSet::from([files(&[("a", b"")]), files(&[("a", b"x")])])
    );
}

#[test]
fn a_file_replaced_by_rename_is_whole_at_every_moment_only_if_it_was_synced_first() {
    // The way to replace a file so that a reader finds the old contents
    // or the new: write the new ones to another name, sync them, rename.
    let steps = [
        write("tmp", 0, b"new contents"),
        sync("tmp"),
        rename("tmp", "cur"),
        DiskOp::SyncDir,
    ];
    let whole: [&[u8]; 2] = [b"old contents", b"new contents"];
    for done in 0..=steps.len() {
        let mut disk = disk_with(&[write("cur", 0, b"old contents"), sync("cur")]);
        disk.apply(DiskOp::SyncDir).unwrap();
        for step in &steps[..done] {
            disk.apply(step.clone()).unwrap();
        }
        for outcome in after_power_loss(&disk) {
            let cur = outcome.iter().find(|(name, _)| name == "cur");
            let cur = cur.unwrap_or_else(|| panic!("after {done} steps: {outcome:?}"));
            assert!(whole.contains(&cur.1.as_slice()), "after {done} steps");
            if done == steps.len() {
                assert_eq!(cur.1, b"new contents");
            }
        }
    }

    // Without the sync of the new contents the rename can outlive them.
    let disk = disk_with(&[
        write("cur", 0, b"old contents"),
        sync("cur"),
        write("tmp", 0, b"new contents"),
        rename("tmp", "cur"),
        DiskOp::SyncDir,
    ]);
    let outcomes = after_power_loss(&disk);
    assert!(
        outcomes
            .iter()
            .any(|outcome| outcome[0].1.len() < b"new contents".len()),
        "{outcomes:?}"
    );
}

#[test]
fn a_failed_directory_sync_makes_nothing_safe() {
    let mut rng = Rng::new(3);
    let mut disk = Disk::new(DiskConfig {
        sync_error_permille: 1000,
        ..DiskConfig::default()
    });
    disk.apply(write("a", 0, b"x")).unwrap();
    disk.apply(rename("a", "b")).unwrap();
    disk.submit(1, DiskOp::SyncDir);
    assert!(disk.latency(&mut rng).unwrap() >= disk.config().sync_latency.0);
    assert_eq!(disk.complete(&mut rng), Some((1, Err(DiskError::Io))));
    assert_eq!(disk.unsynced_dir_changes(), 1);

    disk.set_config(disk.config().without_errors());
    disk.submit(2, DiskOp::SyncDir);
    assert_eq!(disk.complete(&mut rng), Some((2, Ok(()))));
    assert_eq!(disk.unsynced_dir_changes(), 0);
}

#[test]
fn a_short_write_leaves_the_beginning_of_its_data() {
    let mut rng = Rng::new(4);
    let mut disk = Disk::new(DiskConfig {
        short_write_permille: 1000,
        ..DiskConfig::default()
    });
    let mut lengths = BTreeSet::new();
    for round in 0..200 {
        disk.apply(DiskOp::Truncate {
            file: "a".to_owned(),
            len: 2,
        })
        .unwrap();
        disk.submit(round, write("a", 2, b"0123456789"));
        let Some((_, Err(DiskError::Short { written }))) = disk.complete(&mut rng) else {
            panic!("a write that was not short");
        };
        assert!((1..10).contains(&written), "{written} bytes");
        let mut expected = vec![0, 0];
        expected.extend_from_slice(&b"0123456789"[..written as usize]);
        assert_eq!(disk.read("a"), Some(expected.as_slice()));
        lengths.insert(written);
    }
    assert_eq!(lengths.len(), 9, "{lengths:?}");

    // What a short write wrote is written: a sync makes it safe.
    disk.apply(sync("a")).unwrap();
    assert_eq!(disk.durable("a"), disk.read("a"));

    // There is no beginning of one byte to stop after.
    disk.submit(1, write("b", 0, b"x"));
    assert_eq!(disk.complete(&mut rng), Some((1, Ok(()))));
    // A write that fails does so as a whole.
    disk.set_config(DiskConfig {
        write_error_permille: 1000,
        ..disk.config()
    });
    disk.submit(2, write("c", 0, b"0123456789"));
    assert_eq!(disk.complete(&mut rng), Some((2, Err(DiskError::Io))));
    assert_eq!(disk.read("c"), None);
}

#[test]
fn some_writes_are_short_and_some_fail_at_the_rates_given() {
    let mut rng = Rng::new(5);
    let mut disk = Disk::new(DiskConfig {
        write_error_permille: 100,
        short_write_permille: 200,
        ..DiskConfig::default()
    });
    let (mut failed, mut short) = (0, 0);
    for round in 0..2000 {
        disk.submit(round, write("a", 0, b"0123456789"));
        match disk.complete(&mut rng).unwrap().1 {
            Ok(()) => {}
            Err(DiskError::Io) => failed += 1,
            Err(DiskError::Short { .. }) => short += 1,
            Err(DiskError::NotFound) => panic!("the write creates the file"),
        }
    }
    assert!((150..250).contains(&failed), "{failed} failed");
    assert!((280..440).contains(&short), "{short} short");

    let quiet = disk.config().without_errors();
    assert_eq!(
        quiet,
        DiskConfig {
            write_error_permille: 0,
            short_write_permille: 0,
            ..disk.config()
        }
    );
}

#[test]
fn a_disk_fails_reads_when_told_to() {
    let mut disk = disk_with(&[write("a", 0, b"x")]);
    assert_eq!(disk.load("a"), Ok(Some(&b"x"[..])));
    assert_eq!(disk.load("missing"), Ok(None));
    disk.fail_reads(2);
    assert_eq!(disk.load("a"), Err(DiskError::Io));
    // A test still sees what the disk holds.
    assert_eq!(disk.read("a"), Some(&b"x"[..]));
    assert_eq!(disk.load("missing"), Err(DiskError::Io));
    assert_eq!(disk.load("a"), Ok(Some(&b"x"[..])));
}

#[test]
fn a_chosen_bit_is_flipped_in_the_file_and_on_the_disk() {
    let mut disk = disk_with(&[write("a", 0, b"ab"), sync("a"), write("a", 2, b"c")]);
    assert!(disk.flip("a", 9));
    assert_eq!(disk.read("a"), Some(&b"a`c"[..]));
    assert_eq!(disk.durable("a"), Some(&b"a`"[..]));
    // Behind what the disk holds, in what was written since.
    assert!(disk.flip("a", 16));
    assert_eq!(disk.read("a"), Some(&b"a`b"[..]));
    assert_eq!(disk.durable("a"), Some(&b"a`"[..]));
    assert!(!disk.flip("a", 24));
    assert!(!disk.flip("missing", 0));
}

// ---- through the scheduler ----

const CURRENT: &str = "current";
const NEXT: &str = "next";
/// The length of a generation's contents.
const LEN: usize = 64;

/// The contents of generation `generation`.
fn generation_bytes(generation: u8) -> Vec<u8> {
    vec![generation; LEN]
}

/// Keeps one file and replaces it with a new generation at every proposal,
/// the careful way: writes the next generation to another name in two
/// pieces, syncs it, renames it into place and syncs the directory. Or,
/// if its settings say so, leaves the sync of the directory out.
struct Saver {
    sync_dir: bool,
    /// What the node found when it started: the generation of the file,
    /// or the error of the read.
    found: Result<Option<Vec<u8>>, DiskError>,
    generation: u8,
    /// The generation that is known to be safe.
    saved: u8,
    busy: bool,
}

impl Replica for Saver {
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

impl Node for Saver {
    type Message = ();
    type Config = bool;

    fn start(boot: Boot<'_, bool>, out: &mut Output<()>) -> Self {
        let found = boot.disk.load(CURRENT).map(|file| file.map(<[u8]>::to_vec));
        let generation = match &found {
            Ok(Some(bytes)) => bytes.first().copied().unwrap_or(0),
            _ => 0,
        };
        if found.is_err() {
            out.exit();
        }
        Self {
            sync_dir: *boot.config,
            found,
            generation,
            saved: generation,
            busy: false,
        }
    }

    fn step(&mut self, _now: Now, input: Input<()>, out: &mut Output<()>) {
        match input {
            Input::Propose(_) if !self.busy => {
                self.busy = true;
                self.generation += 1;
                let bytes = generation_bytes(self.generation);
                let (first, second) = bytes.split_at(LEN / 2);
                out.truncate(1, NEXT, 0);
                out.write(2, NEXT, 0, first.to_vec());
                out.write(3, NEXT, (LEN / 2) as u64, second.to_vec());
                out.sync(4, NEXT);
                out.rename(5, NEXT, CURRENT);
                if self.sync_dir {
                    out.sync_dir(6);
                }
            }
            Input::Storage { result: Err(_), .. } => out.exit(),
            Input::Storage { token, .. } if token == 5 + u64::from(self.sync_dir) => {
                self.saved = self.generation;
                self.busy = false;
            }
            _ => {}
        }
    }
}

/// Runs a saver through power losses at random moments and returns, for
/// every start after one, the generation the node knew to be safe before
/// and the generation it found.
fn power_losses(seed: u64, sync_dir: bool) -> Vec<(u8, u8)> {
    let mut world: World<Saver> = World::new(seed, Config::new(1, sync_dir));
    let mut rng = Rng::new(seed);
    let mut seen = Vec::new();
    for round in 0..40 {
        world.propose(0, Vec::new()).unwrap();
        world.run_for(rng.between(0, 4_000)).unwrap();
        if rng.chance(300) {
            let saved = world.node(0).unwrap().saved;
            world.crash(0, Crash::Power);
            world.restart(0).unwrap();
            let node = world.node(0).unwrap();
            let found = node.found.clone().unwrap().unwrap_or_default();
            // Whatever is found is one generation, whole.
            assert!(
                found.is_empty() || found == generation_bytes(node.generation),
                "seed {seed}, round {round}: {found:?}"
            );
            seen.push((saved, node.generation));
        }
    }
    seen
}

#[test]
fn a_node_that_syncs_the_directory_keeps_what_it_saved() {
    let mut ahead = 0;
    for seed in 0..40 {
        for (saved, found) in power_losses(seed, true) {
            assert!(found >= saved, "seed {seed}: saved {saved}, found {found}");
            ahead += u32::from(found > saved);
        }
    }
    // A rename that was not yet known to be safe may have made it.
    assert!(ahead > 0);
}

#[test]
fn a_node_that_does_not_sync_the_directory_loses_what_it_saved() {
    let lost = (0..40)
        .flat_map(|seed| power_losses(seed, false))
        .filter(|(saved, found)| found < saved)
        .count();
    assert!(lost > 0, "no rename was undone");
}

#[test]
fn a_node_sees_the_errors_of_its_disk() {
    let mut world: World<Saver> = World::new(7, Config::new(1, true));
    world.propose(0, Vec::new()).unwrap();
    world.run_for(100_000).unwrap();
    assert_eq!(world.node(0).unwrap().saved, 1);

    // A read error at the start: the node gives up, and finds its file
    // when the disk reads again.
    world.crash(0, Crash::Process);
    let failing = DiskConfig {
        read_error_permille: 1000,
        ..DiskConfig::default()
    };
    world.disk_mut(0).set_config(failing);
    world.restart(0).unwrap();
    assert!(!world.is_up(0), "the node went on after a failed read");
    world.disk_mut(0).set_config(DiskConfig::default());
    world.restart(0).unwrap();
    assert_eq!(world.node(0).unwrap().found, Ok(Some(generation_bytes(1))));
    let starts = world.starts(0);

    // A short write: the node gives up, and what it had saved is there.
    let short = DiskConfig {
        short_write_permille: 1000,
        ..DiskConfig::default()
    };
    world.disk_mut(0).set_config(short);
    world.propose(0, Vec::new()).unwrap();
    world.run_for(100_000).unwrap();
    assert!(!world.is_up(0), "the node went on after a short write");
    assert!(world.starts(0) > starts);
    // The beginning of the first piece is in the file. Of the operations
    // that were waiting behind it, some may have been carried out.
    let disk = world.disk(0);
    let next = disk.read(NEXT).or(disk.read(CURRENT)).unwrap();
    assert_eq!(next[0], 2);
    assert!(next[..LEN / 2].contains(&0), "{next:?}");

    // Settling ends the errors.
    world.disk_mut(0).set_config(DiskConfig {
        read_error_permille: 1000,
        ..short
    });
    let _ = world.settle(100_000);
    assert_eq!(world.disk(0).config(), DiskConfig::default());
    assert!(world.is_up(0));
}
