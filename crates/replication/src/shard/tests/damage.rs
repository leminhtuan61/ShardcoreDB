//! The sync marks a shard writes, and what it does with a file that does
//! not read: cut it where the bytes can be the tail of a write that was
//! never reported as synced, and refuse it everywhere else.

use super::*;
use crate::log::RecoverError;
use crate::wal::{
    EntryRef, HardState, RecordKind, RecordWriter, SYNC_MARK_RECORD_LEN, Scanner, SegmentHeader,
    Stop, last_sync_mark,
};

/// Ends an iteration of a shard and appends its bytes to the file, without
/// reporting anything.
fn append(host: &mut Host, now_ms: u64) -> Output<u32> {
    let mut out = Output::new();
    host.node.finish(0, now_ms, &mut out).unwrap();
    assert_eq!(out.wal_offset as usize, host.files[0].len());
    host.files[0].extend_from_slice(&out.wal);
    out
}

/// The records of a file that reads to its end: where each starts, and
/// its kind.
fn records(file: &[u8]) -> Vec<(usize, RecordKind)> {
    let (_, mut scanner) = Scanner::new(file).unwrap();
    let mut records = Vec::new();
    while let Some(raw) = scanner.next_record() {
        records.push((raw.offset, raw.kind));
    }
    assert_eq!(scanner.stop(), Some(Stop::End));
    records
}

/// Where the sync marks of a file start.
fn marks(file: &[u8]) -> Vec<usize> {
    records(file)
        .into_iter()
        .filter(|&(_, kind)| kind == RecordKind::SyncMark)
        .map(|(offset, _)| offset)
        .collect()
}

fn open(id: u64, file: &[u8]) -> Result<(Shard<u32>, Start), OpenError> {
    Shard::open(settings(id, 1, 0), None, &[file], &silent())
}

/// A group that has served a few writes, and a member of it that does not
/// lead, with everything it was sent written and synced.
fn served() -> (Cluster, u64) {
    let mut cluster = Cluster::new(1);
    let leader = cluster.serving(0);
    for ticket in 0..4 {
        cluster.host(leader).shard(0).write(ticket, b"INCR n");
        cluster.settle();
        cluster.tick();
    }
    let follower = (1..=3).find(|&id| id != leader).unwrap();
    (cluster, follower)
}

/// The bytes of an iteration begin with a sync mark if everything handed
/// out before was reported as synced by then, and hold no mark otherwise:
/// not behind bytes whose sync is still to be reported, and not behind
/// bytes that were only written.
#[test]
fn an_append_begins_with_a_sync_mark_only_behind_bytes_that_are_synced() {
    let mut cluster = Cluster::new(1);
    let leader = cluster.serving(0);
    let now = cluster.now_ms;
    let host = cluster.host(leader);
    let mut marked = Vec::new();
    let mut step = |host: &mut Host, ticket: u32| {
        host.shard(0).write(ticket, b"SET a 1");
        let out = append(host, now);
        assert!(!out.wal.is_empty() && out.sync, "an entry for the disk");
        let at = out.wal_offset as usize;
        let here: Vec<usize> = marks(&host.files[0])
            .into_iter()
            .filter(|&mark| mark >= at)
            .collect();
        assert!(here.len() <= 1 && here.iter().all(|&mark| mark == at));
        marked.push(!here.is_empty());
        out.wal_end()
    };

    // Whatever was handed out before, this is not reported.
    step(host, 1);
    // Behind bytes that are on their way to the disk.
    let end = step(host, 2);
    host.shard(0).wal_synced(0, end);
    // Behind bytes that are synced.
    let end = step(host, 3);
    host.shard(0).wal_written(0, end);
    // Behind bytes that are written.
    let end = step(host, 4);
    host.shard(0).wal_synced(0, end);
    step(host, 5);
    assert_eq!(marked[1..], [false, true, false, true]);

    // A mark is nothing but the first record of an append: without bytes
    // for the disk there is none.
    let host = cluster.host(leader);
    let idle = append(host, now);
    assert!(idle.wal.is_empty() && !idle.sync);
}

/// The same under a policy that does not sync every append
/// ([`ShardConfig::sync_entries`] off): bytes that were reported as
/// written are not vouched for, however many appends follow them. A mark
/// follows only a sync that was reported, whoever decided on it.
#[test]
fn without_a_sync_of_every_append_a_sync_mark_follows_only_a_reported_sync() {
    fn lazy(config: &mut ShardConfig) {
        config.sync_entries = false;
    }
    let mut cluster = Cluster::with(1, lazy);
    let leader = cluster.serving(0);
    let now = cluster.now_ms;
    let host = cluster.host(leader);
    let step = |host: &mut Host, ticket: u32| {
        host.shard(0).write(ticket, b"SET a 1");
        let out = append(host, now);
        assert!(!out.wal.is_empty() && !out.must_sync, "an entry alone");
        let marked = marks(&host.files[0]).contains(&(out.wal_offset as usize));
        (marked, out.wal_end())
    };

    let (_, end) = step(host, 1);
    host.shard(0).wal_written(0, end);
    let (marked, end) = step(host, 2);
    assert!(!marked, "behind bytes that are written");
    host.shard(0).wal_written(0, end);
    let (marked, end) = step(host, 3);
    assert!(!marked, "behind bytes that are written");
    // The owner syncs when it likes, and says so.
    host.shard(0).wal_synced(0, end);
    let (marked, end) = step(host, 4);
    assert!(marked, "behind bytes that are synced");
    host.shard(0).wal_written(0, end);
    let (marked, _) = step(host, 5);
    assert!(!marked, "behind bytes that are written");
}

/// Every bit of a file before its last sync mark: the shard does not open
/// a file in which it is flipped. Every bit from there on: the shard opens
/// the file and cuts it at the record with the bit, or before.
#[test]
fn a_file_is_refused_for_damage_before_its_last_sync_mark_and_cut_for_damage_behind_it() {
    let (mut cluster, follower) = served();
    let file = cluster.host(follower).files[0].clone();
    let last = last_sync_mark(&file).expect("a sync mark");
    assert_eq!(Some(&last), marks(&file).last());
    assert!(marks(&file).len() > 4, "{:?}", records(&file));
    let (whole, start) = open(follower, &file).unwrap();
    assert_eq!(start.len as usize, file.len());
    let held = whole.group().log().last_index();
    assert!(held >= 4);

    let mut damaged = file.clone();
    for bit in 0..file.len() * 8 {
        let (byte, mask) = (bit / 8, 1u8 << (bit % 8));
        damaged[byte] ^= mask;
        let opened = open(follower, &damaged);
        damaged[byte] ^= mask;
        if byte >= last {
            let (_, start) = opened.unwrap_or_else(|error| panic!("bit {bit}: {error}"));
            assert!(start.write.is_empty() && start.len == start.end);
            assert!((last..=byte).contains(&(start.len as usize)), "bit {bit}");
            continue;
        }
        let error = opened.expect_err("a file damaged where it was synced");
        match error {
            OpenError::Header(_) => assert!(byte < SEGMENT_HEADER_LEN, "bit {bit}: {error}"),
            OpenError::Damaged {
                file: 0,
                offset,
                synced_file: 0,
                synced,
            } => {
                let (offset, synced) = (offset as usize, synced as usize);
                assert!(offset <= byte && byte < synced && synced <= last);
                let text = error.to_string();
                assert!(
                    text.contains(&format!("damaged at offset {offset} of file 0")),
                    "{text}"
                );
            }
            error => panic!("bit {bit}: {error}"),
        }
    }
}

/// A member has acknowledged an entry, and the record of the entry is
/// damaged. Once anything was appended behind bytes that are synced, the
/// file is refused. Until then the record is in the last part of the file,
/// which no sync mark follows: the damage is not told from an interrupted
/// write, and the member comes back without the entry. That is the limit
/// of what the file says.
#[test]
fn an_acknowledged_entry_is_guarded_once_a_sync_mark_follows_it() {
    let (mut cluster, follower) = served();
    let file = cluster.host(follower).files[0].clone();
    let (whole, _) = open(follower, &file).unwrap();
    let held = whole.group().log().last_index();
    assert_eq!(cluster.host(follower).applied[0], held, "all of it applied");

    // The record with the last entry, and the next sync mark behind it.
    let all = records(&file);
    let &(entry, _) = all
        .iter()
        .rfind(|(_, kind)| *kind == RecordKind::Entries)
        .unwrap();
    let next = marks(&file)
        .into_iter()
        .find(|&mark| mark > entry)
        .expect("the entry was committed in a later append");

    let mut damaged = file.clone();
    damaged[entry + 20] ^= 1;
    let error = open(follower, &damaged).expect_err("the entry is gone");
    assert!(
        matches!(
            error,
            OpenError::Damaged { file: 0, offset, synced_file: 0, synced }
                if offset as usize == entry && synced as usize == next
        ),
        "{error}"
    );

    // The file as it was when the member had synced the entry and
    // acknowledged it, before the next append.
    let (earlier, start) = open(follower, &file[..next]).unwrap();
    assert_eq!(start.len as usize, next);
    assert_eq!(earlier.group().log().last_index(), held);
    let (cut, start) = open(follower, &damaged[..next]).unwrap();
    assert!(start.len as usize <= entry);
    assert!(cut.group().log().last_index() < held);
}

/// A header that does not read: the file is begun anew if it holds
/// nothing else, because then its shard never wrote a record; a file with
/// anything behind the place of the header is refused.
#[test]
fn a_file_whose_header_does_not_read_is_new_only_if_it_holds_nothing_else() {
    let (mut cluster, follower) = served();
    let file = cluster.host(follower).files[0].clone();
    let new = |held: &[u8]| {
        let (shard, start) = open(follower, held).unwrap();
        assert_eq!((start.len, start.end), (0, SEGMENT_HEADER_LEN as u64));
        assert_eq!(start.write, file[..SEGMENT_HEADER_LEN]);
        assert_eq!(shard.group().log().last_index(), 0);
    };

    // What a power loss leaves of a header that was written and not
    // synced: any beginning of it, or nothing.
    for len in 0..SEGMENT_HEADER_LEN {
        new(&file[..len]);
    }
    // A header alone that does not read, also in front of space that was
    // reserved.
    let mut alone = file[..SEGMENT_HEADER_LEN].to_vec();
    alone[17] ^= 4;
    new(&alone);
    alone.resize(4096, 0);
    new(&alone);

    // The same header in front of records.
    for bit in 0..SEGMENT_HEADER_LEN * 8 {
        let mut damaged = file.clone();
        damaged[bit / 8] ^= 1 << (bit % 8);
        let error = open(follower, &damaged).expect_err("a damaged header");
        let first = marks(&file)[0] as u64;
        assert!(
            matches!(
                error,
                OpenError::Damaged { file: 0, offset: 0, synced_file: 0, synced }
                    if synced == first
            ),
            "bit {bit}: {error}"
        );
    }
    // In front of one byte, which no sync mark says anything about.
    let mut short = file[..SEGMENT_HEADER_LEN + 1].to_vec();
    short[3] ^= 1;
    assert!(matches!(open(follower, &short), Err(OpenError::Header(_))));

    // A header that reads and is of another version of the format is not
    // one that was never synced.
    let mut version = file[..SEGMENT_HEADER_LEN].to_vec();
    version[8] = 1;
    let checksum = xxhash_rust::xxh3::xxh3_64(&version[..56]);
    version[56..].copy_from_slice(&checksum.to_le_bytes());
    let error = open(follower, &version).expect_err("another version");
    assert_eq!(
        error.to_string(),
        "the log segment has format version 1, this server reads version 2"
    );
}

/// A log that reads to its end and ends before the entry that its own
/// hard state says is committed is refused when the shard is opened, not
/// handed to the protocol.
#[test]
fn a_log_that_ends_before_its_commit_index_is_not_opened() {
    let write = |commit: u64| {
        let mut file = Vec::new();
        let header = SegmentHeader {
            identity: settings(1, 1, 0).identity(),
            sequence: 0,
            first_index: 1,
        };
        let seed = header.encode(&mut file);
        let mut writer = RecordWriter::new(seed);
        let at = file.len() as u64;
        writer.sync_mark(&mut file, seed, at);
        let entries = [EntryRef {
            term: 1,
            kind: 0,
            data: b"",
        }; 2];
        writer.entries(&mut file, 1, entries);
        let state = HardState {
            term: 1,
            vote: 2,
            commit,
        };
        writer.hard_state(&mut file, state);
        file
    };
    let (shard, _) = open(1, &write(2)).unwrap();
    assert_eq!(shard.group().commit_index(), 2);

    let error = open(1, &write(3)).expect_err("entry 3 is not there");
    assert!(
        matches!(
            error,
            OpenError::Recover(RecoverError::CommitBeyondLog { commit: 3, last: 2 })
        ),
        "{error}"
    );
    assert_eq!(
        error.to_string(),
        "the hard state commits entry 3, the log ends at 2"
    );
}

/// A file that was cut is written to behind the cut, and reads back.
#[test]
fn a_file_that_was_cut_goes_on_behind_the_cut() {
    let (mut cluster, follower) = served();
    let mut file = cluster.host(follower).files[0].clone();
    let last = last_sync_mark(&file).unwrap();
    // The last append, damaged in its sync mark.
    file[last + SYNC_MARK_RECORD_LEN - 1] ^= 0x80;
    let mut again = Host::open(follower, vec![Some(file)], |_| {});
    assert_eq!(again.files[0].len(), last, "cut at the mark");
    again.start();
    cluster.hosts[follower as usize - 1] = again;
    cluster.connect(follower);
    for id in (1..=3).filter(|&id| id != follower) {
        let expected = (id < follower).then_some(follower);
        cluster.host(id).node.links_mut(0).open(follower, expected);
    }
    let leader = cluster.serving(0);
    cluster.host(leader).shard(0).write(9, b"INCR n");
    cluster.settle();
    cluster.tick();
    let applied = cluster.host(leader).applied[0];
    let host = cluster.host(follower);
    assert_eq!(host.applied[0], applied);
    let file = &host.files[0];
    assert!(file.len() > last);
    // What was appended begins with a mark, where the damaged one was.
    let behind = marks(file).into_iter().find(|&mark| mark >= last);
    assert_eq!(behind, Some(last));
}

/// A log in two files: the one a snapshot ended, and the one that was
/// begun behind the snapshot and appended to since. Returns the node, the
/// snapshot and the files.
fn two_files() -> (u64, Kept, Vec<u8>, Vec<u8>) {
    let mut cluster = Cluster::with(1, small);
    let (leader, ..) = cluster.roles();
    cluster.host(leader).hold_snapshots = true;
    let mut ticket = 0;
    while cluster.host(leader).taken[0].is_none() {
        cluster.write(leader, ticket);
        ticket += 1;
    }
    cluster.write(leader, ticket);
    // The file is whole: the next thing written is the file behind the
    // snapshot, which is removed as soon as that one is synced.
    let host = cluster.host(leader);
    let old = host.files[0].clone();
    host.keep_snapshot(0);
    host.finish(0, 2_000);
    for more in 1..4 {
        cluster.write(leader, ticket + more);
    }
    let host = cluster.host(leader);
    assert_eq!(host.segments[0], 1);
    let new = host.files[0].clone();
    (leader, host.snapshots[0].clone().unwrap(), old, new)
}

fn open_files(id: u64, base: &Kept, files: &[&[u8]]) -> Result<(Shard<u32>, Start), OpenError> {
    let mut config = settings(id, 1, 0);
    small(&mut config);
    Shard::open(config, Some(&base.0), files, &silent())
}

/// A sync mark says that the files before its own were synced in full.
/// With one in a later file, an earlier file that does not read to its
/// end is damaged, wherever the bit is, and so is the later file before
/// its last mark, its header included. The error names the file.
#[test]
fn a_sync_mark_in_a_later_file_guards_the_files_before_it() {
    let (id, base, old, new) = two_files();
    let (shard, start) = open_files(id, &base, &[&old, &new]).unwrap();
    assert_eq!((start.segment, start.len as usize), (1, new.len()));
    assert!(start.remove.is_empty() && start.write.is_empty());
    let held = shard.group().log().last_index();
    let first = marks(&new)[0];
    let last = last_sync_mark(&new).unwrap();
    assert!(first < last, "{:?}", records(&new));

    let mut damaged = old.clone();
    for bit in 0..old.len() * 8 {
        let (byte, mask) = (bit / 8, 1u8 << (bit % 8));
        damaged[byte] ^= mask;
        let error = open_files(id, &base, &[&damaged, &new]).expect_err("a damaged file");
        damaged[byte] ^= mask;
        let OpenError::Damaged {
            file: 0,
            offset,
            synced_file,
            synced,
        } = error
        else {
            panic!("bit {bit}: {error}");
        };
        assert!(offset as usize <= byte, "bit {bit}");
        assert!((synced_file, synced as usize) > (0, byte), "bit {bit}");
        assert!((synced_file, synced as usize) <= (1, first), "bit {bit}");
    }
    let mut damaged = new.clone();
    for bit in 0..new.len() * 8 {
        let (byte, mask) = (bit / 8, 1u8 << (bit % 8));
        damaged[byte] ^= mask;
        let opened = open_files(id, &base, &[&old, &damaged]);
        damaged[byte] ^= mask;
        if byte >= last {
            let (cut, start) = opened.unwrap_or_else(|error| panic!("bit {bit}: {error}"));
            assert_eq!(start.segment, 1);
            assert!((last..=byte).contains(&(start.len as usize)), "bit {bit}");
            assert!(cut.group().log().last_index() <= held);
            continue;
        }
        let error = opened.expect_err("a damaged file");
        let OpenError::Damaged {
            file: 1,
            offset,
            synced_file: 1,
            synced,
        } = error
        else {
            panic!("bit {bit}: {error}");
        };
        assert!(offset as usize <= byte && byte < synced as usize);
        assert_eq!(offset == 0, byte < SEGMENT_HEADER_LEN, "bit {bit}");
        let text = error.to_string();
        assert!(
            text.contains(&format!("offset {offset} of file 1")),
            "{text}"
        );
    }
}

/// Without a sync mark in the later file nothing says that it, or the
/// end of the file before it, was ever synced. The later file is what a
/// crash left of a file that was begun: it is passed over, whatever it
/// holds, and the earlier file is cut like the only file of a log.
#[test]
fn a_later_file_without_a_sync_mark_guards_nothing() {
    let (id, base, old, new) = two_files();
    let first = marks(&new)[0];
    let begun = &new[..first];
    let last = last_sync_mark(&old).unwrap();
    let (whole, _) = open_files(id, &base, &[&old, begun]).unwrap();
    let held = whole.group().log().last_index();

    // The end of the earlier file torn, and a bit in its last append.
    let torn = &old[..old.len() - 3];
    let mut flipped = old.clone();
    flipped[last + SYNC_MARK_RECORD_LEN + 9] ^= 1;
    for earlier in [torn, &flipped[..]] {
        let (shard, start) = open_files(id, &base, &[earlier, begun]).unwrap();
        assert_eq!((start.segment, &start.remove[..]), (0, &[1][..]));
        assert!((last..old.len()).contains(&(start.len as usize)));
        assert!(shard.group().log().last_index() <= held);
        // Before its last mark the earlier file is guarded by itself.
        let mut damaged = earlier.to_vec();
        damaged[last - 1] ^= 1;
        let error = open_files(id, &base, &[&damaged, begun]).expect_err("damage");
        assert!(
            matches!(error, OpenError::Damaged { file: 0, .. }),
            "{error}"
        );
    }

    // The header of the later file does not read.
    let mut headless = begun.to_vec();
    headless[20] ^= 1;
    let (shard, start) = open_files(id, &base, &[&old, &headless]).unwrap();
    assert_eq!((start.segment, &start.remove[..]), (0, &[1][..]));
    assert_eq!(start.len as usize, old.len());
    assert_eq!(shard.group().log().last_index(), held);
    // The same header in front of an append that begins with a mark.
    let mut headless = new[..first + SYNC_MARK_RECORD_LEN].to_vec();
    headless[20] ^= 1;
    let error = open_files(id, &base, &[&old, &headless]).expect_err("damage");
    assert!(
        matches!(
            error,
            OpenError::Damaged { file: 1, offset: 0, synced_file: 1, synced }
                if synced as usize == first
        ),
        "{error}"
    );
}
