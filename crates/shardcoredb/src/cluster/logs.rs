//! Whether a data directory still holds the log of every shard.
//!
//! A shard that has run has voted and acknowledged entries, and its log is
//! where that is written down. A node that lost the directory of one shard
//! and kept `node.meta` would otherwise open that shard as one that never
//! ran: with the members the cluster began with, free to vote again in
//! terms it had voted in.
//!
//! So `node.meta` has the line `logs`: for each shard, in order, how many
//! files its log has been through that were synced with records in them,
//! those that were removed behind a snapshot included. The first start
//! makes an empty log for every shard and syncs them, and only then writes
//! that line, with zeros; no shard runs before it is on the disk. From then
//! on a start that finds fewer than the line says is refused ([`check`]),
//! with all that is missing, before any shard is opened. The numbers are
//! brought forward as the logs go on, a moment after a file was synced, so
//! that they are never ahead of the files.
//!
//! What cannot be told is the loss of the end of the newest file, if its
//! first record is left, and that of a file that was begun within that
//! moment.

use std::fs::{self, File};
use std::io::{self, Read as _, Write as _};
use std::path::Path;

use shardcoredb_replication::wal::{Identity, SEGMENT_HEADER_LEN, SegmentHeader, is_unwritten};

use crate::shardsnap::shard_dir_name;

/// The name of the log file whose header has this first index.
pub(crate) fn segment_name(first_index: u64) -> String {
    format!("wal-{first_index:016x}.log")
}

/// The first index in the name of a log file, or `None` for any other
/// file.
pub(crate) fn parse_segment_name(name: &str) -> Option<u64> {
    let digits = name.strip_prefix("wal-")?.strip_suffix(".log")?;
    let plain = digits.len() == 16
        && digits
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'));
    if !plain {
        return None;
    }
    u64::from_str_radix(digits, 16).ok()
}

/// How many files a log has been through that hold records, if its newest is
/// this one. Files are numbered from 0.
pub(crate) fn files(newest: u64, holds_records: bool) -> u64 {
    newest + u64::from(holds_records)
}

/// What the directory of a shard holds of its log.
#[derive(Debug, Default)]
struct Held {
    /// The directory is there.
    directory: bool,
    /// The newest log file whose header reads, by its number, and whether
    /// it holds a record.
    newest: Option<(u64, bool)>,
    /// Whose log a file is that is not of this shard.
    foreign: Option<Identity>,
    /// The name of a log file whose header does not read.
    unread: Option<String>,
    /// There is a record in a log file, or a file that is not one of the
    /// log: the shard has run.
    ran: bool,
}

fn look(dir: &Path, identity: Identity) -> io::Result<Held> {
    let path = dir.join(shard_dir_name(identity.shard as usize));
    let entries = match fs::read_dir(&path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Held::default()),
        entries => entries?,
    };
    let mut held = Held {
        directory: true,
        ..Held::default()
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if parse_segment_name(&name).is_none() {
            held.ran = true;
            continue;
        }
        // The header, and whether anything follows it.
        let mut begin = Vec::new();
        let length = SEGMENT_HEADER_LEN as u64 + 16;
        File::open(entry.path())?
            .take(length)
            .read_to_end(&mut begin)?;
        let records = !is_unwritten(begin.get(SEGMENT_HEADER_LEN..).unwrap_or_default());
        match SegmentHeader::decode(&begin) {
            Ok((header, _)) if header.identity != identity => held.foreign = Some(header.identity),
            Ok((header, _)) => held.newest = held.newest.max(Some((header.sequence, records))),
            Err(_) => held.unread = Some(name),
        }
        held.ran |= records;
    }
    Ok(held)
}

/// What is missing of the logs under `dir`, one sentence for each shard
/// that is not as it was; empty if nothing is. `of` has the cluster, the
/// node and the number of shards, and `recorded` is the `logs` line of
/// `node.meta`.
///
/// Without that line, in a file that an earlier version of the server
/// wrote (`earlier`) or that a first start left before it had made the
/// logs, nothing says which shards have run. If one has, all were opened by
/// the same start, and each has a log. If none has, the start is taken for
/// the first, with one exception: an earlier server began the log files
/// right after it had written `node.meta`. If its file is there and no log
/// file of any shard is, they are taken for lost. Should that server have
/// ended between the two, nothing is lost by the refusal.
pub(crate) fn check(
    dir: &Path,
    of: Identity,
    recorded: Option<&[u64]>,
    earlier: bool,
) -> io::Result<Vec<String>> {
    let held: Vec<Held> = (0..of.shards)
        .map(|shard| look(dir, Identity { shard, ..of }))
        .collect::<Result<_, _>>()?;
    let begun = |held: &Held| held.newest.is_some() || held.unread.is_some();
    let first = !held.iter().any(|held| held.ran) && (!earlier || held.iter().any(begun));
    if recorded.is_none() && first {
        return Ok(Vec::new());
    }
    let mut missing = Vec::new();
    for (shard, held) in held.iter().enumerate() {
        let name = shard_dir_name(shard);
        let written = recorded.map_or(0, |files| files[shard]);
        let files = held.newest.map(|(number, records)| files(number, records));
        if !held.directory {
            missing.push(format!("the directory {name} is not there"));
        } else if let Some(other) = held.foreign {
            missing.push(format!(
                "{name} holds a log of shard {} of {} of node {} in cluster {}",
                other.shard, other.shards, other.node, other.cluster
            ));
        } else if files.is_none_or(|files| files < written) {
            missing.push(match (&held.unread, held.newest) {
                (Some(file), _) => {
                    format!("the log file {file} in {name} does not begin as one")
                }
                (None, None) => format!("{name} holds no log file"),
                (None, Some((newest, false))) if newest + 1 == written => {
                    format!("the newest log file in {name}, number {newest}, has lost its records")
                }
                (None, Some((newest, _))) => format!(
                    "the newest log file in {name} is number {newest}, and number {} was written",
                    written - 1
                ),
            });
        }
    }
    Ok(missing)
}

/// Makes the log of every shard under `dir` that has none: its directory
/// and a first file with nothing but its header, all of it synced. For a
/// directory that [`check`] has found nothing missing in.
pub(crate) fn create(dir: &Path, of: Identity) -> io::Result<()> {
    for shard in 0..of.shards {
        let identity = Identity { shard, ..of };
        if look(dir, identity)?.newest.is_some() {
            continue;
        }
        let path = dir.join(shard_dir_name(shard as usize));
        fs::create_dir_all(&path)?;
        let header = SegmentHeader {
            identity,
            sequence: 0,
            first_index: 1,
        };
        let mut bytes = Vec::new();
        header.encode(&mut bytes);
        // A file that an earlier try was writing is written anew.
        let mut file = File::create(path.join(segment_name(header.first_index)))?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        File::open(&path)?.sync_all()?;
    }
    File::open(dir)?.sync_all()
}
