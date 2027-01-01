//! The snapshot files: their format, reading them back, and loading them.
//!
//! # Files
//!
//! A snapshot of a server with `N` shards is `N + 1` files in the snapshot
//! directory:
//!
//! ```text
//! snapshot.manifest                       which snapshot is the current one
//! snapshot-<generation>-<shard>.scdb      the keys of one shard, N of these
//! ```
//!
//! Every snapshot has a *generation*, a number that grows by one with each
//! snapshot taken, and its shard files carry it in their names (16 hex
//! digits). Each thread writes the file of its own shard: under a temporary
//! name (the final name plus `.tmp`), synced, then renamed. When all `N`
//! files are in place the manifest is written the same way and renamed over
//! the previous one. That rename is the commit: until it happens the
//! previous snapshot is the current one, with its own files untouched, and
//! afterwards the new one is. A server that dies while saving leaves the
//! previous snapshot loadable, plus some files of a generation that no
//! manifest names; those are removed at the next start. The files of the
//! previous generation are deleted after the commit.
//!
//! One file per shard, and not one file for all, because each thread
//! writes through its own io_uring at its own pace, with no coordination
//! about offsets, and because the files can be read back in parallel.
//!
//! # Shard file
//!
//! All integers are little-endian. A checksum is the XXH3-64 of the bytes
//! it covers.
//!
//! ```text
//! header, 56 bytes in version 1 and 72 in versions 2 and 3
//!    0   8  magic "SCDBSNAP"
//!    8   4  format version (1, 2 or 3)
//!   12   4  number of this shard
//!   16   4  number of shards
//!   20   4  reserved, zero
//!   24   8  what identifies the assignment of keys to shards
//!   32   8  generation
//!   40   8  the moment the snapshot of this shard shows, Unix time in ms
//!   48   8  version 1: checksum of bytes 0..48
//!           versions 2, 3: index of the last log entry the snapshot includes
//!   56   8  versions 2, 3: term of that entry
//!   64   8  versions 2, 3: checksum of bytes 0..64
//!
//! membership, in versions 2 and 3, once, right behind the header
//!    0   4  tag "CONF"
//!    4   4  length of the payload in bytes
//!    8   8  checksum of the payload, seeded with the checksum of the header
//!   16      payload
//!           version 2: number of voters (4), number of learners (4), then
//!           the node ids of the voters and of the learners, 8 bytes each
//!           version 3:
//!              0   8  epoch: the number of changes the members have been
//!                     through
//!              8   8  the highest node id that was ever a member
//!             16   4  number of members
//!             20   4  number of outgoing voters; zero
//!             24   4  number of learners to be; zero
//!             28   4  reserved, zero
//!             32      the members in ascending order of their ids, each:
//!                     node id (8), role (1: 0 votes, 1 learns), length of
//!                     the address (2), the address (UTF-8)
//!                     then the node ids of the two other lists, 8 bytes
//!                     each; none
//!
//! block, any number of them
//!    0   4  tag "BLCK"
//!    4   4  length of the payload in bytes
//!    8   8  checksum of the payload, seeded with the number of the block
//!           in the file (0, 1, 2, ...)
//!   16      payload: whole records (see `shardcoredb_storage::snapshot`)
//!
//! end marker, 32 bytes
//!    0   4  tag "END."
//!    4   4  reserved, zero
//!    8   8  number of blocks
//!   16   8  number of records
//!   24   8  checksum of bytes 0..24, seeded with the generation
//! ```
//!
//! The file ends with the end marker. A file that stops anywhere before it
//! (a torn write, a truncated copy) has no end marker and is rejected, as is
//! one with a block whose checksum does not match or with blocks missing,
//! repeated or out of order (the seed of the block checksum).
//!
//! # The versions
//!
//! **Version 1** is the snapshot of a server that stands alone, and what
//! such a server writes: [`ShardHeader::encode`], the manifest, and
//! [`write_snapshot`].
//!
//! **Version 3** ([`REPLICATED_FORMAT_VERSION`]) is the snapshot of a shard
//! whose writes go through a replicated log. Such a snapshot stands for a
//! prefix of that log, so the file says which ([`LastIncluded`]): the index
//! and the term of the last entry whose effect it contains, and the members
//! of the shard's group at that entry. The members of a group change, and
//! the snapshot is the only place that keeps them as of its entry, so the
//! file holds all there is to know of them ([`MemberDetails`]): for every
//! member its id, whether it votes, and the address the other nodes reach
//! it at; the highest id that was ever a member, since ids are not used
//! again; and the number of changes so far. The moment in the header is
//! the time up to which the log had been applied, the time its last entry
//! carries, and not what a clock said. The membership is in a block of its
//! own because its length varies; that block is not counted as a block of
//! records, neither in the numbering of those nor in the end marker, so
//! everything behind it is written exactly as in version 1. Its checksum is
//! seeded with that of the header, which ties it to this file.
//! [`ShardHeader::encode_replicated`] writes the header and the membership.
//!
//! A group that replaced a member in one step would be, between the two
//! halves of that step, a group with two sets of voters. Nothing does that
//! today, and the membership has room for it: two more lists of node ids
//! (the voters that are on their way out, the learners that a voter on
//! its way out becomes), each with its count. A file with a count other
//! than zero there was written by a later server in the middle of such a
//! step and is refused with a message that says so, never read as if the
//! lists were not there.
//!
//! **Version 2** is what a replicated shard wrote before its members could
//! change: the same header and a membership of node ids only, voters then
//! learners. Such a file is still read; whoever reads it has to know the
//! addresses from elsewhere ([`LastIncluded::details`] is `None`). It is
//! written only by [`ShardHeader::encode_replicated`] for a
//! [`LastIncluded`] without details, which the server never passes.
//!
//! A file of version 2 or 3 belongs to one shard and is complete on its
//! own: no manifest names it. It is read with [`read_shard_file`], or
//! loaded with [`load_shard_file`] or a [`ShardLoader`]. A snapshot found
//! through a manifest consists of version 1 files; [`load_shard`] refuses a
//! file of a replicated shard there. The manifest itself has version 1
//! only.
//!
//! Any other version is refused with a message that names it.
//!
//! Two nodes that replicate a shard send each other these files, so they
//! must agree on the format and on which keys a shard holds. What a node
//! tells the other about itself for that comparison is
//! [`REPLICATED_FORMAT_VERSION`] and the value it writes into the field at
//! offset 24, [`crate::dispatch::SHARD_LAYOUT`].
//!
//! # Manifest
//!
//! ```text
//!    0   8  magic "SCDBMANI"
//!    8   4  format version (1)
//!   12   4  number of shards, N
//!   16   8  seed of the hash that assigns keys to shards
//!   24   8  generation
//!   32   8  the time the snapshot was started, Unix time in ms
//!   40      N entries of 16 bytes: length of the shard file in bytes,
//!           number of records in it
//!    …   8  checksum of everything before it
//! ```
//!
//! # Loading
//!
//! [`load_shard`] reads the keys of one shard of the *running* server from a
//! snapshot. If the server has as many shards as the snapshot (and assigns
//! keys the same way), that is the shard's own file. If not, every file is
//! read and each key goes to the shard that owns it now, so a snapshot can
//! be loaded by a server with a different number of threads. Keys whose
//! deadline has passed are skipped.
//!
//! Everything is verified while reading: a file that is damaged in any way
//! makes the load fail with an error that names the file and the problem.
//! The caller treats that as a failure to start; nothing is loaded
//! partially.
//!
//! **Which keys have expired** is decided by the caller, never by a clock
//! read in here ([`Expiry`]). A server that stands alone leaves out the
//! keys whose deadline lies before its own clock. A replica must not: what
//! it holds has to follow from the log alone, and its clock is not part of
//! the log. It keeps every key ([`Expiry::Keep`]) and lets the time of the
//! entries it applies afterwards decide.
//!
//! # Reading in steps
//!
//! [`ShardReader`] reads a shard file without doing any I/O and without
//! ever taking long: the caller gives it the bytes of the file as it gets
//! hold of them, in pieces of any size, and asks for the records a bounded
//! number at a time ([`ShardReader::step`]). A thread that has other work,
//! and gets the bytes of the file from io_uring, loads a snapshot that way
//! between its other duties. [`ShardLoader`] is the same with the checks
//! and the choice of keys that loading one shard's own file needs.
//!
//! [`read_shard_file`] and [`load_shard_file`] are these two, driven to the
//! end with blocking reads, so that a file reads the same in both ways.
//!
//! Apart from those two, [`load_shard`] and the writing of whole files,
//! which do blocking file I/O and are meant for startup, tools and tests,
//! this module only encodes and decodes. The running server writes the same
//! bytes through io_uring.

use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use shardcoredb_storage::snapshot::{Entry as Stored, Record, encode_record, entries};
use xxhash_rust::xxh3::{xxh3_64, xxh3_64_with_seed};

use crate::dispatch::shard_of;

/// The version of the file format a server that stands alone writes, and
/// the only version of the manifest.
pub const FORMAT_VERSION: u32 = 1;

/// The version of the shard file of a replicated shard, which says what of
/// the shard's log it includes and who the members of its group are. Also
/// what a node tells the other nodes of its group about the snapshots it
/// writes and reads.
pub const REPLICATED_FORMAT_VERSION: u32 = 3;

/// The version of the shard file of a replicated shard that names its
/// members by id alone. Read, and no longer written by the server.
pub const REPLICATED_IDS_FORMAT_VERSION: u32 = 2;

/// Name of the manifest in the snapshot directory.
pub const MANIFEST_NAME: &str = "snapshot.manifest";

/// Suffix of a file that is still being written.
pub const TMP_SUFFIX: &str = ".tmp";

const FILE_MAGIC: &[u8; 8] = b"SCDBSNAP";
const MANIFEST_MAGIC: &[u8; 8] = b"SCDBMANI";
const BLOCK_TAG: &[u8; 4] = b"BLCK";
const MEMBERSHIP_TAG: &[u8; 4] = b"CONF";
const END_TAG: &[u8; 4] = b"END.";

/// Length of the header of a shard file of version 1.
pub const FILE_HEADER_LEN: usize = 56;
/// Length of the header of a shard file of versions 2 and 3.
pub const REPLICATED_HEADER_LEN: usize = 72;
/// Most members, voters and learners together, a shard file may name.
pub const MAX_MEMBERS: usize = 255;
/// The longest address of a member in a shard file, in bytes.
pub const MAX_ADDRESS_LEN: usize = 255;
/// Bytes of the payload of a membership block of version 2 before the node
/// ids.
const MEMBERSHIP_FIXED_LEN: usize = 8;
/// Bytes of the payload of a membership block of version 3 before the
/// members.
const DETAILS_FIXED_LEN: usize = 32;
/// Bytes of a member in a membership block of version 3 besides its
/// address.
const MEMBER_FIXED_LEN: usize = 11;
/// Bytes a reader must have seen to know the magic number and the version.
const VERSION_END: usize = 12;
/// Length of the header in front of the payload of a block.
pub const BLOCK_HEADER_LEN: usize = 16;
/// Length of the end marker of a shard file.
pub const END_MARKER_LEN: usize = 32;

const MANIFEST_FIXED_LEN: usize = 40;
const MANIFEST_ENTRY_LEN: usize = 16;

/// Most shards a manifest may name; the same limit as the number of threads.
const MAX_SHARDS: u32 = 256;

/// A snapshot file that cannot be used, or an I/O error on the way.
#[derive(Debug)]
pub struct SnapshotError {
    path: PathBuf,
    problem: String,
}

impl SnapshotError {
    pub(crate) fn new(path: &Path, problem: impl Into<String>) -> Self {
        Self {
            path: path.to_owned(),
            problem: problem.into(),
        }
    }

    fn io(path: &Path, what: &str, error: &io::Error) -> Self {
        Self::new(path, format!("cannot {what}: {error}"))
    }

    /// The file the error is about.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl std::fmt::Display for SnapshotError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.path.display(), self.problem)
    }
}

impl std::error::Error for SnapshotError {}

/// What a manifest says about one shard file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShardFile {
    /// Length of the file in bytes.
    pub len: u64,
    /// Number of records in it.
    pub records: u64,
}

/// The contents of the manifest: which snapshot is current and what its
/// files must look like.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    pub generation: u64,
    /// Seed of the hash that assigned keys to shards when the snapshot was
    /// taken.
    pub seed: u64,
    /// When the snapshot was started, Unix time in milliseconds.
    pub started_ms: u64,
    /// One entry per shard, in shard order.
    pub files: Vec<ShardFile>,
}

impl Manifest {
    /// Number of shards of the server that took the snapshot.
    pub fn shards(&self) -> usize {
        self.files.len()
    }

    /// Number of keys in the snapshot.
    pub fn records(&self) -> u64 {
        self.files.iter().map(|file| file.records).sum()
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out =
            Vec::with_capacity(MANIFEST_FIXED_LEN + self.files.len() * MANIFEST_ENTRY_LEN + 8);
        out.extend_from_slice(MANIFEST_MAGIC);
        out.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        out.extend_from_slice(&(self.files.len() as u32).to_le_bytes());
        out.extend_from_slice(&self.seed.to_le_bytes());
        out.extend_from_slice(&self.generation.to_le_bytes());
        out.extend_from_slice(&self.started_ms.to_le_bytes());
        for file in &self.files {
            out.extend_from_slice(&file.len.to_le_bytes());
            out.extend_from_slice(&file.records.to_le_bytes());
        }
        let checksum = xxh3_64(&out);
        out.extend_from_slice(&checksum.to_le_bytes());
        out
    }

    /// Parses the bytes of a manifest file; the error says what is wrong
    /// with them.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() < 12 || &bytes[..8] != MANIFEST_MAGIC {
            return Err("not a snapshot manifest (wrong magic number)".to_owned());
        }
        check_version(u32_at(bytes, 8))?;
        if bytes.len() < MANIFEST_FIXED_LEN + 8 {
            return Err("truncated: the manifest is shorter than its header".to_owned());
        }
        let shards = u32_at(bytes, 12);
        if shards == 0 || shards > MAX_SHARDS {
            return Err(format!("impossible number of shards: {shards}"));
        }
        let len = MANIFEST_FIXED_LEN + shards as usize * MANIFEST_ENTRY_LEN + 8;
        if bytes.len() < len {
            return Err(format!(
                "truncated: {} bytes, but a manifest of {shards} shards has {len}",
                bytes.len()
            ));
        }
        if bytes.len() > len {
            return Err(format!(
                "{} bytes of unexpected data after the manifest",
                bytes.len() - len
            ));
        }
        if xxh3_64(&bytes[..len - 8]) != u64_at(bytes, len - 8) {
            return Err("checksum mismatch: the manifest is corrupt".to_owned());
        }
        let files = (0..shards as usize)
            .map(|shard| {
                let at = MANIFEST_FIXED_LEN + shard * MANIFEST_ENTRY_LEN;
                ShardFile {
                    len: u64_at(bytes, at),
                    records: u64_at(bytes, at + 8),
                }
            })
            .collect();
        Ok(Self {
            generation: u64_at(bytes, 24),
            seed: u64_at(bytes, 16),
            started_ms: u64_at(bytes, 32),
            files,
        })
    }

    /// Reads the manifest of the snapshot directory `dir`. `Ok(None)` if
    /// there is none: no snapshot has been taken there yet.
    pub fn read(dir: &Path) -> Result<Option<Self>, SnapshotError> {
        let path = dir.join(MANIFEST_NAME);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(SnapshotError::io(&path, "read the manifest", &error)),
        };
        Self::decode(&bytes)
            .map(Some)
            .map_err(|problem| SnapshotError::new(&path, problem))
    }
}

fn check_version(version: u32) -> Result<(), String> {
    if version == FORMAT_VERSION {
        Ok(())
    } else {
        Err(format!(
            "unsupported format version {version} (this server reads version {FORMAT_VERSION})"
        ))
    }
}

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().expect("four bytes"))
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().expect("eight bytes"))
}

/// Name of the file of `shard` in the snapshot of this generation.
pub fn shard_file_name(generation: u64, shard: usize) -> String {
    format!("snapshot-{generation:016x}-{shard}.scdb")
}

/// The generation in the name of a shard file, finished or temporary;
/// `None` for any other file.
pub fn generation_of(file_name: &str) -> Option<u64> {
    let name = file_name.strip_suffix(TMP_SUFFIX).unwrap_or(file_name);
    let (generation, shard) = name
        .strip_prefix("snapshot-")?
        .strip_suffix(".scdb")?
        .split_once('-')?;
    if generation.len() != 16 || shard.is_empty() || !shard.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    u64::from_str_radix(generation, 16).ok()
}

/// Removes what earlier runs left behind in the snapshot directory: shard
/// files of other generations than `keep`, and temporary files. Files that
/// are not snapshot files are left alone.
pub fn remove_stale_files(dir: &Path, keep: Option<u64>) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let stale = match generation_of(name) {
            Some(generation) => name.ends_with(TMP_SUFFIX) || Some(generation) != keep,
            None => name == format!("{MANIFEST_NAME}{TMP_SUFFIX}"),
        };
        if stale {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

/// What the header of a shard file says, in either version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardHeader {
    pub shard: u32,
    pub shards: u32,
    /// What identifies the assignment of keys to shards.
    pub seed: u64,
    pub generation: u64,
    /// The moment the snapshot of this shard shows, Unix time in
    /// milliseconds. For a replicated shard: the time up to which its log
    /// had been applied.
    pub started_ms: u64,
}

/// What of a shard's log a snapshot includes: the last entry whose effect
/// is in it, and who the members of the shard's group were at that entry.
///
/// The members are node ids. A file names at least one voter and at most
/// [`MAX_MEMBERS`] nodes, none of them 0 and none twice, each list in
/// ascending order, so that a membership has one encoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LastIncluded {
    /// The index of the entry.
    pub index: u64,
    /// The term of the entry.
    pub term: u64,
    /// The nodes whose votes count.
    pub voters: Vec<u64>,
    /// The nodes that receive the log without a vote.
    pub learners: Vec<u64>,
    /// What a file of version 3 says of the members besides; `None` for a
    /// file of version 2, which names them by id alone.
    pub details: Option<MemberDetails>,
}

/// What a shard file of version 3 says about the members of the shard's
/// group besides who votes and who does not.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MemberDetails {
    /// The number of changes the members have been through.
    pub epoch: u64,
    /// The highest node id that was ever a member: not below the id of any
    /// member.
    pub highest_id: u64,
    /// The address at which the other nodes reach each member, with its
    /// node id: one for every voter and learner, in ascending order of the
    /// ids. At most [`MAX_ADDRESS_LEN`] bytes each; may be empty.
    pub addresses: Vec<(u64, String)>,
}

impl LastIncluded {
    /// What is wrong with the membership, if anything.
    pub(crate) fn check_members(&self) -> Result<(), String> {
        if self.voters.is_empty() {
            return Err("the membership has no voters".to_owned());
        }
        let members = self.voters.len() + self.learners.len();
        if members > MAX_MEMBERS {
            return Err(format!(
                "the membership has {members} nodes, more than {MAX_MEMBERS}"
            ));
        }
        for (what, ids) in [("voters", &self.voters), ("learners", &self.learners)] {
            if ids.first() == Some(&0) {
                return Err(format!("the {what} of the membership include node 0"));
            }
            if !ids.is_sorted_by(|a, b| a < b) {
                return Err(format!(
                    "the {what} of the membership are not in ascending order"
                ));
            }
        }
        if let Some(both) = self
            .learners
            .iter()
            .find(|id| self.voters.binary_search(id).is_ok())
        {
            return Err(format!(
                "node {both} is a voter and a learner in the membership"
            ));
        }
        let Some(details) = &self.details else {
            return Ok(());
        };
        let mut ids: Vec<u64> = self.voters.iter().chain(&self.learners).copied().collect();
        ids.sort_unstable();
        if !details
            .addresses
            .iter()
            .map(|(id, _)| *id)
            .eq(ids.iter().copied())
        {
            return Err(
                "the addresses of the membership are not those of its voters and learners, in \
                 ascending order of the node ids"
                    .to_owned(),
            );
        }
        if let Some((id, address)) = details
            .addresses
            .iter()
            .find(|(_, address)| address.len() > MAX_ADDRESS_LEN)
        {
            return Err(format!(
                "the address of node {id} in the membership is {} bytes long, more than \
                 {MAX_ADDRESS_LEN}",
                address.len()
            ));
        }
        if let Some(highest) = ids.last().filter(|highest| **highest > details.highest_id) {
            return Err(format!(
                "the membership names node {highest}, above its highest node id {}",
                details.highest_id
            ));
        }
        Ok(())
    }

    /// The version of the file that holds this: 3 with the details of the
    /// members, 2 without.
    pub fn format_version(&self) -> u32 {
        match self.details {
            Some(_) => REPLICATED_FORMAT_VERSION,
            None => REPLICATED_IDS_FORMAT_VERSION,
        }
    }

    /// Appends the membership block of a file whose header has the
    /// checksum `header_checksum`, in the version the file has.
    fn encode_membership(&self, out: &mut Vec<u8>, header_checksum: u64) {
        let Some(details) = &self.details else {
            return self.encode_members(out, header_checksum);
        };
        out.extend_from_slice(MEMBERSHIP_TAG);
        let len_at = out.len();
        out.extend_from_slice(&[0; 12]);
        let payload = out.len();
        out.extend_from_slice(&details.epoch.to_le_bytes());
        out.extend_from_slice(&details.highest_id.to_le_bytes());
        out.extend_from_slice(&(details.addresses.len() as u32).to_le_bytes());
        // The two lists a change in two steps would need, and a reserved
        // field.
        out.extend_from_slice(&[0; 12]);
        for (id, address) in &details.addresses {
            out.extend_from_slice(&id.to_le_bytes());
            out.push(u8::from(self.learners.binary_search(id).is_ok()));
            // At most `MAX_ADDRESS_LEN` bytes.
            out.extend_from_slice(&(address.len() as u16).to_le_bytes());
            out.extend_from_slice(address.as_bytes());
        }
        // At most `MAX_MEMBERS` members.
        let len = (out.len() - payload) as u32;
        let checksum = xxh3_64_with_seed(&out[payload..], header_checksum);
        out[len_at..len_at + 4].copy_from_slice(&len.to_le_bytes());
        out[len_at + 4..payload].copy_from_slice(&checksum.to_le_bytes());
    }

    /// The voters, the learners and the details in the payload of a
    /// membership block of version 3, which has passed its checksum.
    fn decode_details(payload: &[u8]) -> Result<(Vec<u64>, Vec<u64>, MemberDetails), String> {
        if payload.len() < DETAILS_FIXED_LEN {
            return Err(format!(
                "the membership is {} bytes long, shorter than its fixed part",
                payload.len()
            ));
        }
        let (outgoing, next) = (u32_at(payload, 20), u32_at(payload, 24));
        if outgoing != 0 || next != 0 {
            return Err(format!(
                "the membership names {outgoing} voters on their way out and {next} learners to \
                 be: the snapshot was taken in the middle of a change of the members in two \
                 steps, which this server does not know"
            ));
        }
        if u32_at(payload, 28) != 0 {
            return Err("a reserved field of the membership is not zero".to_owned());
        }
        let count = u32_at(payload, 16) as usize;
        let mut details = MemberDetails {
            epoch: u64_at(payload, 0),
            highest_id: u64_at(payload, 8),
            addresses: Vec::new(),
        };
        let (mut voters, mut learners) = (Vec::new(), Vec::new());
        let mut rest = &payload[DETAILS_FIXED_LEN..];
        let short = || {
            format!(
                "the membership counts {count} members, which its {} bytes do not hold",
                payload.len()
            )
        };
        for _ in 0..count {
            if rest.len() < MEMBER_FIXED_LEN {
                return Err(short());
            }
            let id = u64_at(rest, 0);
            let len = usize::from(u16::from_le_bytes([rest[9], rest[10]]));
            match rest[8] {
                0 => voters.push(id),
                1 => learners.push(id),
                role => {
                    return Err(format!(
                        "node {id} has the role {role} in the membership, which is neither \
                         that of a voter nor that of a learner"
                    ));
                }
            }
            let address = rest
                .get(MEMBER_FIXED_LEN..MEMBER_FIXED_LEN + len)
                .ok_or_else(short)?;
            let address = std::str::from_utf8(address)
                .map_err(|_| format!("the address of node {id} in the membership is not text"))?;
            details.addresses.push((id, address.to_owned()));
            rest = &rest[MEMBER_FIXED_LEN + len..];
        }
        if !rest.is_empty() {
            return Err(short());
        }
        Ok((voters, learners, details))
    }

    /// Appends the membership block of a file whose header has the
    /// checksum `header_checksum`.
    fn encode_members(&self, out: &mut Vec<u8>, header_checksum: u64) {
        let len = MEMBERSHIP_FIXED_LEN + 8 * (self.voters.len() + self.learners.len());
        out.extend_from_slice(MEMBERSHIP_TAG);
        // At most `MAX_MEMBERS` ids.
        out.extend_from_slice(&(len as u32).to_le_bytes());
        let checksum_at = out.len();
        out.extend_from_slice(&[0; 8]);
        let payload = out.len();
        out.extend_from_slice(&(self.voters.len() as u32).to_le_bytes());
        out.extend_from_slice(&(self.learners.len() as u32).to_le_bytes());
        for id in self.voters.iter().chain(&self.learners) {
            out.extend_from_slice(&id.to_le_bytes());
        }
        debug_assert_eq!(out.len() - payload, len);
        let checksum = xxh3_64_with_seed(&out[payload..], header_checksum);
        out[checksum_at..payload].copy_from_slice(&checksum.to_le_bytes());
    }

    /// The voters and learners in the payload of a membership block, which
    /// has passed its checksum.
    fn decode_members(payload: &[u8]) -> Result<(Vec<u64>, Vec<u64>), String> {
        if payload.len() < MEMBERSHIP_FIXED_LEN {
            return Err(format!(
                "the membership is {} bytes long, shorter than its two counts",
                payload.len()
            ));
        }
        let (voters, learners) = (u32_at(payload, 0) as usize, u32_at(payload, 4) as usize);
        // The length is bounded, so the counts it must match are too.
        if payload.len() - MEMBERSHIP_FIXED_LEN != voters.saturating_add(learners).saturating_mul(8)
        {
            return Err(format!(
                "the membership counts {voters} voters and {learners} learners, which its {} \
                 bytes do not hold",
                payload.len()
            ));
        }
        let (ids, _) = payload[MEMBERSHIP_FIXED_LEN..].as_chunks::<8>();
        let mut ids = ids.iter().map(|id| u64::from_le_bytes(*id));
        let voters: Vec<u64> = ids.by_ref().take(voters).collect();
        Ok((voters, ids.collect()))
    }
}

impl ShardHeader {
    /// Appends the encoded header to `out`.
    pub fn encode(&self, out: &mut Vec<u8>) {
        let start = out.len();
        out.extend_from_slice(FILE_MAGIC);
        out.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        out.extend_from_slice(&self.shard.to_le_bytes());
        out.extend_from_slice(&self.shards.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(&self.seed.to_le_bytes());
        out.extend_from_slice(&self.generation.to_le_bytes());
        out.extend_from_slice(&self.started_ms.to_le_bytes());
        let checksum = xxh3_64(&out[start..]);
        out.extend_from_slice(&checksum.to_le_bytes());
        debug_assert_eq!(out.len() - start, FILE_HEADER_LEN);
    }

    /// Appends the start of the file of a replicated shard to `out`: the
    /// header, which names the last entry of the log the snapshot
    /// includes, and the membership. The blocks of records and the end
    /// marker follow as in a version 1 file, the first block of records
    /// being number 0. The file is of version 3 if `last` has the details
    /// of the members, and of version 2 if not.
    ///
    /// # Panics
    ///
    /// If the membership is not one a file can hold (see [`LastIncluded`]).
    pub fn encode_replicated(&self, out: &mut Vec<u8>, last: &LastIncluded) {
        if let Err(problem) = last.check_members() {
            panic!("{problem}");
        }
        let start = out.len();
        out.extend_from_slice(FILE_MAGIC);
        out.extend_from_slice(&last.format_version().to_le_bytes());
        out.extend_from_slice(&self.shard.to_le_bytes());
        out.extend_from_slice(&self.shards.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(&self.seed.to_le_bytes());
        out.extend_from_slice(&self.generation.to_le_bytes());
        out.extend_from_slice(&self.started_ms.to_le_bytes());
        out.extend_from_slice(&last.index.to_le_bytes());
        out.extend_from_slice(&last.term.to_le_bytes());
        let checksum = xxh3_64(&out[start..]);
        out.extend_from_slice(&checksum.to_le_bytes());
        debug_assert_eq!(out.len() - start, REPLICATED_HEADER_LEN);
        last.encode_membership(out, checksum);
    }

    /// The fields both versions have, at the same place in both.
    fn common(bytes: &[u8]) -> Self {
        Self {
            shard: u32_at(bytes, 12),
            shards: u32_at(bytes, 16),
            seed: u64_at(bytes, 24),
            generation: u64_at(bytes, 32),
            started_ms: u64_at(bytes, 40),
        }
    }

    /// Reads a header of version 1, whose magic number and version have
    /// been checked.
    fn decode(bytes: &[u8]) -> Result<Self, String> {
        if xxh3_64(&bytes[..48]) != u64_at(bytes, 48) {
            return Err("checksum mismatch in the file header".to_owned());
        }
        Ok(Self::common(bytes))
    }

    /// Reads a header of version 2 or 3, whose magic number and version
    /// have been checked. Returns it with the index and the term of the last
    /// entry included, and its checksum.
    fn decode_replicated(bytes: &[u8]) -> Result<(Self, u64, u64, u64), String> {
        let checksum = u64_at(bytes, 64);
        if xxh3_64(&bytes[..64]) != checksum {
            return Err("checksum mismatch in the file header".to_owned());
        }
        if u32_at(bytes, 20) != 0 {
            return Err("a reserved field of the file header is not zero".to_owned());
        }
        Ok((
            Self::common(bytes),
            u64_at(bytes, 48),
            u64_at(bytes, 56),
            checksum,
        ))
    }
}

/// Appends room for the header of a block to `out`. The payload is appended
/// after it and the header filled in by [`seal_block`].
pub fn begin_block(out: &mut Vec<u8>) {
    out.extend_from_slice(&[0; BLOCK_HEADER_LEN]);
}

/// Completes the block whose header starts at `out[at]` and whose payload is
/// the rest of `out`: fills in the header for a block that is number
/// `number` in its file. A block without payload is removed instead.
/// Returns whether there is a block.
///
/// # Panics
///
/// If the payload is 4 GiB or longer.
pub fn seal_block(out: &mut Vec<u8>, at: usize, number: u64) -> bool {
    let payload = at + BLOCK_HEADER_LEN;
    if out.len() == payload {
        out.truncate(at);
        return false;
    }
    let len = u32::try_from(out.len() - payload).expect("a block payload is shorter than 4 GiB");
    let checksum = xxh3_64_with_seed(&out[payload..], number);
    out[at..at + 4].copy_from_slice(BLOCK_TAG);
    out[at + 4..at + 8].copy_from_slice(&len.to_le_bytes());
    out[at + 8..payload].copy_from_slice(&checksum.to_le_bytes());
    true
}

/// The longest payload of a block, unless a single record is longer. The
/// format has room for 4 GiB.
const MAX_BLOCK_LEN: usize = 1 << 30;

/// Keeps a block from getting too long: if the payload of the block whose
/// header starts at `out[at]` is longer than [`MAX_BLOCK_LEN`], leaves as
/// many whole records in it as fit, at least one, and returns the others
/// behind room for the header of another block.
pub fn divide_block(out: &mut Vec<u8>, at: usize) -> Option<Vec<u8>> {
    divide_block_at(out, at, MAX_BLOCK_LEN)
}

fn divide_block_at(out: &mut Vec<u8>, at: usize, max_len: usize) -> Option<Vec<u8>> {
    let payload = &out[at + BLOCK_HEADER_LEN..];
    if payload.len() <= max_len {
        return None;
    }
    let mut end = 0;
    for entry in entries(payload) {
        let len = entry.expect("the store writes whole records").encoded_len();
        if end > 0 && end + len > max_len {
            break;
        }
        end += len;
    }
    if end == payload.len() {
        return None;
    }
    let mut rest = Vec::new();
    begin_block(&mut rest);
    rest.extend_from_slice(&payload[end..]);
    out.truncate(at + BLOCK_HEADER_LEN + end);
    Some(rest)
}

/// Appends the end marker of a shard file of `blocks` blocks and `records`
/// records.
pub fn end_marker(out: &mut Vec<u8>, generation: u64, blocks: u64, records: u64) {
    let start = out.len();
    out.extend_from_slice(END_TAG);
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&blocks.to_le_bytes());
    out.extend_from_slice(&records.to_le_bytes());
    let checksum = xxh3_64_with_seed(&out[start..], generation);
    out.extend_from_slice(&checksum.to_le_bytes());
    debug_assert_eq!(out.len() - start, END_MARKER_LEN);
}

/// Reads up to `buf.len()` bytes; fewer only at the end of the file.
fn read_up_to(file: &mut File, buf: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match file.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(read) => filled += read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(filled)
}

/// What a shard file that has been read to its end holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardSummary {
    /// Its header.
    pub header: ShardHeader,
    /// What of the shard's log the snapshot includes; `None` for a file of
    /// version 1, which says nothing about a log.
    pub last_included: Option<LastIncluded>,
    /// The number of records in the file.
    pub records: u64,
}

/// Why [`ShardReader::step`] returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// It has passed on as many records as it was allowed. There may be
    /// more: call it again.
    Paused,
    /// It needs more of the file ([`ShardReader::wanted`] bytes at least)
    /// before it can go on.
    Starved,
    /// The file has been read to its end and is intact.
    Done,
}

/// Reads and verifies a shard file of either version from its bytes, a
/// piece at a time, without I/O.
///
/// The caller reads the file by whatever means it has and passes the bytes
/// on in order with [`feed`](Self::feed), and calls [`step`](Self::step) to
/// have the records in them passed to a function, at most a given number
/// per call. Records are only passed on from a block whose checksum has
/// been verified. Whether the file as a whole is intact is known when a
/// step returns [`Step::Done`]: what was built from the records before that
/// must be thrown away if a step returns an error.
///
/// What a call costs is bounded by the number of records it may pass on,
/// plus the verification of the bytes fed: one checksum over each block, so
/// a writer that wants a reader never to be busy for long keeps its blocks
/// small.
///
/// The reader keeps the bytes it has been fed until it has passed on the
/// records in them. A caller that feeds what [`wanted`](Self::wanted) says,
/// or a bounded piece more, bounds that memory by the largest block.
///
/// ```
/// use shardcoredb::snapshot::{ShardHeader, ShardReader, Step, end_marker};
///
/// // A file without keys.
/// let mut file = Vec::new();
/// let header = ShardHeader { shard: 0, shards: 1, seed: 0, generation: 1, started_ms: 0 };
/// header.encode(&mut file);
/// end_marker(&mut file, 1, 0, 0);
///
/// let mut reader = ShardReader::new(file.len() as u64);
/// let mut records = 0;
/// loop {
///     match reader.step(100, |_, _| { records += 1; Ok(()) }).unwrap() {
///         Step::Paused => {}
///         // A real caller reads that many bytes at `offset()` from the file.
///         Step::Starved => {
///             let at = reader.offset() as usize;
///             reader.feed(&file[at..at + reader.wanted()]);
///         }
///         Step::Done => break,
///     }
/// }
/// assert_eq!(reader.summary().unwrap().header, header);
/// assert_eq!(records, 0);
/// ```
#[derive(Debug)]
pub struct ShardReader {
    file_len: u64,
    /// Where in the file `buf[start]` is: everything before it has been
    /// dealt with.
    at: u64,
    /// The bytes fed and not dealt with yet, from `start` on.
    buf: Vec<u8>,
    start: usize,
    stage: Stage,
    wanted: usize,
    header: Option<ShardHeader>,
    header_checksum: u64,
    last_included: Option<LastIncluded>,
    /// The file is of version 3: its membership has the details of the
    /// members.
    detailed: bool,
    /// Blocks of records, and records, read completely.
    blocks: u64,
    records: u64,
    failed: Option<String>,
}

/// What a [`ShardReader`] expects at its place in the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Header,
    Membership,
    /// A block of records, or the end marker.
    Block,
    /// The records of a verified block that starts at `block_at` in the
    /// file, of whose payload `left` bytes have not been passed on.
    Records {
        left: usize,
        block_at: u64,
    },
    Done,
}

fn truncated(at: u64) -> String {
    format!(
        "truncated: the file ends at byte {at} without an end marker \
         (the snapshot was not written completely)"
    )
}

impl ShardReader {
    /// A reader for a file of `file_len` bytes, of which it has seen
    /// nothing yet.
    ///
    /// The length is what tells a file that was cut short from one that
    /// has not been fed completely, and what keeps a damaged length field
    /// from making the reader wait for, or store, gigabytes.
    pub fn new(file_len: u64) -> Self {
        Self {
            file_len,
            at: 0,
            buf: Vec::new(),
            start: 0,
            stage: Stage::Header,
            wanted: 0,
            header: None,
            header_checksum: 0,
            detailed: false,
            last_included: None,
            blocks: 0,
            records: 0,
            failed: None,
        }
    }

    /// The number of bytes fed so far, which is where in the file the next
    /// bytes to feed are.
    pub fn offset(&self) -> u64 {
        self.at + self.buffered() as u64
    }

    /// How many more bytes the reader needs before a step can do anything,
    /// after a step that returned [`Step::Starved`]; 0 otherwise. The file
    /// has that many: a file too short for what it promises is an error,
    /// not a wait.
    pub fn wanted(&self) -> usize {
        self.wanted
    }

    /// Passes on the next bytes of the file, those at
    /// [`offset`](Self::offset): any number of them, but in order and
    /// without gaps. They are dropped if the reader has failed.
    ///
    /// # Panics
    ///
    /// If that is more than the file has.
    pub fn feed(&mut self, bytes: &[u8]) {
        if self.failed.is_some() {
            return;
        }
        assert!(
            bytes.len() as u64 <= self.file_len - self.offset(),
            "{} bytes fed at byte {} of a file of {}",
            bytes.len(),
            self.offset(),
            self.file_len
        );
        // Here and not in a step, so that a step never moves bytes.
        if self.start == self.buf.len() {
            self.buf.clear();
        } else {
            self.buf.drain(..self.start);
        }
        self.start = 0;
        self.buf.extend_from_slice(bytes);
        self.wanted = self.wanted.saturating_sub(bytes.len());
    }

    /// Tells the reader that the file has no more bytes than those fed,
    /// although it is supposed to: it was cut short after its length was
    /// taken. The reader fails; this returns the error.
    pub fn cut_short(&mut self) -> String {
        self.failed
            .get_or_insert_with(|| truncated(self.at + (self.buf.len() - self.start) as u64))
            .clone()
    }

    /// The header of the file, once a step has read it.
    pub fn header(&self) -> Option<&ShardHeader> {
        self.header.as_ref()
    }

    /// What of the shard's log the snapshot includes, once a step has read
    /// it; always `None` for a file of version 1. Known before the first
    /// record is passed on.
    pub fn last_included(&self) -> Option<&LastIncluded> {
        self.last_included.as_ref()
    }

    /// What the file holds, once a step has returned [`Step::Done`].
    pub fn summary(&self) -> Option<ShardSummary> {
        (self.stage == Stage::Done).then(|| ShardSummary {
            header: self.header.expect("a file read to its end has a header"),
            last_included: self.last_included.clone(),
            records: self.records,
        })
    }

    /// [`step_entries`](Self::step_entries) for a reader that stores strings
    /// alone. A collection is an error.
    pub fn step(
        &mut self,
        max_records: usize,
        mut visit: impl FnMut(&ShardHeader, Record<'_>) -> Result<(), String>,
    ) -> Result<Step, String> {
        self.step_entries(max_records, |header, entry| match entry {
            Stored::String(record) => visit(header, record),
            _ => Err(ONLY_STRINGS.to_owned()),
        })
    }

    /// Goes on reading: verifies what has been fed and passes the records
    /// to `visit`, in the order of the file, until `max_records` have been
    /// passed on in this call (one, if that is 0), the bytes fed are used
    /// up, or the file ends.
    ///
    /// An error, from the file or from `visit`, is final: every later call
    /// returns it again. It says what is wrong and where, but not in which
    /// file; the reader does not know.
    pub fn step_entries(
        &mut self,
        max_records: usize,
        mut visit: impl FnMut(&ShardHeader, Stored<'_>) -> Result<(), String>,
    ) -> Result<Step, String> {
        if let Some(problem) = &self.failed {
            return Err(problem.clone());
        }
        self.wanted = 0;
        let step = self.advance(max_records, &mut visit);
        if let Err(problem) = &step {
            self.failed = Some(problem.clone());
        }
        step
    }

    /// Reads what comes before the records, if it has been fed, and says
    /// whether it had: after that the header is known, and for a file of
    /// version 2 what it includes of the log. Fails like a step.
    fn start(&mut self) -> Result<bool, String> {
        if let Some(problem) = &self.failed {
            return Err(problem.clone());
        }
        self.wanted = 0;
        loop {
            let fed = match self.stage {
                Stage::Header => self.read_header(),
                Stage::Membership => self.read_membership(),
                _ => return Ok(true),
            };
            match fed {
                Ok(true) => {}
                Ok(false) => return Ok(false),
                Err(problem) => {
                    self.failed = Some(problem.clone());
                    return Err(problem);
                }
            }
        }
    }

    fn buffered(&self) -> usize {
        self.buf.len() - self.start
    }

    /// Whether the next `len` bytes of the file have been fed. An error if
    /// the file does not have them.
    fn have(&mut self, len: usize) -> Result<bool, String> {
        if self.at + len as u64 > self.file_len {
            return Err(truncated(self.file_len));
        }
        self.wanted = len.saturating_sub(self.buffered());
        Ok(self.wanted == 0)
    }

    fn consume(&mut self, len: usize) {
        self.start += len;
        self.at += len as u64;
    }

    fn advance(
        &mut self,
        max_records: usize,
        visit: &mut dyn FnMut(&ShardHeader, Stored<'_>) -> Result<(), String>,
    ) -> Result<Step, String> {
        let max_records = max_records.max(1);
        let mut passed = 0;
        loop {
            let fed = match self.stage {
                Stage::Done => return Ok(Step::Done),
                Stage::Header => self.read_header()?,
                Stage::Membership => self.read_membership()?,
                Stage::Block => self.read_block()?,
                Stage::Records { left: 0, .. } => {
                    self.blocks += 1;
                    self.stage = Stage::Block;
                    true
                }
                Stage::Records { left, block_at } => {
                    if passed == max_records {
                        return Ok(Step::Paused);
                    }
                    let header = self.header.as_ref().expect("the header comes first");
                    let mut records = entries(&self.buf[self.start..self.start + left]);
                    let place = |problem: String| {
                        format!("block {} at byte {block_at}: {problem}", self.blocks)
                    };
                    let record = records
                        .next()
                        .expect("the block has bytes left")
                        .map_err(|error| place(error.to_string()))?;
                    visit(header, record).map_err(place)?;
                    let len = left - records.rest().len();
                    self.consume(len);
                    self.stage = Stage::Records {
                        left: left - len,
                        block_at,
                    };
                    self.records += 1;
                    passed += 1;
                    true
                }
            };
            if !fed {
                return Ok(Step::Starved);
            }
        }
    }

    /// Each of these reads one part of the file if its bytes have been
    /// fed, and says whether they had.
    fn read_header(&mut self) -> Result<bool, String> {
        // A file too short to be told from something else is something
        // else, and one of an unknown version is that before it is too
        // short.
        let first = VERSION_END.min(usize::try_from(self.file_len).unwrap_or(usize::MAX));
        if !self.have(first)? {
            return Ok(false);
        }
        let bytes = &self.buf[self.start..];
        if first < VERSION_END || &bytes[..8] != FILE_MAGIC {
            return Err("not a snapshot file (wrong magic number)".to_owned());
        }
        let version = u32_at(bytes, 8);
        let len = match version {
            FORMAT_VERSION => FILE_HEADER_LEN,
            REPLICATED_IDS_FORMAT_VERSION | REPLICATED_FORMAT_VERSION => REPLICATED_HEADER_LEN,
            _ => {
                return Err(format!(
                    "unsupported format version {version} (this server reads versions \
                     {FORMAT_VERSION}, {REPLICATED_IDS_FORMAT_VERSION} and \
                     {REPLICATED_FORMAT_VERSION})"
                ));
            }
        };
        if !self.have(len)? {
            return Ok(false);
        }
        let bytes = &self.buf[self.start..self.start + len];
        if version == FORMAT_VERSION {
            self.header = Some(ShardHeader::decode(bytes)?);
            self.stage = Stage::Block;
        } else {
            let (header, index, term, checksum) = ShardHeader::decode_replicated(bytes)?;
            self.header = Some(header);
            self.header_checksum = checksum;
            // Completed by the membership.
            self.last_included = Some(LastIncluded {
                index,
                term,
                voters: Vec::new(),
                learners: Vec::new(),
                details: None,
            });
            self.detailed = version == REPLICATED_FORMAT_VERSION;
            self.stage = Stage::Membership;
        }
        self.consume(len);
        Ok(true)
    }

    fn read_membership(&mut self) -> Result<bool, String> {
        if !self.have(BLOCK_HEADER_LEN)? {
            return Ok(false);
        }
        let at = self.at;
        let head = &self.buf[self.start..self.start + BLOCK_HEADER_LEN];
        if &head[..4] != MEMBERSHIP_TAG {
            return Err(format!(
                "corrupt: no membership follows the header at byte {at} (unknown tag)"
            ));
        }
        let len = u32_at(head, 4) as usize;
        // Before the bytes are waited for: the longest membership is short.
        let longest = match self.detailed {
            true => DETAILS_FIXED_LEN + (MEMBER_FIXED_LEN + MAX_ADDRESS_LEN) * MAX_MEMBERS,
            false => MEMBERSHIP_FIXED_LEN + 8 * MAX_MEMBERS,
        };
        if len > longest {
            return Err(format!(
                "the membership at byte {at} is {len} bytes long, more than {MAX_MEMBERS} \
                 nodes take"
            ));
        }
        let checksum = u64_at(head, 8);
        if !self.have(BLOCK_HEADER_LEN + len)? {
            return Ok(false);
        }
        let payload = &self.buf[self.start + BLOCK_HEADER_LEN..self.start + BLOCK_HEADER_LEN + len];
        if xxh3_64_with_seed(payload, self.header_checksum) != checksum {
            return Err(format!(
                "checksum mismatch in the membership at byte {at}: the file is corrupt"
            ));
        }
        let (voters, learners, details) = match self.detailed {
            true => {
                let (voters, learners, details) = LastIncluded::decode_details(payload)?;
                (voters, learners, Some(details))
            }
            false => {
                let (voters, learners) = LastIncluded::decode_members(payload)?;
                (voters, learners, None)
            }
        };
        let last = self
            .last_included
            .as_mut()
            .expect("a membership follows the header of a replicated shard");
        last.voters = voters;
        last.learners = learners;
        last.details = details;
        last.check_members()?;
        self.consume(BLOCK_HEADER_LEN + len);
        self.stage = Stage::Block;
        Ok(true)
    }

    fn read_block(&mut self) -> Result<bool, String> {
        if !self.have(BLOCK_HEADER_LEN)? {
            return Ok(false);
        }
        let at = self.at;
        let tag: [u8; 4] = self.buf[self.start..self.start + 4]
            .try_into()
            .expect("four bytes");
        if &tag == END_TAG {
            return self.read_end_marker();
        }
        if &tag != BLOCK_TAG {
            return Err(format!(
                "corrupt: no block starts at byte {at} (unknown tag)"
            ));
        }
        let head = &self.buf[self.start..self.start + BLOCK_HEADER_LEN];
        let len = u32_at(head, 4) as usize;
        let checksum = u64_at(head, 8);
        // Refused here if the file is too short for it, before any of it is
        // waited for or stored: a damaged length must not make the reader
        // ask for gigabytes.
        if !self.have(BLOCK_HEADER_LEN + len)? {
            return Ok(false);
        }
        let payload = &self.buf[self.start + BLOCK_HEADER_LEN..self.start + BLOCK_HEADER_LEN + len];
        if xxh3_64_with_seed(payload, self.blocks) != checksum {
            return Err(format!(
                "checksum mismatch in block {} at byte {at}: the file is corrupt",
                self.blocks
            ));
        }
        self.consume(BLOCK_HEADER_LEN);
        self.stage = Stage::Records {
            left: len,
            block_at: at,
        };
        Ok(true)
    }

    fn read_end_marker(&mut self) -> Result<bool, String> {
        if !self.have(END_MARKER_LEN)? {
            return Ok(false);
        }
        let at = self.at;
        let generation = self.header.expect("the header comes first").generation;
        let marker = &self.buf[self.start..self.start + END_MARKER_LEN];
        if xxh3_64_with_seed(&marker[..24], generation) != u64_at(marker, 24) {
            return Err(format!("checksum mismatch in the end marker at byte {at}"));
        }
        let (blocks, records) = (u64_at(marker, 8), u64_at(marker, 16));
        if (blocks, records) != (self.blocks, self.records) {
            return Err(format!(
                "the end marker counts {blocks} blocks and {records} records, the file has {} \
                 and {}",
                self.blocks, self.records
            ));
        }
        let end = at + END_MARKER_LEN as u64;
        if end != self.file_len {
            return Err(format!(
                "{} bytes of unexpected data after the end marker",
                self.file_len - end
            ));
        }
        self.consume(END_MARKER_LEN);
        self.stage = Stage::Done;
        Ok(true)
    }
}

/// Which keys of a snapshot are left out when it is loaded because their
/// deadline has passed. The time that decides it is given here; nothing
/// that loads a snapshot reads a clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expiry {
    /// None: every key is loaded, whatever its deadline. For a replica,
    /// which must hold what the other replicas hold and expires keys by
    /// the time of the log entries it applies.
    Keep,
    /// Those that have expired at this time, in milliseconds on the
    /// timeline of the deadlines. For a server that stands alone: its
    /// clock.
    DropAt(u64),
}

impl Expiry {
    /// Whether `record` is left out.
    pub fn drops(self, record: &Record<'_>) -> bool {
        match self {
            Self::Keep => false,
            Self::DropAt(now_ms) => record.expired_at(now_ms),
        }
    }
}

/// What loading the file of one shard checks and counts for each record.
#[derive(Debug, Clone, Copy)]
struct Own {
    shard: usize,
    shards: usize,
    seed: u64,
    expiry: Expiry,
    loaded: Loaded,
}

impl Own {
    /// Whether the file is the one of this shard of this server.
    fn check(&self, header: &ShardHeader) -> Result<(), String> {
        if header.shard as usize == self.shard
            && header.shards as usize == self.shards
            && header.seed == self.seed
        {
            return Ok(());
        }
        Err(format!(
            "the file holds shard {} of {} with the keys assigned by {:#x}, not shard {} of {} \
             with the keys assigned by {:#x}",
            header.shard, header.shards, header.seed, self.shard, self.shards, self.seed
        ))
    }

    fn take(
        &mut self,
        record: Record<'_>,
        insert: &mut impl FnMut(&[u8], &[u8], Option<u64>),
    ) -> Result<(), String> {
        let owner = shard_of(record.key, self.shards);
        if owner != self.shard {
            return Err(format!(
                "a key of shard {owner} is in the file of shard {}",
                self.shard
            ));
        }
        if self.expiry.drops(&record) {
            self.loaded.expired += 1;
        } else {
            insert(record.key, record.value, record.deadline_ms);
            self.loaded.keys += 1;
        }
        Ok(())
    }
}

/// Loads the file of one shard of the running server from its bytes, a
/// piece at a time, without I/O: a [`ShardReader`] that also checks that
/// the file is this shard's and holds no key of another, and leaves out
/// the keys that `expiry` says have expired.
///
/// It reads files of both versions; whether a file without
/// [`last_included`](Self::last_included) will do is for the caller to say.
#[derive(Debug)]
pub struct ShardLoader {
    reader: ShardReader,
    own: Own,
    /// Whether the header has been read and found to be this shard's.
    checked: bool,
    failed: Option<String>,
}

impl ShardLoader {
    /// A loader for the file, `file_len` bytes long, of shard `shard` of a
    /// server with `shards` shards whose keys are assigned as `seed`
    /// identifies.
    pub fn new(file_len: u64, shard: usize, shards: usize, seed: u64, expiry: Expiry) -> Self {
        Self {
            reader: ShardReader::new(file_len),
            own: Own {
                shard,
                shards,
                seed,
                expiry,
                loaded: Loaded::default(),
            },
            checked: false,
            failed: None,
        }
    }

    /// See [`ShardReader::offset`].
    pub fn offset(&self) -> u64 {
        self.reader.offset()
    }

    /// See [`ShardReader::wanted`].
    pub fn wanted(&self) -> usize {
        self.reader.wanted()
    }

    /// See [`ShardReader::feed`].
    pub fn feed(&mut self, bytes: &[u8]) {
        if self.failed.is_none() {
            self.reader.feed(bytes);
        }
    }

    /// See [`ShardReader::cut_short`].
    pub fn cut_short(&mut self) -> String {
        match &self.failed {
            Some(problem) => problem.clone(),
            None => self.reader.cut_short(),
        }
    }

    /// The header of the file, once a step has read it and found the file
    /// to be this shard's.
    pub fn header(&self) -> Option<&ShardHeader> {
        self.reader.header().filter(|_| self.checked)
    }

    /// See [`ShardReader::last_included`].
    pub fn last_included(&self) -> Option<&LastIncluded> {
        self.reader.last_included()
    }

    /// See [`ShardReader::summary`].
    pub fn summary(&self) -> Option<ShardSummary> {
        self.reader.summary()
    }

    /// The keys passed to the caller and those left out, so far.
    pub fn loaded(&self) -> Loaded {
        self.own.loaded
    }

    /// Goes on loading: as [`ShardReader::step`], with every key that is
    /// kept passed to `insert` as key, value and deadline. A key that is
    /// left out counts towards `max_records` as well.
    pub fn step(
        &mut self,
        max_records: usize,
        mut insert: impl FnMut(&[u8], &[u8], Option<u64>),
    ) -> Result<Step, String> {
        if let Some(problem) = &self.failed {
            return Err(problem.clone());
        }
        // Before the first record, so that nothing of a file that belongs
        // elsewhere is taken, and so that such a file is refused in the
        // same way however it is fed.
        if !self.checked {
            if !self.reader.start()? {
                return Ok(Step::Starved);
            }
            let header = self.reader.header().expect("the start has been read");
            if let Err(problem) = self.own.check(header) {
                self.failed = Some(problem.clone());
                return Err(problem);
            }
            self.checked = true;
        }
        let own = &mut self.own;
        self.reader
            .step(max_records, |_, record| own.take(record, &mut insert))
    }
}

/// Why a file that holds a collection is refused by a reader of strings:
/// only a shard that is replicated reads files that way.
const ONLY_STRINGS: &str = "a key holds a hash or another collection, which a server started with \
                            --peers does not store";

/// How much of a file a blocking reader asks for at a time, unless one
/// block needs more.
const READ_LEN: usize = 256 * 1024;

/// Reads the file at `path` to its end with blocking reads, giving the
/// bytes to `feed` and calling `step` until the file is done or an error is
/// found. `step` returns what the reader's step did and the number of bytes
/// it wants.
fn read_to_end(
    path: &Path,
    mut feed: impl FnMut(Option<&[u8]>) -> Result<(), String>,
    mut step: impl FnMut() -> Result<(Step, usize), String>,
    file: &mut File,
    file_len: u64,
) -> Result<(), SnapshotError> {
    let fail = |problem: String| SnapshotError::new(path, problem);
    let mut chunk = Vec::new();
    let mut at = 0u64;
    loop {
        let (state, wanted) = step().map_err(fail)?;
        match state {
            Step::Done => return Ok(()),
            Step::Paused => {}
            Step::Starved => {
                // More than is asked for, to save reads, but never more
                // than the file has.
                let len = wanted.max(READ_LEN).min((file_len - at) as usize);
                chunk.resize(len, 0);
                let read = read_up_to(file, &mut chunk)
                    .map_err(|error| SnapshotError::io(path, "read the file", &error))?;
                if read == 0 {
                    // Shorter than it was when its length was taken.
                    return Err(fail(feed(None).expect_err("a file cut short")));
                }
                feed(Some(&chunk[..read])).map_err(fail)?;
                at += read as u64;
            }
        }
    }
}

fn open(path: &Path) -> Result<(File, u64), SnapshotError> {
    let file = File::open(path).map_err(|error| SnapshotError::io(path, "open", &error))?;
    let len = file
        .metadata()
        .map_err(|error| SnapshotError::io(path, "read the file", &error))?
        .len();
    Ok((file, len))
}

/// [`read_shard_entries`] for a caller that knows only strings. A file that
/// holds a collection is an error.
pub fn read_shard_file(
    path: &Path,
    mut visit: impl FnMut(&ShardHeader, Record<'_>) -> Result<(), String>,
) -> Result<ShardSummary, SnapshotError> {
    read_shard_entries(path, |header, entry| match entry {
        Stored::String(record) => visit(header, record),
        _ => Err(ONLY_STRINGS.to_owned()),
    })
}

/// Reads and verifies one shard file of either version, passing every
/// record to `visit`, and returns what the file holds.
///
/// `visit` has seen the records of the blocks before a damaged one by the
/// time the damage is found, so the caller must throw away what it has built
/// when this returns an error.
///
/// This is a [`ShardReader`] given the whole file with blocking reads.
pub fn read_shard_entries(
    path: &Path,
    mut visit: impl FnMut(&ShardHeader, Stored<'_>) -> Result<(), String>,
) -> Result<ShardSummary, SnapshotError> {
    let (mut file, file_len) = open(path)?;
    // Shared by the two closures, of which one runs at a time.
    let reader = std::cell::RefCell::new(ShardReader::new(file_len));
    read_to_end(
        path,
        |bytes| match bytes {
            Some(bytes) => {
                reader.borrow_mut().feed(bytes);
                Ok(())
            }
            None => Err(reader.borrow_mut().cut_short()),
        },
        || {
            let mut reader = reader.borrow_mut();
            let step = reader.step_entries(usize::MAX, &mut visit)?;
            Ok((step, reader.wanted()))
        },
        &mut file,
        file_len,
    )?;
    Ok(reader
        .into_inner()
        .summary()
        .expect("a file read to its end"))
}

/// Loads the file at `path` as the file of shard `shard` of a server with
/// `shards` shards whose keys are assigned as `seed` identifies: passes
/// every key that `expiry` does not leave out to `insert` as key, value and
/// deadline. Returns what the file holds and how many keys were loaded and
/// left out.
///
/// The file may be of either version; whether one without
/// [`ShardSummary::last_included`] will do is for the caller to say. As
/// with [`read_shard_file`], what was inserted must be thrown away if this
/// returns an error.
///
/// This is a [`ShardLoader`] given the whole file with blocking reads.
pub fn load_shard_file(
    path: &Path,
    shard: usize,
    shards: usize,
    seed: u64,
    expiry: Expiry,
    mut insert: impl FnMut(&[u8], &[u8], Option<u64>),
) -> Result<(ShardSummary, Loaded), SnapshotError> {
    let (mut file, file_len) = open(path)?;
    let loader = std::cell::RefCell::new(ShardLoader::new(file_len, shard, shards, seed, expiry));
    read_to_end(
        path,
        |bytes| match bytes {
            Some(bytes) => {
                loader.borrow_mut().feed(bytes);
                Ok(())
            }
            None => Err(loader.borrow_mut().cut_short()),
        },
        || {
            let mut loader = loader.borrow_mut();
            let step = loader.step(usize::MAX, &mut insert)?;
            Ok((step, loader.wanted()))
        },
        &mut file,
        file_len,
    )?;
    let loader = loader.into_inner();
    Ok((
        loader.summary().expect("a file read to its end"),
        loader.loaded(),
    ))
}

/// What [`load_shard`] found.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Loaded {
    /// Keys passed to the caller.
    pub keys: u64,
    /// Keys left out because their deadline has passed.
    pub expired: u64,
}

/// Reads the keys that belong to shard `shard` of a server with `shards`
/// shards from the snapshot described by `manifest`, and passes the entries
/// of each to `insert`. The parts of a hash are passed on even if its key
/// has expired and was not: `insert` has to ignore those (as
/// [`Engine::load`](shardcoredb_storage::Engine::load) does).
///
/// `seed` identifies how the running server assigns keys to shards. Keys
/// that have expired at `now_ms` are skipped ([`Expiry::DropAt`]). See the
/// module documentation for what happens when the snapshot was taken with
/// another number of shards.
pub fn load_shard(
    dir: &Path,
    manifest: &Manifest,
    shard: usize,
    shards: usize,
    seed: u64,
    now_ms: u64,
    mut insert: impl FnMut(Stored<'_>),
) -> Result<Loaded, SnapshotError> {
    let same_layout = manifest.shards() == shards && manifest.seed == seed;
    let files = if same_layout {
        shard..shard + 1
    } else {
        0..manifest.shards()
    };
    let mut loaded = Loaded::default();
    for file in files {
        let path = dir.join(shard_file_name(manifest.generation, file));
        let expected = manifest.files[file];
        let len = fs::metadata(&path)
            .map_err(|error| SnapshotError::io(&path, "open", &error))?
            .len();
        if len != expected.len {
            let hint = if len < expected.len {
                "truncated: "
            } else {
                ""
            };
            return Err(SnapshotError::new(
                &path,
                format!(
                    "{hint}the file is {len} bytes long, the manifest says {}",
                    expected.len
                ),
            ));
        }
        let summary = read_shard_entries(&path, |header, entry| {
            // Checked for every record, the first included, so that nothing
            // of a file that belongs elsewhere is taken.
            if header.generation != manifest.generation
                || header.shard as usize != file
                || header.shards as usize != manifest.shards()
                || header.seed != manifest.seed
            {
                return Err(
                    "the file does not belong to the snapshot the manifest names \
                            (generation, shard or shard count differ)"
                        .to_owned(),
                );
            }
            let owner = shard_of(entry.key(), shards);
            if owner != shard {
                if same_layout {
                    return Err(format!(
                        "a key of shard {owner} is in the file of shard {shard}"
                    ));
                }
                return Ok(());
            }
            if entry.expired_at(now_ms) {
                loaded.expired += 1;
            } else {
                loaded.keys += u64::from(!entry.is_part());
                insert(entry);
            }
            Ok(())
        })?;
        let (header, count) = (summary.header, summary.records);
        if count != expected.records || header.generation != manifest.generation {
            return Err(SnapshotError::new(
                &path,
                format!(
                    "the file holds {count} records of generation {}, the manifest says {} of \
                     generation {}",
                    header.generation, expected.records, manifest.generation
                ),
            ));
        }
        // After everything else, so that damage is reported as damage.
        if summary.last_included.is_some() {
            return Err(SnapshotError::new(
                &path,
                format!(
                    "the file is the snapshot of a replicated shard (format version {}), which \
                     a manifest does not name",
                    summary
                        .last_included
                        .as_ref()
                        .map_or(REPLICATED_FORMAT_VERSION, LastIncluded::format_version)
                ),
            ));
        }
    }
    Ok(loaded)
}

/// One key of a snapshot written with [`write_snapshot`]: key, value and
/// deadline.
pub type Entry = (Vec<u8>, Vec<u8>, Option<u64>);

/// Writes a complete snapshot with blocking I/O: one file per element of
/// `shards`, each holding the given keys in blocks of about `block_len`
/// bytes, and then the manifest. Files are written under a temporary name,
/// synced and renamed, the manifest last.
///
/// This is for tools and tests. The server writes the same files through
/// io_uring, a piece at a time.
pub fn write_snapshot(
    dir: &Path,
    generation: u64,
    seed: u64,
    started_ms: u64,
    shards: &[Vec<Entry>],
    block_len: usize,
) -> Result<Manifest, SnapshotError> {
    let mut manifest = Manifest {
        generation,
        seed,
        started_ms,
        files: Vec::new(),
    };
    for (shard, entries) in shards.iter().enumerate() {
        let header = ShardHeader {
            shard: shard as u32,
            shards: shards.len() as u32,
            seed,
            generation,
            started_ms,
        };
        let out = encode_shard_file(&header, None, entries, block_len);
        manifest.files.push(ShardFile {
            len: out.len() as u64,
            records: entries.len() as u64,
        });
        write_atomically(dir, &shard_file_name(generation, shard), &out)?;
    }
    write_atomically(dir, MANIFEST_NAME, &manifest.encode())?;
    Ok(manifest)
}

/// The bytes of a complete shard file with the given keys in blocks of
/// about `block_len` bytes: of version 2 if `last` says what of the shard's
/// log the keys include, else of version 1.
///
/// This is for tools and tests, like [`write_snapshot`].
///
/// # Panics
///
/// If the membership in `last` is not one a file can hold (see
/// [`LastIncluded`]).
pub fn encode_shard_file(
    header: &ShardHeader,
    last: Option<&LastIncluded>,
    entries: &[Entry],
    block_len: usize,
) -> Vec<u8> {
    let mut out = Vec::new();
    match last {
        Some(last) => header.encode_replicated(&mut out, last),
        None => header.encode(&mut out),
    }
    let mut blocks = 0;
    let mut block = out.len();
    begin_block(&mut out);
    for (key, value, deadline_ms) in entries {
        encode_record(&mut out, key, value, *deadline_ms);
        if out.len() - block >= block_len {
            blocks += u64::from(seal_block(&mut out, block, blocks));
            block = out.len();
            begin_block(&mut out);
        }
    }
    blocks += u64::from(seal_block(&mut out, block, blocks));
    end_marker(&mut out, header.generation, blocks, entries.len() as u64);
    out
}

/// Writes `bytes` to `dir/name` by way of a temporary file, so that the
/// file is either absent (or as it was) or complete.
fn write_atomically(dir: &Path, name: &str, bytes: &[u8]) -> Result<(), SnapshotError> {
    let path = dir.join(name);
    let tmp = dir.join(format!("{name}{TMP_SUFFIX}"));
    let write = || -> io::Result<()> {
        let mut file = File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(&tmp, &path)?;
        // Makes the rename itself durable.
        File::open(dir)?.sync_all()
    };
    write().map_err(|error| SnapshotError::io(&path, "write", &error))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;
    use crate::dispatch::{SHARD_LAYOUT, SHARD_SEED};

    /// A directory of its own for one test, removed when dropped.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            static NEXT: AtomicU32 = AtomicU32::new(0);
            let path = std::env::temp_dir().join(format!(
                "scdb-snapshot-{name}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    const NOW: u64 = 1_000_000;

    /// `count` keys of all kinds: empty and long values, with deadlines in
    /// the future and without.
    fn entries(count: usize) -> Vec<Entry> {
        (0..count)
            .map(|i| {
                let key = format!("key:{i}").into_bytes();
                let value = match i % 7 {
                    0 => Vec::new(),
                    1 => vec![i as u8; 3_000],
                    _ => format!("value-{i}").into_bytes(),
                };
                let deadline = (i % 3 == 0).then_some(NOW + 1 + i as u64);
                (key, value, deadline)
            })
            .collect()
    }

    /// Splits `entries` the way a server with `shards` shards holds them.
    fn by_shard(entries: &[Entry], shards: usize) -> Vec<Vec<Entry>> {
        let mut out = vec![Vec::new(); shards];
        for entry in entries {
            out[shard_of(&entry.0, shards)].push(entry.clone());
        }
        out
    }

    type Image = BTreeMap<Vec<u8>, (Vec<u8>, Option<u64>)>;

    fn image(entries: &[Entry]) -> Image {
        entries
            .iter()
            .map(|(key, value, deadline)| (key.clone(), (value.clone(), *deadline)))
            .collect()
    }

    /// Loads the snapshot in `dir` the way a server with `shards` shards
    /// does: every shard on its own, all of them or nothing.
    fn load(dir: &Path, shards: usize, now_ms: u64) -> Result<Image, SnapshotError> {
        let manifest = Manifest::read(dir)?.expect("a manifest");
        let mut image = Image::new();
        for shard in 0..shards {
            load_shard(
                dir,
                &manifest,
                shard,
                shards,
                SHARD_LAYOUT,
                now_ms,
                strings(|key, value, deadline| {
                    assert_eq!(shard_of(key, shards), shard);
                    let previous = image.insert(key.to_vec(), (value.to_vec(), deadline));
                    assert!(previous.is_none(), "a key was loaded twice");
                }),
            )?;
        }
        Ok(image)
    }

    fn write(dir: &Path, entries: &[Entry], shards: usize, block_len: usize) -> Manifest {
        write_snapshot(
            dir,
            7,
            SHARD_LAYOUT,
            NOW,
            &by_shard(entries, shards),
            block_len,
        )
        .unwrap()
    }

    /// A receiver of entries that must all be strings.
    fn strings(mut insert: impl FnMut(&[u8], &[u8], Option<u64>)) -> impl FnMut(super::Stored<'_>) {
        move |entry| match entry {
            super::Stored::String(record) => insert(record.key, record.value, record.deadline_ms),
            other => panic!("not a string: {other:?}"),
        }
    }

    #[test]
    fn a_long_block_is_divided_between_records() {
        let mut out = b"header".to_vec();
        begin_block(&mut out);
        for i in 0..50u8 {
            encode_record(&mut out, &[i], &vec![i; usize::from(i)], None);
        }
        let whole = out[6 + BLOCK_HEADER_LEN..].to_vec();
        for max_len in [1, 60, 500, whole.len() - 1, whole.len()] {
            let mut block = out.clone();
            let mut at = 6;
            let mut blocks = Vec::new();
            while let Some(rest) = divide_block_at(&mut block, at, max_len) {
                blocks.push(std::mem::replace(&mut block, rest)[at + BLOCK_HEADER_LEN..].to_vec());
                at = 0;
            }
            blocks.push(block[at + BLOCK_HEADER_LEN..].to_vec());
            for block in &blocks {
                assert!(block.len() <= max_len.max(10 + 49), "{}", block.len());
                assert!(super::entries(block).all(|entry| entry.is_ok()));
            }
            assert_eq!(blocks.len() == 1, max_len == whole.len());
            assert_eq!(blocks.concat(), whole);
        }
    }

    #[test]
    fn a_snapshot_round_trips() {
        let entries = entries(2_000);
        for shards in [1, 2, 5] {
            for block_len in [1, 4_000, usize::MAX] {
                let dir = TempDir::new("roundtrip");
                let manifest = write(&dir.0, &entries, shards, block_len);
                assert_eq!(manifest.shards(), shards);
                assert_eq!(manifest.records(), 2_000);
                assert_eq!(Manifest::read(&dir.0).unwrap(), Some(manifest));
                assert_eq!(load(&dir.0, shards, NOW).unwrap(), image(&entries));
            }
        }
    }

    #[test]
    fn an_empty_snapshot_round_trips() {
        let dir = TempDir::new("empty");
        write(&dir.0, &[], 3, 100);
        assert_eq!(load(&dir.0, 3, NOW).unwrap(), Image::new());
        assert_eq!(load(&dir.0, 2, NOW).unwrap(), Image::new());
    }

    #[test]
    fn no_manifest_means_no_snapshot() {
        let dir = TempDir::new("none");
        assert_eq!(Manifest::read(&dir.0).unwrap(), None);
    }

    #[test]
    fn keys_are_routed_again_when_the_number_of_shards_differs() {
        let entries = entries(3_000);
        for (written, loaded) in [(1, 4), (4, 1), (3, 8), (8, 3), (2, 2)] {
            let dir = TempDir::new("reroute");
            write(&dir.0, &entries, written, 10_000);
            assert_eq!(
                load(&dir.0, loaded, NOW).unwrap(),
                image(&entries),
                "written with {written} shards, loaded with {loaded}"
            );
        }
    }

    #[test]
    fn keys_are_routed_again_when_the_shard_hash_differs() {
        let entries = entries(500);
        let dir = TempDir::new("seed");
        // Written by a server that assigned keys to shards differently: here,
        // all to the wrong one.
        let mut shards = by_shard(&entries, 2);
        shards.swap(0, 1);
        write_snapshot(&dir.0, 1, SHARD_LAYOUT ^ 1, NOW, &shards, 1_000).unwrap();
        assert_eq!(load(&dir.0, 2, NOW).unwrap(), image(&entries));
    }

    #[test]
    fn a_snapshot_from_before_hash_tags_puts_tagged_keys_where_they_belong_now() {
        // A server without hash tags placed every key by its whole name and
        // wrote its own hash seed into the manifest.
        let mut entries = entries(400);
        for i in 0..200 {
            let key = format!("{{user:{}}}:field:{i}", i % 9).into_bytes();
            entries.push((key, format!("tagged-{i}").into_bytes(), None));
        }
        let old_shard_of = |key: &[u8], shards: usize| {
            (xxhash_rust::xxh3::xxh3_64_with_seed(key, SHARD_SEED) % shards as u64) as usize
        };
        for shards in [2, 3, 4] {
            let mut files = vec![Vec::new(); shards];
            for entry in &entries {
                files[old_shard_of(&entry.0, shards)].push(entry.clone());
            }
            // Some tagged keys move: the test would prove nothing otherwise.
            assert!(
                entries
                    .iter()
                    .any(|entry| old_shard_of(&entry.0, shards) != shard_of(&entry.0, shards))
            );
            let dir = TempDir::new("pretag");
            write_snapshot(&dir.0, 3, SHARD_SEED, NOW, &files, 1_000).unwrap();
            // `load` checks that every key reaches the shard that owns it now.
            assert_eq!(load(&dir.0, shards, NOW).unwrap(), image(&entries));
        }
    }

    #[test]
    fn expired_keys_are_not_loaded() {
        let entries = entries(300);
        let dir = TempDir::new("expired");
        write(&dir.0, &entries, 2, 1_000);
        let later = NOW + 100;
        let manifest = Manifest::read(&dir.0).unwrap().unwrap();
        let mut loaded = Loaded::default();
        let mut live = Image::new();
        for shard in 0..2 {
            let part = load_shard(
                &dir.0,
                &manifest,
                shard,
                2,
                SHARD_LAYOUT,
                later,
                strings(|k, v, d| {
                    live.insert(k.to_vec(), (v.to_vec(), d));
                }),
            )
            .unwrap();
            loaded.keys += part.keys;
            loaded.expired += part.expired;
        }
        let expected: Vec<Entry> = entries
            .into_iter()
            .filter(|(_, _, deadline)| deadline.is_none_or(|d| d >= later))
            .collect();
        assert_eq!(live, image(&expected));
        assert_eq!(loaded.keys as usize, expected.len());
        assert_eq!(loaded.keys + loaded.expired, 300);
        assert!(loaded.expired > 0);
    }

    fn shard_path(dir: &Path, shard: usize) -> PathBuf {
        dir.join(shard_file_name(7, shard))
    }

    /// Loading must fail, with a message that names the file and contains
    /// `needle`, whatever number of shards the server has.
    #[track_caller]
    fn assert_load_fails(dir: &Path, file: &Path, needle: &str) {
        for shards in [2, 3] {
            let error = load(dir, shards, NOW).expect_err("a damaged snapshot was loaded");
            let message = error.to_string();
            assert_eq!(error.path(), file, "{message}");
            assert!(
                message.contains(needle) && message.contains(file.to_str().unwrap()),
                "unexpected message: {message}"
            );
        }
    }

    #[test]
    fn a_truncated_shard_file_is_rejected_at_every_length() {
        let entries = entries(60);
        let dir = TempDir::new("truncated");
        write(&dir.0, &entries, 2, 600);
        let path = shard_path(&dir.0, 1);
        let bytes = fs::read(&path).unwrap();
        for len in 0..bytes.len() {
            fs::write(&path, &bytes[..len]).unwrap();
            assert_load_fails(&dir.0, &path, "truncated");
            // The file on its own, without the manifest's word for its
            // length, is recognised as incomplete too.
            let error = read_shard_file(&path, |_, _| Ok(()))
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("truncated") || error.contains("magic"),
                "length {len}: {error}"
            );
        }
        fs::write(&path, &bytes).unwrap();
        assert_eq!(load(&dir.0, 2, NOW).unwrap(), image(&entries));
    }

    #[test]
    fn a_flipped_bit_anywhere_in_a_shard_file_is_detected() {
        let entries = entries(40);
        let dir = TempDir::new("flipped");
        write(&dir.0, &entries, 2, 500);
        let path = shard_path(&dir.0, 0);
        let bytes = fs::read(&path).unwrap();
        for at in 0..bytes.len() {
            let mut damaged = bytes.clone();
            damaged[at] ^= 1 << (at % 8);
            fs::write(&path, &damaged).unwrap();
            let error = load(&dir.0, 2, NOW)
                .expect_err("a file with a flipped bit was loaded")
                .to_string();
            assert!(error.contains(path.to_str().unwrap()), "byte {at}: {error}");
            assert!(read_shard_file(&path, |_, _| Ok(())).is_err(), "byte {at}");
        }
    }

    #[test]
    fn a_flipped_bit_in_the_manifest_is_detected() {
        let dir = TempDir::new("manifest");
        write(&dir.0, &entries(40), 2, 500);
        let path = dir.0.join(MANIFEST_NAME);
        let bytes = fs::read(&path).unwrap();
        for at in 0..bytes.len() {
            let mut damaged = bytes.clone();
            damaged[at] ^= 0x10;
            fs::write(&path, &damaged).unwrap();
            let error = Manifest::read(&dir.0).unwrap_err();
            assert_eq!(error.path(), path);
        }
        for len in 0..bytes.len() {
            fs::write(&path, &bytes[..len]).unwrap();
            assert!(Manifest::read(&dir.0).is_err(), "length {len}");
        }
        let mut longer = bytes;
        longer.push(0);
        fs::write(&path, &longer).unwrap();
        let error = Manifest::read(&dir.0).unwrap_err().to_string();
        assert!(error.contains("unexpected data"), "{error}");
    }

    #[test]
    fn another_format_version_is_refused_with_a_clear_message() {
        let dir = TempDir::new("version");
        write(&dir.0, &entries(40), 2, 500);
        // In a shard file. The header checksum is recomputed, so that the
        // version is the only thing wrong with the file.
        let path = shard_path(&dir.0, 0);
        let good = fs::read(&path).unwrap();
        for version in [0u32, 4, u32::MAX] {
            let mut bytes = good.clone();
            bytes[8..12].copy_from_slice(&version.to_le_bytes());
            let checksum = xxh3_64(&bytes[..48]);
            bytes[48..56].copy_from_slice(&checksum.to_le_bytes());
            fs::write(&path, &bytes).unwrap();
            let expected = format!(
                "unsupported format version {version} (this server reads versions 1, 2 and 3)"
            );
            assert_load_fails(&dir.0, &path, &expected);
            // Known from the first twelve bytes, whatever follows them.
            fs::write(&path, &bytes[..12]).unwrap();
            let error = read_shard_file(&path, |_, _| Ok(()))
                .unwrap_err()
                .to_string();
            assert!(error.contains(&expected), "{error}");
        }
        fs::write(&path, &good).unwrap();

        // In the manifest, of which there is one version.
        let expected = "unsupported format version 2 (this server reads version 1)";
        let path = dir.0.join(MANIFEST_NAME);
        let mut bytes = fs::read(&path).unwrap();
        bytes[8..12].copy_from_slice(&2u32.to_le_bytes());
        let end = bytes.len() - 8;
        let checksum = xxh3_64(&bytes[..end]);
        bytes[end..].copy_from_slice(&checksum.to_le_bytes());
        fs::write(&path, &bytes).unwrap();
        let error = Manifest::read(&dir.0).unwrap_err().to_string();
        assert!(error.contains(expected), "{error}");
    }

    #[test]
    fn files_of_another_snapshot_are_refused() {
        let entries = entries(200);
        let dir = TempDir::new("mixed");
        write(&dir.0, &entries, 2, 1_000);
        let path = shard_path(&dir.0, 0);

        // A missing file.
        let bytes = fs::read(&path).unwrap();
        fs::remove_file(&path).unwrap();
        assert_load_fails(&dir.0, &path, "cannot open");

        // The file of the other shard under this name.
        fs::copy(shard_path(&dir.0, 1), &path).unwrap();
        assert!(load(&dir.0, 2, NOW).is_err());

        // A complete file of the same length with a block left out and the
        // rest moved up cannot be built without breaking a checksum; blocks
        // in another order are caught by the seed of the block checksum.
        let first = FILE_HEADER_LEN;
        let first_len = BLOCK_HEADER_LEN + u32_at(&bytes, first + 4) as usize;
        let second = first + first_len;
        let second_len = BLOCK_HEADER_LEN + u32_at(&bytes, second + 4) as usize;
        let mut swapped = bytes[..first].to_vec();
        swapped.extend_from_slice(&bytes[second..second + second_len]);
        swapped.extend_from_slice(&bytes[first..first + first_len]);
        swapped.extend_from_slice(&bytes[second + second_len..]);
        assert_eq!(swapped.len(), bytes.len());
        fs::write(&path, &swapped).unwrap();
        assert_load_fails(&dir.0, &path, "checksum mismatch in block 0");

        // Data after the end marker.
        let mut longer = bytes.clone();
        longer.extend_from_slice(b"more");
        fs::write(&path, &longer).unwrap();
        let error = read_shard_file(&path, |_, _| Ok(()))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("unexpected data after the end marker"),
            "{error}"
        );

        fs::write(&path, &bytes).unwrap();
        assert_eq!(load(&dir.0, 2, NOW).unwrap(), image(&entries));
    }

    #[test]
    fn file_names() {
        assert_eq!(shard_file_name(0x2a, 3), "snapshot-000000000000002a-3.scdb");
        assert_eq!(generation_of("snapshot-000000000000002a-3.scdb"), Some(42));
        assert_eq!(
            generation_of("snapshot-000000000000002a-17.scdb.tmp"),
            Some(42)
        );
        for other in [
            "snapshot.manifest",
            "snapshot-2a-3.scdb",
            "snapshot-000000000000002a-.scdb",
            "snapshot-000000000000002a-x.scdb",
            "snapshot-000000000000002a-3.rdb",
            "notes.txt",
        ] {
            assert_eq!(generation_of(other), None, "{other}");
        }
    }

    #[test]
    fn stale_files_are_removed_and_everything_else_is_kept() {
        let dir = TempDir::new("stale");
        write(&dir.0, &entries(10), 2, 100);
        let touch = |name: &str| fs::write(dir.0.join(name), b"x").unwrap();
        touch(&shard_file_name(6, 0));
        touch(&shard_file_name(8, 1));
        touch(&format!("{}{TMP_SUFFIX}", shard_file_name(7, 0)));
        touch(&format!("{MANIFEST_NAME}{TMP_SUFFIX}"));
        touch("notes.txt");
        remove_stale_files(&dir.0, Some(7)).unwrap();
        let mut left: Vec<String> = fs::read_dir(&dir.0)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        left.sort();
        assert_eq!(
            left,
            [
                "notes.txt".to_owned(),
                shard_file_name(7, 0),
                shard_file_name(7, 1),
                MANIFEST_NAME.to_owned(),
            ]
        );
        assert_eq!(load(&dir.0, 2, NOW).unwrap().len(), 10);
    }

    // Version 2, and reading in steps.

    fn last() -> LastIncluded {
        LastIncluded {
            index: 0x0102_0304_0506_0708,
            term: 0x1112_1314,
            voters: vec![1, 2, 5],
            learners: vec![7],
            details: None,
        }
    }

    fn header(shard: usize, shards: usize) -> ShardHeader {
        ShardHeader {
            shard: shard as u32,
            shards: shards as u32,
            seed: SHARD_LAYOUT,
            generation: 7,
            started_ms: NOW,
        }
    }

    /// The keys of `entries` that shard `shard` of `shards` holds.
    fn of_shard(entries: &[Entry], shard: usize, shards: usize) -> Vec<Entry> {
        by_shard(entries, shards).swap_remove(shard)
    }

    /// `count` keys with short values, for files that are read very often.
    fn small_entries(count: usize) -> Vec<Entry> {
        (0..count)
            .map(|i| {
                let key = format!("k{i}").into_bytes();
                let deadline = (i % 3 == 0).then_some(NOW + 1 + i as u64);
                (key, vec![i as u8; i % 5], deadline)
            })
            .collect()
    }

    fn owned(record: Record<'_>) -> Entry {
        (
            record.key.to_vec(),
            record.value.to_vec(),
            record.deadline_ms,
        )
    }

    /// Reads a file with blocking reads.
    fn read_at_once(path: &Path) -> Result<(ShardSummary, Vec<Entry>), SnapshotError> {
        let mut records = Vec::new();
        let summary = read_shard_file(path, |_, record| {
            records.push(owned(record));
            Ok(())
        })?;
        Ok((summary, records))
    }

    /// Reads the bytes of a file with a reader that is fed `chunk` bytes at
    /// a time and asked for `budget` records at a time.
    fn read_in_steps(
        bytes: &[u8],
        chunk: usize,
        budget: usize,
    ) -> Result<(ShardSummary, Vec<Entry>), String> {
        let mut reader = ShardReader::new(bytes.len() as u64);
        let mut records = Vec::new();
        loop {
            let before = records.len();
            let step = reader.step(budget, |_, record| {
                records.push(owned(record));
                Ok(())
            })?;
            let passed = records.len() - before;
            assert!(passed <= budget, "{passed} records in a step of {budget}");
            match step {
                Step::Done => {
                    assert_eq!(reader.offset(), bytes.len() as u64);
                    assert_eq!(reader.wanted(), 0);
                    let summary = reader.summary().unwrap();
                    assert_eq!(Some(&summary.header), reader.header());
                    assert_eq!(summary.last_included.as_ref(), reader.last_included());
                    return Ok((summary, records));
                }
                Step::Paused => {
                    assert_eq!(passed, budget);
                    assert_eq!(reader.wanted(), 0);
                    // What the file says about itself is known by the first
                    // record.
                    let header = reader.header().expect("a header before the records");
                    assert_eq!(u32_at(bytes, 12), header.shard);
                    let replicated = u32_at(bytes, 8) >= REPLICATED_IDS_FORMAT_VERSION;
                    assert_eq!(
                        reader.last_included().is_some_and(|l| !l.voters.is_empty()),
                        replicated
                    );
                }
                Step::Starved => {
                    let at = reader.offset() as usize;
                    // It never asks for what the file does not have.
                    assert!(reader.wanted() > 0 && at + reader.wanted() <= bytes.len());
                    assert_eq!(reader.summary(), None);
                    reader.feed(&bytes[at..at.saturating_add(chunk).min(bytes.len())]);
                }
            }
        }
    }

    /// Reads a file in both ways, in steps of several sizes, and checks
    /// that all agree: on the contents, or on what is wrong.
    #[track_caller]
    fn read_both_ways(path: &Path, bytes: &[u8]) -> Result<(ShardSummary, Vec<Entry>), String> {
        fs::write(path, bytes).unwrap();
        let at_once = read_at_once(path).map_err(|error| {
            assert_eq!(error.path(), path);
            let message = error.to_string();
            let problem = message
                .strip_prefix(&format!("{}: ", path.display()))
                .expect("the path in front of the problem");
            problem.to_owned()
        });
        for (chunk, budget) in [(1, 1), (7, 3), (64, 1_000), (usize::MAX, 2), (5_000, 1)] {
            assert_eq!(
                read_in_steps(bytes, chunk, budget),
                at_once,
                "fed {chunk} bytes and asked for {budget} records at a time"
            );
        }
        at_once
    }

    #[test]
    fn a_version_2_file_begins_as_documented() {
        let mut bytes = Vec::new();
        ShardHeader {
            shard: 3,
            shards: 8,
            seed: 0x2122_2324_2526_2728,
            generation: 0x3132,
            started_ms: 0x4142_4344,
        }
        .encode_replicated(&mut bytes, &last());

        assert_eq!(&bytes[0..8], b"SCDBSNAP");
        assert_eq!(bytes[8..12], 2u32.to_le_bytes());
        assert_eq!(bytes[12..16], 3u32.to_le_bytes());
        assert_eq!(bytes[16..20], 8u32.to_le_bytes());
        assert_eq!(bytes[20..24], [0; 4]);
        assert_eq!(bytes[24..32], 0x2122_2324_2526_2728u64.to_le_bytes());
        assert_eq!(bytes[32..40], 0x3132u64.to_le_bytes());
        assert_eq!(bytes[40..48], 0x4142_4344u64.to_le_bytes());
        assert_eq!(bytes[48..56], 0x0102_0304_0506_0708u64.to_le_bytes());
        assert_eq!(bytes[56..64], 0x1112_1314u64.to_le_bytes());
        let header_checksum = xxh3_64(&bytes[..64]);
        assert_eq!(bytes[64..72], header_checksum.to_le_bytes());
        assert_eq!(REPLICATED_HEADER_LEN, 72);

        assert_eq!(&bytes[72..76], b"CONF");
        assert_eq!(bytes[76..80], 40u32.to_le_bytes());
        let mut payload = Vec::new();
        payload.extend_from_slice(&3u32.to_le_bytes());
        payload.extend_from_slice(&1u32.to_le_bytes());
        for id in [1u64, 2, 5, 7] {
            payload.extend_from_slice(&id.to_le_bytes());
        }
        assert_eq!(
            bytes[80..88],
            xxh3_64_with_seed(&payload, header_checksum).to_le_bytes()
        );
        assert_eq!(bytes[88..], payload);
    }

    #[test]
    fn a_version_2_file_differs_from_version_1_only_in_its_beginning() {
        let entries = of_shard(&entries(60), 1, 2);
        let old = encode_shard_file(&header(1, 2), None, &entries, 600);
        let new = encode_shard_file(&header(1, 2), Some(&last()), &entries, 600);
        let membership = BLOCK_HEADER_LEN + MEMBERSHIP_FIXED_LEN + 8 * 4;
        assert_eq!(
            new.len(),
            old.len() + (REPLICATED_HEADER_LEN - FILE_HEADER_LEN) + membership
        );
        // The blocks of records, numbered from 0 in both, and the end
        // marker, which counts only those.
        assert_eq!(
            new[REPLICATED_HEADER_LEN + membership..],
            old[FILE_HEADER_LEN..]
        );
        // And the fields the headers share.
        assert_eq!(new[12..48], old[12..48]);
    }

    #[test]
    fn a_version_2_file_round_trips() {
        let dir = TempDir::new("v2-roundtrip");
        let path = dir.0.join("shard.scdb");
        let all = entries(600);
        for (shard, shards) in [(0, 1), (1, 2), (4, 5)] {
            let entries = of_shard(&all, shard, shards);
            for block_len in [1, 4_000, usize::MAX] {
                let bytes =
                    encode_shard_file(&header(shard, shards), Some(&last()), &entries, block_len);
                let (summary, records) = read_both_ways(&path, &bytes).unwrap();
                assert_eq!(
                    summary,
                    ShardSummary {
                        header: header(shard, shards),
                        last_included: Some(last()),
                        records: entries.len() as u64,
                    }
                );
                assert_eq!(records, entries);
            }
        }
    }

    #[test]
    fn memberships_and_log_positions_round_trip() {
        let dir = TempDir::new("v2-members");
        let path = dir.0.join("shard.scdb");
        let many: Vec<u64> = (1..=MAX_MEMBERS as u64).collect();
        let cases = [
            (0, 0, vec![1], vec![]),
            (1, 1, vec![u64::MAX], vec![1]),
            (u64::MAX, u64::MAX, vec![1, 2, 3], vec![4, 5]),
            (5, 2, vec![2, 4, 6], vec![1, 3, 5, 7]),
            (5, 2, many.clone(), vec![]),
            (5, 2, vec![300], many[..MAX_MEMBERS - 1].to_vec()),
        ];
        for (index, term, voters, learners) in cases {
            let last = LastIncluded {
                index,
                term,
                voters,
                learners,
                details: None,
            };
            let entries = small_entries(3);
            let bytes = encode_shard_file(&header(0, 1), Some(&last), &entries, 100);
            let (summary, records) = read_both_ways(&path, &bytes).unwrap();
            assert_eq!(summary.last_included, Some(last));
            assert_eq!(records, entries);
        }
    }

    #[test]
    fn an_empty_version_2_file_round_trips() {
        let dir = TempDir::new("v2-empty");
        let path = dir.0.join("shard.scdb");
        let bytes = encode_shard_file(&header(2, 3), Some(&last()), &[], 100);
        assert_eq!(
            bytes.len(),
            REPLICATED_HEADER_LEN + BLOCK_HEADER_LEN + 40 + END_MARKER_LEN
        );
        let (summary, records) = read_both_ways(&path, &bytes).unwrap();
        assert_eq!(summary.last_included, Some(last()));
        assert_eq!((summary.records, records.len()), (0, 0));
    }

    #[test]
    fn a_version_1_file_reads_as_it_always_did() {
        // The file as the format describes it, put together by hand: what a
        // server wrote before there was a second version.
        let entries = [
            (b"plain".to_vec(), b"value".to_vec(), None),
            (b"timed".to_vec(), Vec::new(), Some(NOW + 5)),
            (b"third".to_vec(), vec![9; 300], None),
        ];
        let record = |(key, value, deadline): &Entry| {
            let mut out = vec![u8::from(deadline.is_some())];
            out.extend_from_slice(&(key.len() as u32).to_le_bytes());
            out.extend_from_slice(&(value.len() as u32).to_le_bytes());
            if let Some(deadline) = deadline {
                out.extend_from_slice(&deadline.to_le_bytes());
            }
            out.extend_from_slice(key);
            out.extend_from_slice(value);
            out
        };
        let mut file = b"SCDBSNAP".to_vec();
        file.extend_from_slice(&1u32.to_le_bytes());
        file.extend_from_slice(&0u32.to_le_bytes());
        file.extend_from_slice(&1u32.to_le_bytes());
        file.extend_from_slice(&0u32.to_le_bytes());
        file.extend_from_slice(&SHARD_LAYOUT.to_le_bytes());
        file.extend_from_slice(&7u64.to_le_bytes());
        file.extend_from_slice(&NOW.to_le_bytes());
        let checksum = xxh3_64(&file);
        file.extend_from_slice(&checksum.to_le_bytes());
        assert_eq!(file.len(), 56);
        let blocks = [
            [record(&entries[0]), record(&entries[1])].concat(),
            record(&entries[2]),
        ];
        for (number, payload) in blocks.iter().enumerate() {
            file.extend_from_slice(b"BLCK");
            file.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            file.extend_from_slice(&xxh3_64_with_seed(payload, number as u64).to_le_bytes());
            file.extend_from_slice(payload);
        }
        let end = file.len();
        file.extend_from_slice(b"END.");
        file.extend_from_slice(&0u32.to_le_bytes());
        file.extend_from_slice(&2u64.to_le_bytes());
        file.extend_from_slice(&3u64.to_le_bytes());
        let checksum = xxh3_64_with_seed(&file[end..], 7);
        file.extend_from_slice(&checksum.to_le_bytes());

        let dir = TempDir::new("v1");
        let path = dir.0.join(shard_file_name(7, 0));
        let (summary, records) = read_both_ways(&path, &file).unwrap();
        assert_eq!(
            summary,
            ShardSummary {
                header: header(0, 1),
                last_included: None,
                records: 3,
            }
        );
        assert_eq!(records, entries);

        // It is still what is written without a log position, byte for byte,
        // by the header alone and as a whole file.
        let mut written = Vec::new();
        header(0, 1).encode(&mut written);
        assert_eq!(written, file[..56]);
        let first = record(&entries[0]).len() + record(&entries[1]).len();
        assert_eq!(
            encode_shard_file(&header(0, 1), None, &entries, first),
            file
        );

        // And it loads: through a manifest, as the file of its shard, and
        // in steps.
        let manifest = Manifest {
            generation: 7,
            seed: SHARD_LAYOUT,
            started_ms: NOW,
            files: vec![ShardFile {
                len: file.len() as u64,
                records: 3,
            }],
        };
        fs::write(dir.0.join(MANIFEST_NAME), manifest.encode()).unwrap();
        assert_eq!(load(&dir.0, 1, NOW).unwrap(), image(&entries));
        let mut loaded = Vec::new();
        let (summary, counts) = load_shard_file(
            &path,
            0,
            1,
            SHARD_LAYOUT,
            Expiry::DropAt(NOW),
            |key, value, deadline| loaded.push((key.to_vec(), value.to_vec(), deadline)),
        )
        .unwrap();
        assert_eq!(summary.last_included, None);
        assert_eq!((counts.keys, counts.expired), (3, 0));
        assert_eq!(loaded, entries);
        assert_eq!(
            load_in_steps(&file, 0, 1, SHARD_LAYOUT, Expiry::DropAt(NOW), 11, 2),
            Ok((summary, counts, loaded))
        );
    }

    #[test]
    fn reading_in_steps_gives_what_reading_at_once_gives() {
        let dir = TempDir::new("steps");
        let path = dir.0.join("shard.scdb");
        let entries = of_shard(&entries(200), 0, 2);
        for last in [None, Some(last())] {
            for block_len in [1, 700, usize::MAX] {
                let bytes = encode_shard_file(&header(0, 2), last.as_ref(), &entries, block_len);
                fs::write(&path, &bytes).unwrap();
                let at_once = read_at_once(&path).unwrap();
                assert_eq!(at_once.1, entries);
                assert_eq!(at_once.0.last_included, last);
                for chunk in [1, 2, 15, 16, 17, 333, 4_096, usize::MAX] {
                    for budget in [1, 2, 9, usize::MAX] {
                        // The cheapest case is covered by the others.
                        if chunk == 1 && block_len != 700 {
                            continue;
                        }
                        assert_eq!(
                            read_in_steps(&bytes, chunk, budget).as_ref(),
                            Ok(&at_once),
                            "blocks of {block_len}, fed {chunk} bytes and asked for {budget} \
                             records at a time"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn a_step_passes_on_no_more_records_than_it_may() {
        let entries = small_entries(50);
        let bytes = encode_shard_file(&header(0, 1), Some(&last()), &entries, 64);
        let mut reader = ShardReader::new(bytes.len() as u64);
        // All of the file at once: what bounds a step is the budget alone.
        reader.feed(&bytes);
        let mut seen = 0;
        for expected in [7, 7, 7, 7, 7, 7, 7, 1] {
            let before = seen;
            let step = reader.step(7, |_, _| {
                seen += 1;
                Ok(())
            });
            assert_eq!(seen - before, expected);
            let last_step = seen == 50;
            assert_eq!(step, Ok(if last_step { Step::Done } else { Step::Paused }));
        }
        // Asking for none gets one, so that a loop always makes progress.
        let mut reader = ShardReader::new(bytes.len() as u64);
        reader.feed(&bytes);
        let mut seen = 0;
        let step = reader.step(0, |_, _| {
            seen += 1;
            Ok(())
        });
        assert_eq!((step, seen), (Ok(Step::Paused), 1));
    }

    #[test]
    fn a_truncated_version_2_file_is_rejected_at_every_length() {
        let dir = TempDir::new("v2-truncated");
        let path = dir.0.join("shard.scdb");
        let entries = of_shard(&small_entries(90), 1, 2);
        let bytes = encode_shard_file(&header(1, 2), Some(&last()), &entries, 80);
        for len in 0..bytes.len() {
            let problem = read_both_ways(&path, &bytes[..len]).expect_err("a truncated file");
            let expected = if len < 12 {
                "not a snapshot file (wrong magic number)".to_owned()
            } else {
                format!(
                    "truncated: the file ends at byte {len} without an end marker (the \
                     snapshot was not written completely)"
                )
            };
            assert_eq!(problem, expected, "length {len}");
            let error = load_shard_file(&path, 1, 2, SHARD_LAYOUT, Expiry::Keep, |_, _, _| {})
                .expect_err("a truncated file was loaded");
            assert_eq!(error.to_string(), format!("{}: {expected}", path.display()));
        }
        assert_eq!(read_both_ways(&path, &bytes).unwrap().1, entries);
    }

    #[test]
    fn a_file_cut_short_while_it_is_read_is_truncated() {
        let bytes = encode_shard_file(&header(0, 1), Some(&last()), &small_entries(20), 64);
        for fed in [0, 11, 72, 100, bytes.len() - 1] {
            let mut reader = ShardReader::new(bytes.len() as u64);
            reader.feed(&bytes[..fed]);
            while reader.step(3, |_, _| Ok(())).unwrap() == Step::Paused {}
            let problem = reader.cut_short();
            assert!(
                problem.starts_with(&format!("truncated: the file ends at byte {fed} ")),
                "{problem}"
            );
            assert_eq!(reader.step(3, |_, _| Ok(())), Err(problem.clone()));
            assert_eq!(reader.cut_short(), problem);
        }
    }

    #[test]
    fn a_flipped_bit_anywhere_in_a_version_2_file_is_detected() {
        let dir = TempDir::new("v2-flipped");
        let path = dir.0.join("shard.scdb");

        // Every bit of a small file, read in steps.
        let entries = small_entries(30);
        let bytes = encode_shard_file(&header(0, 1), Some(&last()), &entries, 80);
        assert_eq!(read_in_steps(&bytes, usize::MAX, 4).unwrap().1, entries);
        for bit in 0..bytes.len() * 8 {
            let mut damaged = bytes.clone();
            damaged[bit / 8] ^= 1 << (bit % 8);
            let whole = read_in_steps(&damaged, usize::MAX, usize::MAX)
                .expect_err("a file with a flipped bit was read");
            assert_eq!(
                read_in_steps(&damaged, 13, 4),
                Err(whole),
                "bit {bit} of byte {}",
                bit / 8
            );
        }

        // One bit of every byte, read in both ways and loaded.
        let entries = of_shard(&small_entries(60), 0, 2);
        let bytes = encode_shard_file(&header(0, 2), Some(&last()), &entries, 80);
        for at in 0..bytes.len() {
            let mut damaged = bytes.clone();
            damaged[at] ^= 1 << (at % 8);
            let problem = read_both_ways(&path, &damaged).expect_err("a flipped bit was read");
            let error = load_shard_file(&path, 0, 2, SHARD_LAYOUT, Expiry::Keep, |_, _, _| {})
                .expect_err("a file with a flipped bit was loaded");
            assert_eq!(
                error.to_string(),
                format!("{}: {problem}", path.display()),
                "byte {at}"
            );
        }
    }

    #[test]
    fn data_after_the_end_marker_is_refused_in_both_ways() {
        let dir = TempDir::new("v2-longer");
        let path = dir.0.join("shard.scdb");
        let mut bytes = encode_shard_file(&header(0, 1), Some(&last()), &small_entries(9), 64);
        bytes.extend_from_slice(b"more");
        assert_eq!(
            read_both_ways(&path, &bytes),
            Err("4 bytes of unexpected data after the end marker".to_owned())
        );
    }

    /// The bytes of `file`, of version 2, with the payload of its
    /// membership replaced and the checksum of the block made to match.
    fn with_membership(file: &[u8], payload: &[u8]) -> Vec<u8> {
        let at = REPLICATED_HEADER_LEN;
        let old = u32_at(file, at + 4) as usize;
        let mut out = file[..at].to_vec();
        out.extend_from_slice(b"CONF");
        out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        let seed = u64_at(file, REPLICATED_HEADER_LEN - 8);
        out.extend_from_slice(&xxh3_64_with_seed(payload, seed).to_le_bytes());
        out.extend_from_slice(payload);
        out.extend_from_slice(&file[at + BLOCK_HEADER_LEN + old..]);
        out
    }

    fn membership(voters: &[u64], learners: &[u64]) -> Vec<u8> {
        let mut payload = (voters.len() as u32).to_le_bytes().to_vec();
        payload.extend_from_slice(&(learners.len() as u32).to_le_bytes());
        for id in voters.iter().chain(learners) {
            payload.extend_from_slice(&id.to_le_bytes());
        }
        payload
    }

    #[test]
    fn a_membership_that_makes_no_sense_is_refused() {
        let dir = TempDir::new("v2-membership");
        let path = dir.0.join("shard.scdb");
        let file = encode_shard_file(&header(0, 1), Some(&last()), &small_entries(5), 64);
        // The helper builds what the writer builds.
        assert_eq!(with_membership(&file, &membership(&[1, 2, 5], &[7])), file);

        let too_many: Vec<u64> = (1..=MAX_MEMBERS as u64 + 1).collect();
        let mut counts_more = membership(&[1, 2], &[]);
        counts_more[0] = 3;
        let mut counts_fewer = membership(&[1, 2], &[3]);
        counts_fewer[4] = 0;
        let mut counts_far_more = membership(&[1], &[]);
        counts_far_more[..8].fill(0xff);
        let cases: [(Vec<u8>, &str); 12] = [
            (membership(&[], &[]), "the membership has no voters"),
            (membership(&[], &[3]), "the membership has no voters"),
            (
                membership(&[0, 2], &[]),
                "the voters of the membership include node 0",
            ),
            (
                membership(&[1], &[0]),
                "the learners of the membership include node 0",
            ),
            (
                membership(&[2, 1], &[]),
                "the voters of the membership are not in ascending order",
            ),
            (
                membership(&[1, 1], &[]),
                "the voters of the membership are not in ascending order",
            ),
            (
                membership(&[1], &[4, 3]),
                "the learners of the membership are not in ascending order",
            ),
            (
                membership(&[1, 3], &[2, 3]),
                "node 3 is a voter and a learner in the membership",
            ),
            (
                counts_more,
                "the membership counts 3 voters and 0 learners, which its 24 bytes do not hold",
            ),
            (
                counts_fewer,
                "the membership counts 2 voters and 0 learners, which its 32 bytes do not hold",
            ),
            (
                counts_far_more,
                "the membership counts 4294967295 voters and 4294967295 learners, which its \
                 16 bytes do not hold",
            ),
            (
                membership(&[1], &[])[..7].to_vec(),
                "the membership is 7 bytes long, shorter than its two counts",
            ),
        ];
        for (payload, expected) in cases {
            let damaged = with_membership(&file, &payload);
            assert_eq!(
                read_both_ways(&path, &damaged),
                Err(expected.to_owned()),
                "{payload:?}"
            );
        }
        // More nodes than a file may name: refused by the length, before
        // the bytes are waited for.
        let damaged = with_membership(&file, &membership(&too_many, &[]));
        assert_eq!(
            read_both_ways(&path, &damaged),
            Err("the membership at byte 72 is 2056 bytes long, more than 255 nodes take".into())
        );
        let mut reader = ShardReader::new(damaged.len() as u64);
        reader.feed(&damaged[..REPLICATED_HEADER_LEN + BLOCK_HEADER_LEN]);
        assert!(reader.step(1, |_, _| Ok(())).is_err());

        // Something else where the membership belongs: here, the first
        // block of records.
        let at = REPLICATED_HEADER_LEN;
        let len = BLOCK_HEADER_LEN + u32_at(&file, at + 4) as usize;
        let mut without = file[..at].to_vec();
        without.extend_from_slice(&file[at + len..]);
        assert_eq!(
            read_both_ways(&path, &without),
            Err("corrupt: no membership follows the header at byte 72 (unknown tag)".into())
        );
        // And a second membership where the records begin.
        let mut twice = file[..at + len].to_vec();
        twice.extend_from_slice(&file[at..]);
        assert_eq!(
            read_both_ways(&path, &twice),
            Err(format!(
                "corrupt: no block starts at byte {} (unknown tag)",
                at + len
            ))
        );
    }

    #[test]
    #[should_panic(expected = "the membership has no voters")]
    fn a_membership_without_voters_is_not_written() {
        let last = LastIncluded {
            voters: Vec::new(),
            ..last()
        };
        header(0, 1).encode_replicated(&mut Vec::new(), &last);
    }

    #[test]
    #[should_panic(expected = "the membership has 256 nodes, more than 255")]
    fn a_membership_of_too_many_nodes_is_not_written() {
        let last = LastIncluded {
            voters: (1..=200).collect(),
            learners: (201..=256).collect(),
            ..last()
        };
        header(0, 1).encode_replicated(&mut Vec::new(), &last);
    }

    #[test]
    fn a_membership_belongs_to_the_file_it_was_written_in() {
        let dir = TempDir::new("v2-moved");
        let path = dir.0.join("shard.scdb");
        let entries = small_entries(5);
        let one = encode_shard_file(&header(0, 1), Some(&last()), &entries, 64);
        // The same shard one entry later, with one node more.
        let later = LastIncluded {
            index: last().index + 1,
            learners: vec![7, 8],
            ..last()
        };
        let other = encode_shard_file(&header(0, 1), Some(&later), &entries, 64);
        let at = REPLICATED_HEADER_LEN;
        let end = |file: &[u8]| at + BLOCK_HEADER_LEN + u32_at(file, at + 4) as usize;

        let mut moved = one[..at].to_vec();
        moved.extend_from_slice(&other[at..end(&other)]);
        moved.extend_from_slice(&one[end(&one)..]);
        assert_eq!(
            read_both_ways(&path, &moved),
            Err("checksum mismatch in the membership at byte 72: the file is corrupt".into())
        );
        // The header of one version in front of the rest of the other.
        let mut old = Vec::new();
        header(0, 1).encode(&mut old);
        old.extend_from_slice(&one[at..]);
        assert_eq!(
            read_both_ways(&path, &old),
            Err("corrupt: no block starts at byte 56 (unknown tag)".into())
        );
        let plain = encode_shard_file(&header(0, 1), None, &entries, 64);
        let mut new = one[..at].to_vec();
        new.extend_from_slice(&plain[FILE_HEADER_LEN..]);
        assert_eq!(
            read_both_ways(&path, &new),
            Err("corrupt: no membership follows the header at byte 72 (unknown tag)".into())
        );
    }

    #[test]
    fn a_reserved_field_of_a_version_2_header_must_be_zero() {
        let mut bytes = encode_shard_file(&header(0, 1), Some(&last()), &[], 64);
        bytes[20] = 1;
        let checksum = xxh3_64(&bytes[..64]);
        bytes[64..72].copy_from_slice(&checksum.to_le_bytes());
        assert_eq!(
            read_in_steps(&bytes, usize::MAX, 1),
            Err("a reserved field of the file header is not zero".to_owned())
        );
    }

    #[test]
    fn a_reader_that_failed_stays_failed() {
        let entries = small_entries(20);
        let mut bytes = encode_shard_file(&header(0, 1), Some(&last()), &entries, 64);
        // Damage in the third block of records.
        let mut at = REPLICATED_HEADER_LEN;
        for _ in 0..3 {
            at += BLOCK_HEADER_LEN + u32_at(&bytes, at + 4) as usize;
        }
        bytes[at + BLOCK_HEADER_LEN] ^= 1;

        let mut reader = ShardReader::new(bytes.len() as u64);
        reader.feed(&bytes[..at + 20]);
        let mut seen = 0;
        let mut count = |_: &ShardHeader, _: Record<'_>| {
            seen += 1;
            Ok(())
        };
        assert_eq!(reader.step(usize::MAX, &mut count), Ok(Step::Starved));
        reader.feed(&bytes[at + 20..at + 200]);
        let problem = reader.step(usize::MAX, &mut count).unwrap_err();
        assert_eq!(
            problem,
            format!("checksum mismatch in block 2 at byte {at}: the file is corrupt")
        );
        // What is fed afterwards is dropped, and no record is passed on.
        let offset = reader.offset();
        reader.feed(&bytes[at + 200..]);
        assert_eq!(reader.offset(), offset);
        assert_eq!(reader.step(usize::MAX, &mut count), Err(problem.clone()));
        assert_eq!(reader.summary(), None);
        // The records of the blocks before the damage have been.
        assert!(seen > 0 && seen < 20);

        // An error of the function the records go to is final as well.
        let good = encode_shard_file(&header(0, 1), Some(&last()), &entries, 64);
        let mut reader = ShardReader::new(good.len() as u64);
        reader.feed(&good);
        let mut seen = 0;
        let mut refuse_third = |_: &ShardHeader, _: Record<'_>| {
            seen += 1;
            if seen == 3 {
                Err("no room".to_owned())
            } else {
                Ok(())
            }
        };
        let problem = reader.step(usize::MAX, &mut refuse_third).unwrap_err();
        assert!(problem.ends_with(": no room"), "{problem}");
        assert_eq!(reader.step(usize::MAX, &mut refuse_third), Err(problem));
        assert_eq!(seen, 3);
    }

    #[test]
    #[should_panic(expected = "5 bytes fed at byte 0 of a file of 4")]
    fn a_reader_is_not_fed_more_than_the_file_has() {
        ShardReader::new(4).feed(b"SCDBS");
    }

    type Load = (ShardSummary, Loaded, Vec<Entry>);

    /// Loads the bytes of a file with a loader that is fed `chunk` bytes at
    /// a time and asked for `budget` records at a time.
    fn load_in_steps(
        bytes: &[u8],
        shard: usize,
        shards: usize,
        seed: u64,
        expiry: Expiry,
        chunk: usize,
        budget: usize,
    ) -> Result<Load, String> {
        let mut loader = ShardLoader::new(bytes.len() as u64, shard, shards, seed, expiry);
        let mut loaded = Vec::new();
        loop {
            let counted = loader.loaded();
            let step = loader.step(budget, |key, value, deadline| {
                loaded.push((key.to_vec(), value.to_vec(), deadline));
            })?;
            let now = loader.loaded();
            assert_eq!(now.keys as usize, loaded.len());
            let records = (now.keys + now.expired) - (counted.keys + counted.expired);
            assert!(records as usize <= budget);
            match step {
                Step::Done => return Ok((loader.summary().unwrap(), now, loaded)),
                Step::Paused => assert_eq!(records as usize, budget),
                Step::Starved => {
                    let at = loader.offset() as usize;
                    assert!(loader.wanted() > 0);
                    loader.feed(&bytes[at..at.saturating_add(chunk).min(bytes.len())]);
                }
            }
        }
    }

    /// Loads a file with blocking reads and in steps of several sizes, and
    /// checks that all agree.
    #[track_caller]
    fn load_both_ways(
        path: &Path,
        bytes: &[u8],
        shard: usize,
        shards: usize,
        seed: u64,
        expiry: Expiry,
    ) -> Result<Load, String> {
        fs::write(path, bytes).unwrap();
        let mut loaded = Vec::new();
        let at_once = load_shard_file(path, shard, shards, seed, expiry, |key, value, deadline| {
            loaded.push((key.to_vec(), value.to_vec(), deadline));
        })
        .map(|(summary, counts)| (summary, counts, loaded))
        .map_err(|error| {
            let message = error.to_string();
            let problem = message
                .strip_prefix(&format!("{}: ", path.display()))
                .expect("the path in front of the problem");
            problem.to_owned()
        });
        for (chunk, budget) in [(1, 1), (7, 3), (64, 1_000), (usize::MAX, 2)] {
            assert_eq!(
                load_in_steps(bytes, shard, shards, seed, expiry, chunk, budget),
                at_once,
                "fed {chunk} bytes and asked for {budget} records at a time"
            );
        }
        at_once
    }

    #[test]
    fn loading_in_steps_loads_what_loading_at_once_loads() {
        let dir = TempDir::new("load-steps");
        let path = dir.0.join("shard.scdb");
        let entries = of_shard(&entries(300), 1, 3);
        for last in [None, Some(last())] {
            for block_len in [1, 900, usize::MAX] {
                let bytes = encode_shard_file(&header(1, 3), last.as_ref(), &entries, block_len);
                let (summary, counts, loaded) =
                    load_both_ways(&path, &bytes, 1, 3, SHARD_LAYOUT, Expiry::Keep).unwrap();
                assert_eq!(summary.last_included, last);
                assert_eq!(summary.records as usize, entries.len());
                assert_eq!((counts.keys as usize, counts.expired), (entries.len(), 0));
                assert_eq!(loaded, entries);
            }
        }
    }

    #[test]
    fn the_time_given_decides_which_keys_are_loaded() {
        let dir = TempDir::new("load-expiry");
        let path = dir.0.join("shard.scdb");
        // Deadlines from NOW + 1 on, every third key.
        let entries = of_shard(&entries(300), 0, 2);
        let bytes = encode_shard_file(&header(0, 2), Some(&last()), &entries, 900);
        let timed = entries.iter().filter(|entry| entry.2.is_some()).count();
        assert!(timed > 10);

        // A replica keeps every key, the ones whose deadline is long past
        // included: no time is asked for and none is read.
        let (_, counts, loaded) =
            load_both_ways(&path, &bytes, 0, 2, SHARD_LAYOUT, Expiry::Keep).unwrap();
        assert_eq!((counts.keys as usize, counts.expired), (entries.len(), 0));
        assert_eq!(loaded, entries);

        for now_ms in [0, NOW, NOW + 1, NOW + 100, NOW + 101, u64::MAX] {
            let (_, counts, loaded) =
                load_both_ways(&path, &bytes, 0, 2, SHARD_LAYOUT, Expiry::DropAt(now_ms)).unwrap();
            // A key is live at its deadline and expired after it.
            let live: Vec<Entry> = entries
                .iter()
                .filter(|entry| entry.2.is_none_or(|deadline| deadline >= now_ms))
                .cloned()
                .collect();
            assert_eq!(loaded, live, "at {now_ms}");
            assert_eq!(counts.keys as usize, live.len());
            assert_eq!((counts.keys + counts.expired) as usize, entries.len());
        }
        let (_, counts, _) =
            load_both_ways(&path, &bytes, 0, 2, SHARD_LAYOUT, Expiry::DropAt(u64::MAX)).unwrap();
        assert_eq!(counts.expired as usize, timed);
        let (_, counts, _) =
            load_both_ways(&path, &bytes, 0, 2, SHARD_LAYOUT, Expiry::DropAt(NOW)).unwrap();
        assert_eq!(counts.expired, 0);
    }

    #[test]
    fn a_loader_takes_the_file_of_its_own_shard_only() {
        let dir = TempDir::new("load-own");
        let path = dir.0.join("shard.scdb");
        let entries = of_shard(&entries(100), 1, 3);
        let other = SHARD_LAYOUT ^ 1;
        for entries in [&entries[..], &[]] {
            let bytes = encode_shard_file(&header(1, 3), Some(&last()), entries, 400);
            let load = |shard, shards, seed| {
                load_both_ways(&path, &bytes, shard, shards, seed, Expiry::Keep)
                    .map(|(_, _, loaded)| loaded)
            };
            assert_eq!(load(1, 3, SHARD_LAYOUT).unwrap(), entries);
            for (shard, shards, seed) in [
                (0, 3, SHARD_LAYOUT),
                (2, 3, SHARD_LAYOUT),
                (1, 2, SHARD_LAYOUT),
                (1, 4, SHARD_LAYOUT),
                (1, 3, other),
                (1, 3, SHARD_SEED),
            ] {
                assert_eq!(
                    load(shard, shards, seed),
                    Err(format!(
                        "the file holds shard 1 of 3 with the keys assigned by {SHARD_LAYOUT:#x}, \
                         not shard {shard} of {shards} with the keys assigned by {seed:#x}"
                    ))
                );
            }
        }

        // A file that says it is this shard's and holds a key of another.
        let mut mixed = entries.clone();
        let stray = of_shard(&self::entries(100), 2, 3).swap_remove(0);
        mixed.insert(5, stray);
        let bytes = encode_shard_file(&header(1, 3), Some(&last()), &mixed, 400);
        let problem = load_both_ways(&path, &bytes, 1, 3, SHARD_LAYOUT, Expiry::Keep).unwrap_err();
        assert!(
            problem.ends_with("a key of shard 2 is in the file of shard 1"),
            "{problem}"
        );
        // Reading it does not judge where keys belong.
        assert_eq!(read_both_ways(&path, &bytes).unwrap().1, mixed);
    }

    #[test]
    fn a_loader_that_failed_stays_failed() {
        let bytes = encode_shard_file(&header(1, 3), Some(&last()), &[], 400);
        let mut loader = ShardLoader::new(bytes.len() as u64, 0, 3, SHARD_LAYOUT, Expiry::Keep);
        loader.feed(&bytes);
        let problem = loader.step(10, |_, _, _| {}).unwrap_err();
        assert!(
            problem.starts_with("the file holds shard 1 of 3"),
            "{problem}"
        );
        assert_eq!(loader.step(10, |_, _, _| {}), Err(problem.clone()));
        assert_eq!(loader.cut_short(), problem);
    }

    /// The file of a shard alone in its server, version 2 with `last`: what
    /// a store of 50 strings and one hash of `fields` fields writes.
    fn file_with_a_hash(fields: usize, last: Option<&LastIncluded>) -> Vec<u8> {
        use shardcoredb_storage::{CollectionStore, Engine, SetOptions, ShardStore};
        let mut engine = Engine::new();
        for i in 0..50 {
            let key = format!("string:{i}");
            engine
                .set(key.as_bytes(), b"value", SetOptions::new(), NOW)
                .unwrap();
        }
        for i in 0..fields {
            let field = format!("field:{i}");
            let pair = (field.as_bytes(), &b"some value"[..]);
            engine.hash_set(b"the hash", &[pair], false, NOW).unwrap();
        }
        let mut out = Vec::new();
        match last {
            Some(last) => header(0, 1).encode_replicated(&mut out, last),
            None => header(0, 1).encode(&mut out),
        }
        let block = out.len();
        begin_block(&mut out);
        let mut records = Vec::new();
        engine.snapshot_begin(NOW);
        while engine.snapshot_step(100) != shardcoredb_storage::SnapshotProgress::Complete {}
        engine.snapshot_swap_buffer(&mut records);
        out.extend_from_slice(&records);
        assert!(seal_block(&mut out, block, 0));
        end_marker(
            &mut out,
            header(0, 1).generation,
            1,
            engine.snapshot_records(),
        );
        out
    }

    /// The readers of a replicated shard take strings alone. They refuse a
    /// file that holds a collection, of any size, and say why.
    #[test]
    fn a_reader_of_strings_refuses_a_collection_by_name() {
        let dir = TempDir::new("strings-only");
        let path = shard_path(&dir.0, 0);
        for fields in [1, 5, 2_000] {
            for last in [None, Some(last())] {
                let bytes = file_with_a_hash(fields, last.as_ref());
                fs::write(&path, &bytes).unwrap();
                let problem = read_shard_file(&path, |_, _| Ok(()))
                    .unwrap_err()
                    .to_string();
                assert!(problem.contains("--peers does not store"), "{problem}");
                for (chunk, budget) in [(1, 1), (100, 7), (usize::MAX, usize::MAX)] {
                    let problem =
                        load_in_steps(&bytes, 0, 1, SHARD_LAYOUT, Expiry::Keep, chunk, budget)
                            .unwrap_err();
                    assert!(problem.contains("--peers does not store"), "{problem}");
                    assert!(problem.contains("holds a hash"), "{problem}");
                }
                // The file itself is sound.
                let mut keys = 0;
                let summary = read_shard_entries(&path, |_, entry| {
                    keys += u64::from(!entry.is_part());
                    Ok(())
                })
                .unwrap();
                assert_eq!(keys, 51);
                assert_eq!(summary.records > keys, fields == 2_000);
            }
        }
    }

    /// Snapshots written before collections existed, by a server of that
    /// time and, for a replicated shard, by its library. See the file
    /// `README.md` next to them, which says what they hold.
    #[test]
    fn files_from_before_collections_are_read_as_they_were() {
        let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
        let mut expected = BTreeMap::new();
        for i in 0..200u64 {
            let value = i.to_string().repeat(i as usize % 40);
            let deadline = (i % 5 == 0).then_some(4_102_444_800_000 + i);
            expected.insert(
                format!("key:{i}").into_bytes(),
                (value.into_bytes(), deadline),
            );
        }
        expected.insert(b"large".to_vec(), (vec![b'x'; 20_000], None));
        expected.insert(vec![b'k'; 300], (b"long key".to_vec(), None));
        expected.insert(b"\0\r\n\xff".to_vec(), (b"\xff\0\r\n".to_vec(), None));

        // With the threads it was written by, fewer and more.
        for shards in [1, 2, 3] {
            let image = load(&fixtures.join("strings-v1"), shards, 2_000_000_000_000).unwrap();
            assert_eq!(image, expected);
        }
        let bytes = fs::read(fixtures.join("strings-v2.shard")).unwrap();
        for (chunk, budget) in [(1, 1), (1_000, 7), (usize::MAX, usize::MAX)] {
            let (summary, loaded, read) =
                load_in_steps(&bytes, 0, 1, SHARD_LAYOUT, Expiry::Keep, chunk, budget).unwrap();
            assert_eq!(summary.last_included, Some(last()));
            assert_eq!((loaded.keys, loaded.expired), (expected.len() as u64, 0));
            assert_eq!(image(&read), expected);
        }
    }

    #[test]
    fn a_manifest_does_not_name_version_2_files() {
        let dir = TempDir::new("v2-manifest");
        let entries = entries(50);
        write(&dir.0, &entries, 1, 1_000);
        assert_eq!(load(&dir.0, 1, NOW).unwrap(), image(&entries));

        let path = shard_path(&dir.0, 0);
        let bytes = encode_shard_file(&header(0, 1), Some(&last()), &entries, 1_000);
        fs::write(&path, &bytes).unwrap();
        // With the length the manifest knows, the file is damaged; with a
        // manifest that knows the new length, it is the wrong kind of file.
        let error = load(&dir.0, 1, NOW).unwrap_err().to_string();
        assert!(error.contains("the manifest says"), "{error}");
        let manifest = Manifest {
            generation: 7,
            seed: SHARD_LAYOUT,
            started_ms: NOW,
            files: vec![ShardFile {
                len: bytes.len() as u64,
                records: 50,
            }],
        };
        fs::write(dir.0.join(MANIFEST_NAME), manifest.encode()).unwrap();
        for shards in [1, 2] {
            let error = load(&dir.0, shards, NOW).unwrap_err();
            assert_eq!(error.path(), path);
            assert!(
                error.to_string().ends_with(
                    "the file is the snapshot of a replicated shard (format version 2), which \
                     a manifest does not name"
                ),
                "{error}"
            );
        }
    }

    #[test]
    fn the_version_of_a_replicated_shard_is_the_one_its_files_carry() {
        let bytes = encode_shard_file(&header(0, 1), Some(&detailed()), &[], 64);
        assert_eq!(u32_at(&bytes, 8), REPLICATED_FORMAT_VERSION);
        let bytes = encode_shard_file(&header(0, 1), Some(&last()), &[], 64);
        assert_eq!(u32_at(&bytes, 8), REPLICATED_IDS_FORMAT_VERSION);
        let bytes = encode_shard_file(&header(0, 1), None, &[], 64);
        assert_eq!(u32_at(&bytes, 8), FORMAT_VERSION);
        assert_eq!(
            (
                FORMAT_VERSION,
                REPLICATED_IDS_FORMAT_VERSION,
                REPLICATED_FORMAT_VERSION
            ),
            (1, 2, 3)
        );
    }

    // Version 3.

    /// The members of [`last`] with all a file of version 3 says of them.
    fn detailed() -> LastIncluded {
        LastIncluded {
            details: Some(MemberDetails {
                epoch: 9,
                highest_id: 8,
                addresses: vec![
                    (1, "10.0.0.1:7000".to_owned()),
                    (2, "[::1]:7100".to_owned()),
                    (5, "node-five.example:7200".to_owned()),
                    (7, String::new()),
                ],
            }),
            ..last()
        }
    }

    #[test]
    fn the_members_of_a_version_3_file_round_trip() {
        let dir = TempDir::new("v3-members");
        let path = dir.0.join("shard.scdb");
        let entries = small_entries(7);
        let long = "a".repeat(MAX_ADDRESS_LEN);
        let many: Vec<u64> = (1..=MAX_MEMBERS as u64).collect();
        let full = LastIncluded {
            voters: many.clone(),
            learners: Vec::new(),
            details: Some(MemberDetails {
                epoch: u64::MAX,
                highest_id: u64::MAX,
                addresses: many.iter().map(|id| (*id, long.clone())).collect(),
            }),
            ..last()
        };
        let one = LastIncluded {
            voters: vec![3],
            learners: Vec::new(),
            details: Some(MemberDetails {
                epoch: 0,
                highest_id: 3,
                addresses: vec![(3, "localhost:1".to_owned())],
            }),
            ..last()
        };
        for last in [detailed(), full, one] {
            let bytes = encode_shard_file(&header(0, 1), Some(&last), &entries, 100);
            let (summary, records) = read_both_ways(&path, &bytes).unwrap();
            assert_eq!(summary.last_included, Some(last));
            assert_eq!(records, entries);
        }
        // The records behind the membership are those of a version 2 file.
        let old = encode_shard_file(&header(0, 1), Some(&last()), &entries, 100);
        let new = encode_shard_file(&header(0, 1), Some(&detailed()), &entries, 100);
        let behind = |file: &[u8]| {
            let at = REPLICATED_HEADER_LEN;
            file[at + BLOCK_HEADER_LEN + u32_at(file, at + 4) as usize..].to_vec()
        };
        assert_eq!(behind(&old), behind(&new));
    }

    /// The payload of the membership of [`detailed`], as the writer
    /// builds it.
    fn details_payload() -> Vec<u8> {
        let file = encode_shard_file(&header(0, 1), Some(&detailed()), &[], 64);
        let at = REPLICATED_HEADER_LEN;
        file[at + BLOCK_HEADER_LEN..at + BLOCK_HEADER_LEN + u32_at(&file, at + 4) as usize].to_vec()
    }

    #[test]
    fn a_version_3_membership_that_makes_no_sense_is_refused() {
        let dir = TempDir::new("v3-membership");
        let path = dir.0.join("shard.scdb");
        let file = encode_shard_file(&header(0, 1), Some(&detailed()), &small_entries(5), 64);
        let payload = details_payload();
        assert_eq!(with_membership(&file, &payload), file);
        let set = |at: usize, bytes: &[u8]| {
            let mut payload = payload.clone();
            payload[at..at + bytes.len()].copy_from_slice(bytes);
            payload
        };
        // The first member begins at 32: id, role, length, address.
        let cases: [(Vec<u8>, &str); 11] = [
            (
                set(20, &2u32.to_le_bytes()),
                "the membership names 2 voters on their way out and 0 learners to be: the \
                 snapshot was taken in the middle of a change of the members in two steps, \
                 which this server does not know",
            ),
            (
                set(24, &1u32.to_le_bytes()),
                "the membership names 0 voters on their way out and 1 learners to be: the \
                 snapshot was taken in the middle of a change of the members in two steps, \
                 which this server does not know",
            ),
            (
                set(28, &1u32.to_le_bytes()),
                "a reserved field of the membership is not zero",
            ),
            (
                set(16, &5u32.to_le_bytes()),
                "the membership counts 5 members, which its 121 bytes do not hold",
            ),
            (
                set(16, &3u32.to_le_bytes()),
                "the membership counts 3 members, which its 121 bytes do not hold",
            ),
            (
                payload[..31].to_vec(),
                "the membership is 31 bytes long, shorter than its fixed part",
            ),
            (
                set(40, &[2]),
                "node 1 has the role 2 in the membership, which is neither that of a voter \
                 nor that of a learner",
            ),
            (
                set(32, &6u64.to_le_bytes()),
                "the voters of the membership are not in ascending order",
            ),
            (
                set(32, &0u64.to_le_bytes()),
                "the voters of the membership include node 0",
            ),
            (
                set(8, &6u64.to_le_bytes()),
                "the membership names node 7, above its highest node id 6",
            ),
            (
                set(43, &[0xff]),
                "the address of node 1 in the membership is not text",
            ),
        ];
        for (payload, expected) in cases {
            let damaged = with_membership(&file, &payload);
            assert_eq!(
                read_both_ways(&path, &damaged),
                Err(expected.to_owned()),
                "{payload:?}"
            );
        }
        // No voter: every member a learner.
        let mut learners = payload.clone();
        let mut at = DETAILS_FIXED_LEN;
        for _ in 0..4 {
            learners[at + 8] = 1;
            at += MEMBER_FIXED_LEN
                + usize::from(u16::from_le_bytes([learners[at + 9], learners[at + 10]]));
        }
        assert_eq!(
            read_both_ways(&path, &with_membership(&file, &learners)),
            Err("the membership has no voters".to_owned())
        );
        // Longer than any membership: refused before the bytes are waited
        // for.
        let longest = DETAILS_FIXED_LEN + (MEMBER_FIXED_LEN + MAX_ADDRESS_LEN) * MAX_MEMBERS;
        let damaged = with_membership(&file, &vec![0; longest + 1]);
        assert_eq!(
            read_both_ways(&path, &damaged),
            Err(format!(
                "the membership at byte 72 is {} bytes long, more than 255 nodes take",
                longest + 1
            ))
        );
        // The membership of one version behind the header of the other.
        let old = encode_shard_file(&header(0, 1), Some(&last()), &small_entries(5), 64);
        let at = REPLICATED_HEADER_LEN;
        let mut mixed = file[..at].to_vec();
        mixed.extend_from_slice(&old[at..]);
        assert_eq!(
            read_both_ways(&path, &mixed),
            Err("checksum mismatch in the membership at byte 72: the file is corrupt".into())
        );
    }

    #[test]
    fn details_that_do_not_fit_the_members_are_not_written() {
        let with = |change: &dyn Fn(&mut LastIncluded)| {
            let mut last = detailed();
            change(&mut last);
            last.check_members().unwrap_err()
        };
        fn details(last: &mut LastIncluded) -> &mut MemberDetails {
            last.details.as_mut().unwrap()
        }
        assert_eq!(
            with(&|last| details(last).addresses.truncate(3)),
            "the addresses of the membership are not those of its voters and learners, in \
             ascending order of the node ids"
        );
        assert_eq!(
            with(&|last| details(last).addresses.swap(0, 1)),
            "the addresses of the membership are not those of its voters and learners, in \
             ascending order of the node ids"
        );
        assert_eq!(
            with(&|last| details(last).addresses[2].1 = "b".repeat(256)),
            "the address of node 5 in the membership is 256 bytes long, more than 255"
        );
        assert_eq!(
            with(&|last| details(last).highest_id = 6),
            "the membership names node 7, above its highest node id 6"
        );
        assert_eq!(detailed().check_members(), Ok(()));
        assert_eq!(detailed().format_version(), 3);
        assert_eq!(last().format_version(), 2);
    }
}
