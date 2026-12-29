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
//! header, 56 bytes
//!    0   8  magic "SCDBSNAP"
//!    8   4  format version (1)
//!   12   4  number of this shard
//!   16   4  number of shards
//!   20   4  reserved, zero
//!   24   8  seed of the hash that assigns keys to shards
//!   32   8  generation
//!   40   8  the moment the snapshot of this shard shows, Unix time in ms
//!   48   8  checksum of bytes 0..48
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
//! This module does blocking file I/O and is meant for startup, tools and
//! tests. The running server writes the same bytes through io_uring.

use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use shardcoredb_storage::snapshot::{Record, encode_record, records};
use xxhash_rust::xxh3::{xxh3_64, xxh3_64_with_seed};

use crate::dispatch::shard_of;

/// The version of the file format this code writes and reads.
pub const FORMAT_VERSION: u32 = 1;

/// Name of the manifest in the snapshot directory.
pub const MANIFEST_NAME: &str = "snapshot.manifest";

/// Suffix of a file that is still being written.
pub const TMP_SUFFIX: &str = ".tmp";

const FILE_MAGIC: &[u8; 8] = b"SCDBSNAP";
const MANIFEST_MAGIC: &[u8; 8] = b"SCDBMANI";
const BLOCK_TAG: &[u8; 4] = b"BLCK";
const END_TAG: &[u8; 4] = b"END.";

/// Length of the header of a shard file.
pub const FILE_HEADER_LEN: usize = 56;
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

/// What the header of a shard file says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardHeader {
    pub shard: u32,
    pub shards: u32,
    pub seed: u64,
    pub generation: u64,
    /// The moment the snapshot of this shard shows, Unix time in
    /// milliseconds.
    pub started_ms: u64,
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

    fn decode(bytes: &[u8; FILE_HEADER_LEN]) -> Result<Self, String> {
        if &bytes[..8] != FILE_MAGIC {
            return Err("not a snapshot file (wrong magic number)".to_owned());
        }
        check_version(u32_at(bytes, 8))?;
        if xxh3_64(&bytes[..48]) != u64_at(bytes, 48) {
            return Err("checksum mismatch in the file header".to_owned());
        }
        Ok(Self {
            shard: u32_at(bytes, 12),
            shards: u32_at(bytes, 16),
            seed: u64_at(bytes, 24),
            generation: u64_at(bytes, 32),
            started_ms: u64_at(bytes, 40),
        })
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

/// Reads and verifies one shard file, passing every record to `visit`.
/// Returns the header and the number of records.
///
/// `visit` has seen the records of the blocks before a damaged one by the
/// time the damage is found, so the caller must throw away what it has built
/// when this returns an error.
pub fn read_shard_file(
    path: &Path,
    mut visit: impl FnMut(&ShardHeader, Record<'_>) -> Result<(), String>,
) -> Result<(ShardHeader, u64), SnapshotError> {
    let fail = |problem: String| SnapshotError::new(path, problem);
    let io_fail = |error: io::Error| SnapshotError::io(path, "read the file", &error);
    let truncated = |at: u64| {
        SnapshotError::new(
            path,
            format!(
                "truncated: the file ends at byte {at} without an end marker \
                 (the snapshot was not written completely)"
            ),
        )
    };

    let mut file = File::open(path).map_err(|error| SnapshotError::io(path, "open", &error))?;
    let file_len = file.metadata().map_err(io_fail)?.len();

    let mut header = [0u8; FILE_HEADER_LEN];
    let read = read_up_to(&mut file, &mut header).map_err(io_fail)?;
    if read < 12 || &header[..8] != FILE_MAGIC {
        return Err(fail("not a snapshot file (wrong magic number)".to_owned()));
    }
    check_version(u32_at(&header, 8)).map_err(fail)?;
    if read < FILE_HEADER_LEN {
        return Err(truncated(read as u64));
    }
    let header = ShardHeader::decode(&header).map_err(fail)?;

    let mut at = FILE_HEADER_LEN as u64;
    let mut blocks = 0u64;
    let mut count = 0u64;
    let mut payload = Vec::new();
    loop {
        let mut head = [0u8; BLOCK_HEADER_LEN];
        let read = read_up_to(&mut file, &mut head).map_err(io_fail)?;
        if read < BLOCK_HEADER_LEN {
            return Err(truncated(at + read as u64));
        }
        if &head[..4] == END_TAG {
            let mut rest = [0u8; END_MARKER_LEN - BLOCK_HEADER_LEN];
            let read = read_up_to(&mut file, &mut rest).map_err(io_fail)?;
            if read < rest.len() {
                return Err(truncated(at + (BLOCK_HEADER_LEN + read) as u64));
            }
            let mut marker = [0u8; END_MARKER_LEN];
            marker[..BLOCK_HEADER_LEN].copy_from_slice(&head);
            marker[BLOCK_HEADER_LEN..].copy_from_slice(&rest);
            if xxh3_64_with_seed(&marker[..24], header.generation) != u64_at(&marker, 24) {
                return Err(fail(format!(
                    "checksum mismatch in the end marker at byte {at}"
                )));
            }
            let (end_blocks, end_records) = (u64_at(&marker, 8), u64_at(&marker, 16));
            if (end_blocks, end_records) != (blocks, count) {
                return Err(fail(format!(
                    "the end marker counts {end_blocks} blocks and {end_records} records, \
                     the file has {blocks} and {count}"
                )));
            }
            at += END_MARKER_LEN as u64;
            if at != file_len {
                return Err(fail(format!(
                    "{} bytes of unexpected data after the end marker",
                    file_len.saturating_sub(at)
                )));
            }
            return Ok((header, count));
        }
        if &head[..4] != BLOCK_TAG {
            return Err(fail(format!(
                "corrupt: no block starts at byte {at} (unknown tag)"
            )));
        }
        let len = u64::from(u32_at(&head, 4));
        // Checked before the allocation: a damaged length must not make the
        // reader ask for gigabytes.
        if at + BLOCK_HEADER_LEN as u64 + len > file_len {
            return Err(truncated(file_len));
        }
        payload.resize(len as usize, 0);
        file.read_exact(&mut payload).map_err(io_fail)?;
        if xxh3_64_with_seed(&payload, blocks) != u64_at(&head, 8) {
            return Err(fail(format!(
                "checksum mismatch in block {blocks} at byte {at}: the file is corrupt"
            )));
        }
        for record in records(&payload) {
            let record =
                record.map_err(|error| fail(format!("block {blocks} at byte {at}: {error}")))?;
            visit(&header, record)
                .map_err(|problem| fail(format!("block {blocks} at byte {at}: {problem}")))?;
            count += 1;
        }
        at += BLOCK_HEADER_LEN as u64 + len;
        blocks += 1;
    }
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
/// shards from the snapshot described by `manifest`, and passes each to
/// `insert` as key, value and deadline.
///
/// `seed` is the seed of the running server's shard hash. Keys with a
/// deadline before `now_ms` are skipped. See the module documentation for
/// what happens when the snapshot was taken with another number of shards.
pub fn load_shard(
    dir: &Path,
    manifest: &Manifest,
    shard: usize,
    shards: usize,
    seed: u64,
    now_ms: u64,
    mut insert: impl FnMut(&[u8], &[u8], Option<u64>),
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
        let (header, count) = read_shard_file(&path, |header, record| {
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
            let owner = shard_of(record.key, shards);
            if owner != shard {
                if same_layout {
                    return Err(format!(
                        "a key of shard {owner} is in the file of shard {shard}"
                    ));
                }
                return Ok(());
            }
            if record.deadline_ms.is_some_and(|deadline| now_ms > deadline) {
                loaded.expired += 1;
            } else {
                insert(record.key, record.value, record.deadline_ms);
                loaded.keys += 1;
            }
            Ok(())
        })?;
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
        let mut out = Vec::new();
        ShardHeader {
            shard: shard as u32,
            shards: shards.len() as u32,
            seed,
            generation,
            started_ms,
        }
        .encode(&mut out);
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
        end_marker(&mut out, generation, blocks, entries.len() as u64);
        manifest.files.push(ShardFile {
            len: out.len() as u64,
            records: entries.len() as u64,
        });
        write_atomically(dir, &shard_file_name(generation, shard), &out)?;
    }
    write_atomically(dir, MANIFEST_NAME, &manifest.encode())?;
    Ok(manifest)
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
                |key, value, deadline| {
                    assert_eq!(shard_of(key, shards), shard);
                    let previous = image.insert(key.to_vec(), (value.to_vec(), deadline));
                    assert!(previous.is_none(), "a key was loaded twice");
                },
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
                |k, v, d| {
                    live.insert(k.to_vec(), (v.to_vec(), d));
                },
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
        let expected = "unsupported format version 2 (this server reads version 1)";

        // In a shard file. The header checksum is recomputed, so that the
        // version is the only thing wrong with the file.
        let path = shard_path(&dir.0, 0);
        let good = fs::read(&path).unwrap();
        let mut bytes = good.clone();
        bytes[8..12].copy_from_slice(&2u32.to_le_bytes());
        let checksum = xxh3_64(&bytes[..48]);
        bytes[48..56].copy_from_slice(&checksum.to_le_bytes());
        fs::write(&path, &bytes).unwrap();
        assert_load_fails(&dir.0, &path, expected);
        fs::write(&path, &good).unwrap();

        // In the manifest.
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
}
