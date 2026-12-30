//! The snapshot files of a shard that snapshots on its own.
//!
//! A server that stands alone snapshots all its shards together and commits
//! them with one manifest (see [`snapshot`](crate::snapshot)). A shard whose
//! writes go through a replicated log snapshots when its own log calls for
//! it, independently of the other shards of its node. Its files are complete
//! on their own:
//!
//! ```text
//! <data directory>/shard-<shard>/snap-<index, 16 hex digits>-<term>.scdb
//! ```
//!
//! Each is a shard file of version 3
//! ([`REPLICATED_FORMAT_VERSION`](crate::snapshot::REPLICATED_FORMAT_VERSION)),
//! or of version 2 if it was written before the members of a group could
//! change, named after the last log entry whose effect it contains. It is written
//! under a temporary name (the final name plus `.tmp`), synced, renamed, and
//! the directory is synced: from then on the snapshot is durable, the log up
//! to that entry is no longer needed, and the older snapshot files of the
//! shard are removed. There is no manifest. The newest file that is intact
//! is the snapshot of the shard.
//!
//! This module has what does not depend on how the files are written: the
//! names, the [`Mark`] a snapshot stands for, the choice among the files at
//! start ([`recover`], [`recover_engine`]) and the limit on how many shards
//! of a node write a snapshot at the same time ([`SnapshotSlots`]). The
//! running server writes the files through io_uring (`persist`, Linux only).
//!
//! # Starting
//!
//! [`recover`] loads the newest snapshot file of the shard that is intact,
//! and says which. A file that is damaged in any way (cut short, a checksum
//! that does not match, the file of another shard, a name that does not
//! agree with its contents) is passed over for the next older one, and the
//! result names every file passed over: an older snapshot is only of use if
//! the shard's log still reaches back to it, which the caller knows and this
//! module does not. If files exist and none can be used, that is an error
//! that names them. A shard without any snapshot file starts empty.
//!
//! No key is left out because of what a clock says
//! ([`Expiry::Keep`](crate::snapshot::Expiry::Keep)): the snapshot holds the
//! keys that had not expired at the time up to which the log had been
//! applied, that time is part of the [`Mark`], and what expires afterwards
//! is decided by the entries applied afterwards.
//!
//! Temporary files, which a snapshot that was not completed leaves behind,
//! are removed. Finished files are never removed here, not even damaged
//! ones: they are listed in the result, and whoever writes the next
//! snapshot removes them once that one is durable.

use std::fs::{self, File};
use std::io::{self, Read};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use shardcoredb_storage::{Engine, SetCondition, SetExpiry, SetOptions};

use crate::snapshot::{
    Expiry, LastIncluded, Loaded, REPLICATED_FORMAT_VERSION, REPLICATED_IDS_FORMAT_VERSION,
    ShardLoader, SnapshotError, Step, TMP_SUFFIX,
};

/// How many shards of a node write a snapshot at the same time at most, so
/// that the disk is not asked for the files of every thread together.
pub const SHARD_SNAPSHOTS_AT_ONCE: usize = 2;

/// What a snapshot of a replicated shard stands for: the state of the shard
/// after the entry `last` names, and the time up to which the log had been
/// applied then.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mark {
    /// The last entry whose effect the snapshot contains, and the members
    /// of the shard's group at that entry.
    pub last: LastIncluded,
    /// The time the log had been applied up to, Unix time in milliseconds:
    /// the time the last applied entry carries. Keys whose deadline lies
    /// before it are not in the snapshot.
    pub applied_ms: u64,
}

/// Name of the directory of `shard` in the data directory.
pub fn shard_dir_name(shard: usize) -> String {
    format!("shard-{shard}")
}

/// Name of the snapshot file that includes the log up to the entry with
/// this index and term.
pub fn file_name(index: u64, term: u64) -> String {
    format!("snap-{index:016x}-{term}.scdb")
}

/// The index and the term in the name of a snapshot file of a shard,
/// finished or temporary; `None` for any other file. Only names that
/// [`file_name`] produces are recognised.
pub fn position_of(file_name: &str) -> Option<(u64, u64)> {
    let name = file_name.strip_suffix(TMP_SUFFIX).unwrap_or(file_name);
    let (index, term) = name
        .strip_prefix("snap-")?
        .strip_suffix(".scdb")?
        .split_once('-')?;
    let hex = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
    if index.len() != 16 || !index.bytes().all(hex) {
        return None;
    }
    // One name per term: no sign, no leading zeros.
    if term.is_empty() || !term.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if term.len() > 1 && term.starts_with('0') {
        return None;
    }
    Some((u64::from_str_radix(index, 16).ok()?, term.parse().ok()?))
}

/// The snapshot a shard was loaded from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Restored {
    /// The name of the file in the shard's directory.
    pub name: String,
    /// What the snapshot stands for.
    pub mark: Mark,
    /// The number of keys loaded. None is ever left out as expired.
    pub loaded: Loaded,
}

/// What [`recover`] found in the directory of a shard.
#[derive(Debug)]
pub struct Recovered<S> {
    /// The store, holding the keys of `snapshot`; as it was made if there
    /// is no snapshot.
    pub store: S,
    /// The snapshot that was loaded; `None` if the shard has no snapshot
    /// file at all.
    pub snapshot: Option<Restored>,
    /// The snapshot files newer than the one loaded that could not be used,
    /// newest first, each with what is wrong with it. If this is not empty,
    /// the shard starts from an older state than the newest it had written:
    /// the caller must have the log from `snapshot` on, or refuse to start.
    pub passed_over: Vec<SnapshotError>,
    /// The names of all finished snapshot files of the shard in the
    /// directory, newest first: the one loaded, those passed over and older
    /// ones. All but the one loaded are of no further use.
    pub files: Vec<String>,
}

/// How many records the loader passes on between two reads of the file.
const LOAD_RECORDS: usize = 4096;

/// How much of a file is read at a time, unless one block needs more.
const READ_LEN: usize = 256 * 1024;

/// Loads the snapshot of shard `shard` of a node with `shards` shards, whose
/// keys are assigned as `seed` identifies, from the shard's directory `dir`:
/// the newest file that is intact. See *Starting* in the module
/// documentation.
///
/// `new` makes an empty store and `insert` puts one key into it: key, value
/// and deadline, with the [`Mark`] of the file being loaded, which is known
/// before its first key. A store that was filled from a file that turned
/// out to be damaged is dropped, and the next file is loaded into a new one.
///
/// A directory that does not exist holds no snapshot.
///
/// # Errors
///
/// If the directory cannot be read or a temporary file cannot be removed,
/// and if there are snapshot files but none can be used. The latter error is
/// about the newest file and names the others as well.
pub fn recover<S>(
    dir: &Path,
    shard: usize,
    shards: usize,
    seed: u64,
    mut new: impl FnMut() -> S,
    mut insert: impl FnMut(&mut S, &Mark, &[u8], &[u8], Option<u64>),
) -> Result<Recovered<S>, SnapshotError> {
    let mut found = Vec::new();
    match fs::read_dir(dir) {
        Ok(entries) => {
            let dir_error =
                |error: io::Error| SnapshotError::new(dir, format!("cannot read: {error}"));
            for entry in entries {
                let entry = entry.map_err(dir_error)?;
                let name = entry.file_name();
                let Some(name) = name.to_str() else {
                    continue;
                };
                let Some(position) = position_of(name) else {
                    continue;
                };
                if name.ends_with(TMP_SUFFIX) {
                    let path = entry.path();
                    fs::remove_file(&path).map_err(|error| {
                        SnapshotError::new(&path, format!("cannot remove: {error}"))
                    })?;
                } else {
                    found.push((position, name.to_owned()));
                }
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(SnapshotError::new(dir, format!("cannot read: {error}"))),
    }
    // Newest first: by index, and by term where two files have the same.
    found.sort_by_key(|(position, _)| std::cmp::Reverse(*position));
    let files: Vec<String> = found.iter().map(|(_, name)| name.clone()).collect();

    let mut passed_over = Vec::new();
    for (position, name) in found {
        let path = dir.join(&name);
        let mut store = new();
        match load_file(
            &path,
            position,
            shard,
            shards,
            seed,
            &mut store,
            &mut insert,
        ) {
            Ok((mark, loaded)) => {
                return Ok(Recovered {
                    store,
                    snapshot: Some(Restored { name, mark, loaded }),
                    passed_over,
                    files,
                });
            }
            Err(problem) => passed_over.push(SnapshotError::new(&path, problem)),
        }
    }
    let mut damaged = passed_over.into_iter();
    let Some(newest) = damaged.next() else {
        return Ok(Recovered {
            store: new(),
            snapshot: None,
            passed_over: Vec::new(),
            files,
        });
    };
    let mut problem = newest.to_string();
    let path = newest.path().to_owned();
    // `to_string` leads with the path, which the error carries by itself.
    if let Some(rest) = problem.strip_prefix(&format!("{}: ", path.display())) {
        problem = rest.to_owned();
    }
    let older: Vec<String> = damaged.map(|error| error.to_string()).collect();
    if older.is_empty() {
        problem.push_str(" (the shard has no other snapshot file)");
    } else {
        problem.push_str(" (no older snapshot file of the shard can be used either: ");
        problem.push_str(&older.join("; "));
        problem.push(')');
    }
    Err(SnapshotError::new(&path, problem))
}

/// Loads one snapshot file into `store`, or says what is wrong with it.
fn load_file<S>(
    path: &Path,
    (index, term): (u64, u64),
    shard: usize,
    shards: usize,
    seed: u64,
    store: &mut S,
    insert: &mut impl FnMut(&mut S, &Mark, &[u8], &[u8], Option<u64>),
) -> Result<(Mark, Loaded), String> {
    let mut file = File::open(path).map_err(|error| format!("cannot open: {error}"))?;
    let file_len = file
        .metadata()
        .map_err(|error| format!("cannot read the file: {error}"))?
        .len();
    let mut loader = ShardLoader::new(file_len, shard, shards, seed, Expiry::Keep);
    let mut mark: Option<Mark> = None;
    let mut chunk = Vec::new();
    loop {
        let step = loader.step(LOAD_RECORDS, |key, value, deadline_ms| {
            // The loader passes on no key before the mark is known; see
            // below.
            if let Some(mark) = &mark {
                insert(store, mark, key, value, deadline_ms);
            }
        })?;
        match step {
            Step::Done => break,
            Step::Paused => {}
            Step::Starved => {
                let left = file_len - loader.offset();
                // Until the header has been read, the loader gets exactly
                // what it asks for and so cannot reach a record: the mark is
                // taken, and checked, before the first key is inserted.
                let len = if mark.is_some() {
                    loader.wanted().max(READ_LEN)
                } else {
                    loader.wanted()
                };
                chunk.resize(len.min(usize::try_from(left).unwrap_or(usize::MAX)), 0);
                let read = read_up_to(&mut file, &mut chunk)
                    .map_err(|error| format!("cannot read the file: {error}"))?;
                if read == 0 {
                    // Shorter than it was when its length was taken.
                    return Err(loader.cut_short());
                }
                loader.feed(&chunk[..read]);
            }
        }
        if mark.is_none()
            && let Some(header) = loader.header()
        {
            let Some(last) = loader.last_included() else {
                return Err(format!(
                    "the file is not the snapshot of a replicated shard (it says nothing about \
                     a log; this server reads the format versions \
                     {REPLICATED_IDS_FORMAT_VERSION} and {REPLICATED_FORMAT_VERSION} here)"
                ));
            };
            if (last.index, last.term) != (index, term) {
                return Err(format!(
                    "the file is named for the log entry {index} of term {term} but includes \
                     the log up to entry {} of term {}",
                    last.index, last.term
                ));
            }
            mark = Some(Mark {
                last: last.clone(),
                applied_ms: header.started_ms,
            });
        }
    }
    let mark = mark.expect("a file read to its end has a header");
    Ok((mark, loader.loaded()))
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

/// [`recover`] into a storage engine made by `new`: every key of the
/// snapshot is stored with the deadline it has, at the applied time of the
/// snapshot.
///
/// # Errors
///
/// As [`recover`]. A memory limit of the engine keeps no key out. A
/// snapshot that the engine gets no memory for at all is not passed over
/// for an older one, since the file is not what is wrong: that is an error.
pub fn recover_engine(
    dir: &Path,
    shard: usize,
    shards: usize,
    seed: u64,
    new: impl FnMut() -> Engine,
) -> Result<Recovered<Engine>, SnapshotError> {
    let mut refused = None;
    let recovered = recover(
        dir,
        shard,
        shards,
        seed,
        new,
        |engine: &mut Engine, mark, key, value, deadline_ms| {
            let options = SetOptions {
                condition: SetCondition::Always,
                expiry: deadline_ms.map_or(SetExpiry::Never, SetExpiry::At),
            };
            // The loader has checked the lengths: what is left to go wrong
            // is that there is no memory for the key. A memory limit does
            // not keep a key out: what the log of the shard said is stored,
            // and so is a snapshot of it.
            let stored = engine.apply_set(key, value, options, mark.applied_ms, |_| {});
            if let Err(error) = stored {
                refused.get_or_insert((mark.last.index, mark.last.term, error));
            }
        },
    )?;
    // A snapshot that is served in part is worse than none. Only the file
    // that was loaded in the end counts: a damaged one may have asked for
    // any amount of memory.
    if let (Some((index, term, error)), Some(snapshot)) = (refused, &recovered.snapshot)
        && (index, term) == (snapshot.mark.last.index, snapshot.mark.last.term)
    {
        return Err(SnapshotError::new(
            &dir.join(&snapshot.name),
            format!("cannot load shard {shard}: {error}"),
        ));
    }
    Ok(recovered)
}

/// The count of the shards of a node that are writing a snapshot, shared by
/// its threads, and the limit it is held to.
///
/// A shard takes a slot before it starts a snapshot and gives it back when
/// the file is durable or has failed. A shard that gets none does not wait:
/// it asks again later.
#[derive(Debug, Clone)]
pub struct SnapshotSlots(Arc<Slots>);

#[derive(Debug)]
struct Slots {
    taken: AtomicUsize,
    limit: usize,
}

impl SnapshotSlots {
    /// Slots for `limit` snapshots at a time; a node uses
    /// [`SHARD_SNAPSHOTS_AT_ONCE`].
    pub fn new(limit: usize) -> Self {
        Self(Arc::new(Slots {
            taken: AtomicUsize::new(0),
            limit,
        }))
    }

    /// Takes a slot if one is free. It is given back when the value
    /// returned is dropped.
    pub fn try_take(&self) -> Option<SnapshotSlot> {
        let counter = &self.0.taken;
        let mut taken = counter.load(Ordering::Relaxed);
        loop {
            if taken >= self.0.limit {
                return None;
            }
            match counter.compare_exchange_weak(
                taken,
                taken + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(SnapshotSlot(Arc::clone(&self.0))),
                Err(now) => taken = now,
            }
        }
    }

    /// The number of slots taken right now.
    pub fn taken(&self) -> usize {
        self.0.taken.load(Ordering::Acquire)
    }
}

impl Default for SnapshotSlots {
    fn default() -> Self {
        Self::new(SHARD_SNAPSHOTS_AT_ONCE)
    }
}

/// One of the slots of a [`SnapshotSlots`], held until it is dropped.
#[derive(Debug)]
pub struct SnapshotSlot(Arc<Slots>);

impl Drop for SnapshotSlot {
    fn drop(&mut self) {
        self.0.taken.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::sync::atomic::AtomicU32;
    use std::thread;

    use shardcoredb_storage::{KeyExpiry, ShardStore};

    use super::*;
    use crate::dispatch::{SHARD_LAYOUT, shard_of};
    use crate::snapshot::{Entry, ShardHeader, encode_shard_file};

    /// A directory of its own for one test, removed when dropped.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            static NEXT: AtomicU32 = AtomicU32::new(0);
            let path = std::env::temp_dir().join(format!(
                "scdb-shardsnap-{name}-{}-{}",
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

    const SHARD: usize = 1;
    const SHARDS: usize = 3;
    /// The applied time of the snapshots here: long ago by any clock.
    const APPLIED: u64 = 1_000_000;

    type Image = BTreeMap<Vec<u8>, (Vec<u8>, Option<u64>)>;

    /// `count` keys of shard [`SHARD`], told apart by `tag`, some with a
    /// deadline. Every deadline lies behind the applied time of any mark
    /// here and far in the past of the clock of the machine.
    fn entries(tag: &str, count: usize) -> Vec<Entry> {
        (0..)
            .map(|i| format!("{tag}:{i}").into_bytes())
            .filter(|key| shard_of(key, SHARDS) == SHARD)
            .take(count)
            .enumerate()
            .map(|(i, key)| {
                let deadline = (i % 3 == 0).then_some(APPLIED + 1_000_000 + i as u64);
                (key, format!("value-{tag}-{i}").into_bytes(), deadline)
            })
            .collect()
    }

    fn image(entries: &[Entry]) -> Image {
        entries
            .iter()
            .map(|(key, value, deadline)| (key.clone(), (value.clone(), *deadline)))
            .collect()
    }

    fn mark(index: u64, term: u64) -> Mark {
        Mark {
            last: LastIncluded {
                index,
                term,
                voters: vec![1, 2, 3],
                learners: vec![9],
                details: None,
            },
            applied_ms: APPLIED + index,
        }
    }

    /// The bytes of the snapshot file of shard `shard` for `mark`.
    fn file_of(shard: usize, mark: &Mark, entries: &[Entry]) -> Vec<u8> {
        let header = ShardHeader {
            shard: shard as u32,
            shards: SHARDS as u32,
            seed: SHARD_LAYOUT,
            generation: mark.last.index,
            started_ms: mark.applied_ms,
        };
        encode_shard_file(&header, Some(&mark.last), entries, 512)
    }

    /// Writes the snapshot file for `mark` into `dir`; returns its name.
    fn write(dir: &Path, mark: &Mark, entries: &[Entry]) -> String {
        let name = file_name(mark.last.index, mark.last.term);
        fs::write(dir.join(&name), file_of(SHARD, mark, entries)).unwrap();
        name
    }

    fn load(dir: &Path) -> Result<Recovered<Image>, SnapshotError> {
        recover(
            dir,
            SHARD,
            SHARDS,
            SHARD_LAYOUT,
            Image::new,
            |image, _, key, value, deadline| {
                image.insert(key.to_vec(), (value.to_vec(), deadline));
            },
        )
    }

    fn names(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn file_names() {
        assert_eq!(file_name(0x1f, 7), "snap-000000000000001f-7.scdb");
        assert_eq!(shard_dir_name(12), "shard-12");
        for (index, term) in [(0, 0), (1, 1), (0x1f, 7), (u64::MAX, u64::MAX)] {
            let name = file_name(index, term);
            assert_eq!(position_of(&name), Some((index, term)), "{name}");
            assert_eq!(
                position_of(&format!("{name}{TMP_SUFFIX}")),
                Some((index, term))
            );
        }
        // The names sort as the indices do.
        assert!(file_name(0x0fff, 9) < file_name(0x1000, 1));
        for other in [
            "snap-1f-7.scdb",
            "snap-000000000000001F-7.scdb",
            "snap-000000000000001f-07.scdb",
            "snap-000000000000001f-.scdb",
            "snap-000000000000001f-7",
            "snap-000000000000001f-+7.scdb",
            "snap-000000000000001f-99999999999999999999.scdb",
            "snap-000000000000001f-7.scdb.bak",
            "snapshot-000000000000001f-7.scdb",
            "wal-000000000000001f.log",
            "snapshot.manifest",
        ] {
            assert_eq!(position_of(other), None, "{other}");
        }
    }

    #[test]
    fn a_shard_without_snapshot_files_starts_empty() {
        let dir = TempDir::new("empty");
        fs::write(dir.0.join("wal-0000000000000001.log"), b"log").unwrap();
        for dir in [dir.0.clone(), dir.0.join("missing")] {
            let recovered = load(&dir).unwrap();
            assert!(recovered.store.is_empty());
            assert_eq!(recovered.snapshot, None);
            assert!(recovered.passed_over.is_empty() && recovered.files.is_empty());
        }
        // What is not a snapshot file is left alone.
        assert_eq!(names(&dir.0), ["wal-0000000000000001.log"]);
    }

    #[test]
    fn the_newest_snapshot_is_loaded_with_its_mark() {
        let dir = TempDir::new("newest");
        let old = write(&dir.0, &mark(0x0fff, 9), &entries("old", 40));
        // A higher index wins over a higher term, and the names are
        // compared as numbers.
        let newest = entries("new", 60);
        let name = write(&dir.0, &mark(0x1_0000, 3), &newest);
        let older = write(&dir.0, &mark(0x1_0000, 2), &entries("older", 10));

        let recovered = load(&dir.0).unwrap();
        assert_eq!(recovered.store, image(&newest));
        assert_eq!(
            recovered.snapshot,
            Some(Restored {
                name: name.clone(),
                mark: mark(0x1_0000, 3),
                loaded: Loaded {
                    keys: 60,
                    expired: 0
                },
            })
        );
        assert!(recovered.passed_over.is_empty());
        assert_eq!(recovered.files, [name, older, old]);
        // Nothing is removed.
        assert_eq!(names(&dir.0).len(), 3);
    }

    #[test]
    fn no_key_is_left_out_whatever_the_clock_says() {
        let dir = TempDir::new("expiry");
        // Every deadline here passed decades ago by the clock of this
        // machine, and one lies even before the applied time: a snapshot
        // written by the server never holds such a key, but if a file does,
        // the loader is not the one to decide.
        let mut all = entries("k", 30);
        all[1].2 = Some(APPLIED - 5);
        write(&dir.0, &mark(5, 1), &all);
        let recovered = load(&dir.0).unwrap();
        assert_eq!(recovered.store, image(&all));
        let snapshot = recovered.snapshot.unwrap();
        assert_eq!(
            snapshot.loaded,
            Loaded {
                keys: 30,
                expired: 0
            }
        );
        assert_eq!(snapshot.mark.applied_ms, APPLIED + 5);
    }

    /// A way to damage the bytes of a file: what it is, what does it, and
    /// what the error says.
    type Damage = (&'static str, fn(&mut Vec<u8>), &'static str);

    /// Ways to damage the bytes of a file.
    fn damages() -> [Damage; 7] {
        [
            (
                "cut short",
                |bytes| bytes.truncate(bytes.len() - 1),
                "truncated",
            ),
            ("cut in the header", |bytes| bytes.truncate(40), "truncated"),
            ("empty", Vec::clear, "not a snapshot file"),
            (
                "a flipped bit in the header",
                |bytes| bytes[50] ^= 1,
                "checksum",
            ),
            (
                "a flipped bit in the membership",
                |bytes| bytes[100] ^= 1,
                "checksum",
            ),
            (
                "a flipped bit in a block",
                |bytes| {
                    let at = bytes.len() / 2;
                    bytes[at] ^= 0x10;
                },
                "",
            ),
            (
                "a flipped bit in the end marker",
                |bytes| {
                    let at = bytes.len() - 3;
                    bytes[at] ^= 1;
                },
                "checksum",
            ),
        ]
    }

    #[test]
    fn a_damaged_newest_snapshot_is_passed_over_for_an_older_one() {
        for (what, damage, needle) in damages() {
            let dir = TempDir::new("fallback");
            let valid = entries("valid", 50);
            let oldest = write(&dir.0, &mark(10, 1), &entries("oldest", 5));
            let good = write(&dir.0, &mark(20, 2), &valid);
            let mut bytes = file_of(SHARD, &mark(30, 2), &entries("newest", 80));
            damage(&mut bytes);
            let bad = file_name(30, 2);
            fs::write(dir.0.join(&bad), bytes).unwrap();

            let recovered = load(&dir.0).unwrap();
            // Nothing of the damaged file is in the store.
            assert_eq!(recovered.store, image(&valid), "{what}");
            let snapshot = recovered.snapshot.unwrap();
            assert_eq!((&snapshot.name, &snapshot.mark), (&good, &mark(20, 2)));
            // The result says so, and names the file.
            assert_eq!(recovered.passed_over.len(), 1, "{what}");
            let passed = &recovered.passed_over[0];
            assert_eq!(passed.path(), dir.0.join(&bad), "{what}");
            assert!(passed.to_string().contains(needle), "{what}: {passed}");
            // The damaged file stays, for whoever looks into it, and is
            // listed with the others.
            assert_eq!(recovered.files, [bad, good, oldest]);
            assert_eq!(names(&dir.0).len(), 3);
        }
    }

    #[test]
    fn two_damaged_snapshots_are_passed_over() {
        let dir = TempDir::new("two");
        let valid = entries("valid", 20);
        write(&dir.0, &mark(10, 1), &valid);
        for index in [20, 30] {
            let mut bytes = file_of(SHARD, &mark(index, 1), &entries("bad", 20));
            bytes.truncate(200);
            fs::write(dir.0.join(file_name(index, 1)), bytes).unwrap();
        }
        let recovered = load(&dir.0).unwrap();
        assert_eq!(recovered.store, image(&valid));
        assert_eq!(recovered.snapshot.unwrap().mark, mark(10, 1));
        let passed: Vec<PathBuf> = recovered
            .passed_over
            .iter()
            .map(|error| error.path().to_owned())
            .collect();
        // Newest first.
        assert_eq!(
            passed,
            [dir.0.join(file_name(30, 1)), dir.0.join(file_name(20, 1))]
        );
    }

    #[test]
    fn if_every_snapshot_is_damaged_the_error_names_the_files() {
        let dir = TempDir::new("all");
        for (index, cut) in [(10, 100), (20, 300)] {
            let mut bytes = file_of(SHARD, &mark(index, 1), &entries("bad", 40));
            bytes.truncate(cut);
            fs::write(dir.0.join(file_name(index, 1)), bytes).unwrap();
        }
        let error = load(&dir.0).unwrap_err();
        // The error is about the newest file and names the other as well.
        assert_eq!(error.path(), dir.0.join(file_name(20, 1)));
        let message = error.to_string();
        assert!(message.contains("truncated"), "{message}");
        assert!(message.contains(&file_name(10, 1)), "{message}");
        assert!(message.contains("no older snapshot file"), "{message}");
        assert_eq!(message.matches(&file_name(20, 1)).count(), 1, "{message}");

        // One damaged file and nothing else.
        fs::remove_file(dir.0.join(file_name(10, 1))).unwrap();
        let error = load(&dir.0).unwrap_err();
        assert_eq!(error.path(), dir.0.join(file_name(20, 1)));
        let message = error.to_string();
        assert!(message.contains("truncated"), "{message}");
        assert!(message.contains("no other snapshot file"), "{message}");
        // Nothing was removed by the failed starts.
        assert_eq!(names(&dir.0), [file_name(20, 1)]);
    }

    #[test]
    fn a_file_that_is_not_this_shards_snapshot_is_passed_over() {
        let valid = entries("valid", 10);
        let good = mark(10, 1);

        // A file of version 1, which says nothing about a log.
        let dir = TempDir::new("version");
        write(&dir.0, &good, &valid);
        let header = ShardHeader {
            shard: SHARD as u32,
            shards: SHARDS as u32,
            seed: SHARD_LAYOUT,
            generation: 20,
            started_ms: APPLIED,
        };
        let bytes = encode_shard_file(&header, None, &entries("v1", 10), 512);
        fs::write(dir.0.join(file_name(20, 1)), bytes).unwrap();
        let recovered = load(&dir.0).unwrap();
        assert_eq!(recovered.store, image(&valid));
        let problem = recovered.passed_over[0].to_string();
        assert!(
            problem.contains("not the snapshot of a replicated shard"),
            "{problem}"
        );

        // A file whose name promises another entry than it includes: the
        // name decides which file is the newest, so it must be true.
        let dir = TempDir::new("name");
        write(&dir.0, &good, &valid);
        let bytes = file_of(SHARD, &mark(5, 1), &entries("early", 10));
        fs::write(dir.0.join(file_name(20, 1)), bytes).unwrap();
        let recovered = load(&dir.0).unwrap();
        assert_eq!(recovered.store, image(&valid));
        let problem = recovered.passed_over[0].to_string();
        assert!(
            problem.contains("is named for the log entry 20"),
            "{problem}"
        );

        // The file of another shard.
        let dir = TempDir::new("shard");
        write(&dir.0, &good, &valid);
        let bytes = file_of(SHARD + 1, &mark(20, 1), &[]);
        fs::write(dir.0.join(file_name(20, 1)), bytes).unwrap();
        let recovered = load(&dir.0).unwrap();
        assert_eq!(recovered.store, image(&valid));
        let problem = recovered.passed_over[0].to_string();
        assert!(problem.contains("the file holds shard 2 of 3"), "{problem}");
    }

    #[test]
    fn temporary_files_are_removed_and_nothing_else() {
        let dir = TempDir::new("tmp");
        let valid = entries("valid", 10);
        let good = write(&dir.0, &mark(10, 1), &valid);
        // A snapshot that was being written when the server stopped: newer
        // than the finished one, and not complete.
        let partial = file_of(SHARD, &mark(20, 1), &entries("partial", 50));
        let tmp = format!("{}{TMP_SUFFIX}", file_name(20, 1));
        fs::write(dir.0.join(&tmp), &partial[..partial.len() / 2]).unwrap();
        // And a complete one that was not renamed: not a snapshot either.
        let unrenamed = format!("{}{TMP_SUFFIX}", file_name(30, 1));
        fs::write(dir.0.join(&unrenamed), &partial).unwrap();
        for other in ["wal-0000000000000001.log", "notes.tmp", "snap-1-1.scdb.tmp"] {
            fs::write(dir.0.join(other), b"other").unwrap();
        }

        let recovered = load(&dir.0).unwrap();
        assert_eq!(recovered.store, image(&valid));
        assert!(recovered.passed_over.is_empty());
        assert_eq!(recovered.files, std::slice::from_ref(&good));
        assert_eq!(
            names(&dir.0),
            [
                "notes.tmp",
                good.as_str(),
                "snap-1-1.scdb.tmp",
                "wal-0000000000000001.log"
            ]
        );
    }

    #[test]
    fn an_engine_is_loaded_with_the_deadlines_of_the_snapshot() {
        let dir = TempDir::new("engine");
        let all = entries("k", 200);
        write(&dir.0, &mark(7, 2), &all);
        let recovered = recover_engine(&dir.0, SHARD, SHARDS, SHARD_LAYOUT, Engine::new).unwrap();
        let mut engine = recovered.store;
        let snapshot = recovered.snapshot.unwrap();
        assert_eq!(snapshot.mark, mark(7, 2));
        assert_eq!(engine.len(), all.len());
        // At the applied time every key is there, with its deadline.
        let now = snapshot.mark.applied_ms;
        for (key, value, deadline) in &all {
            assert_eq!(engine.get(key, now), Some(&value[..]));
            let expected = deadline.map_or(KeyExpiry::Never, KeyExpiry::At);
            assert_eq!(engine.expiry(key, now), expected);
        }
    }

    /// What the log of a shard said is stored whatever the memory limit
    /// says, and so is a snapshot of it: a shard does not start with less
    /// than it was answered for.
    #[test]
    fn a_memory_limit_keeps_no_key_of_the_snapshot_out() {
        let dir = TempDir::new("room");
        let big: Vec<Entry> = entries("k", 64)
            .into_iter()
            .map(|(key, _, _)| (key, vec![7; 512 * 1024], None))
            .collect();
        write(&dir.0, &mark(7, 2), &big);
        let limit = Engine::MIN_MEMORY_LIMIT;
        let recovered = recover_engine(&dir.0, SHARD, SHARDS, SHARD_LAYOUT, || {
            Engine::with_memory_limit(limit)
        })
        .unwrap();
        let mut engine = recovered.store;
        assert_eq!(recovered.snapshot.unwrap().loaded.keys, 64);
        assert_eq!(engine.len(), 64);
        assert!(64 * 512 * 1024 > limit);
        for (key, value, _) in &big {
            assert_eq!(engine.get(key, 0), Some(&value[..]));
        }
    }

    #[test]
    fn slots_are_limited_and_come_back() {
        let slots = SnapshotSlots::default();
        let first = slots.try_take().unwrap();
        let second = slots.try_take().unwrap();
        assert_eq!(slots.taken(), SHARD_SNAPSHOTS_AT_ONCE);
        // A clone counts the same slots.
        assert!(slots.clone().try_take().is_none());
        assert_eq!(slots.taken(), 2);
        drop(first);
        assert_eq!(slots.taken(), 1);
        let third = slots.try_take().unwrap();
        assert!(slots.try_take().is_none());
        drop((second, third));
        assert_eq!(slots.taken(), 0);
        assert!(SnapshotSlots::new(0).try_take().is_none());
    }

    #[test]
    fn threads_never_hold_more_slots_than_there_are() {
        const THREADS: usize = 8;
        const ROUNDS: usize = 20_000;
        let slots = SnapshotSlots::default();
        // Counted by the holders themselves, apart from the counter under
        // test.
        let holding = AtomicUsize::new(0);
        let most = AtomicUsize::new(0);
        let taken: usize = thread::scope(|scope| {
            let threads: Vec<_> = (0..THREADS)
                .map(|_| {
                    let (slots, holding, most) = (slots.clone(), &holding, &most);
                    scope.spawn(move || {
                        let mut taken = 0;
                        for _ in 0..ROUNDS {
                            let Some(slot) = slots.try_take() else {
                                continue;
                            };
                            let now = holding.fetch_add(1, Ordering::SeqCst) + 1;
                            most.fetch_max(now, Ordering::SeqCst);
                            thread::yield_now();
                            holding.fetch_sub(1, Ordering::SeqCst);
                            drop(slot);
                            taken += 1;
                        }
                        taken
                    })
                })
                .collect();
            threads.into_iter().map(|t| t.join().unwrap()).sum()
        });
        assert!(taken > 0);
        assert_eq!(most.load(Ordering::SeqCst), SHARD_SNAPSHOTS_AT_ONCE);
        assert_eq!(slots.taken(), 0);
    }
}
