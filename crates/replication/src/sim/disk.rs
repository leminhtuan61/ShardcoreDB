//! The simulated disk of one node.
//!
//! A file is a byte vector. What has been written to it is in the page
//! cache, as it were, and reaches the disk with the next sync of the file.
//! Until then it can be lost:
//!
//! * a **process crash** loses nothing that was written, synced or not;
//! * a **power loss** keeps what was synced and, of what was written to a
//!   file since, the first few changes in the order they were made (how
//!   many is the simulation's choice), and possibly the beginning of the
//!   change after those: a torn write.
//!
//! Operations are not carried out when a node asks for them but one after
//! the other, in the order asked, each after a delay; the node is told
//! when one is done. Operations that are still waiting when the node goes
//! down may or may not have been carried out.
//!
//! # The directory
//!
//! The names of the files are the directory, and the directory has a synced
//! and an unsynced part of its own. A rename or a removal changes what
//! [`Disk::read`] finds at once, and is safe from a power loss only after a
//! sync of the directory ([`DiskOp::SyncDir`]). A power loss keeps the
//! first few of the renames and removals made since, in the order they were
//! made, and undoes the rest: a file that was renamed is back under its old
//! name, a file that the rename replaced is back under its own, and a file
//! that was removed is there again, each with what a power loss leaves of
//! its contents. Syncing a file does nothing for its name: a file that is
//! written, synced and renamed into place is found under the old name
//! after a power loss, or under the new one, until the directory is synced.
//!
//! A file that is created by a write exists after a power loss if it was
//! synced, if the directory was synced since, or if the power loss kept
//! some of what was written to it.
//!
//! # Errors
//!
//! A disk can be told to fail ([`DiskConfig`]): a write or a sync that
//! fails changes nothing; a short write puts the beginning of its data into
//! the file and reports how much ([`DiskError::Short`]); and a node that
//! reads its files with [`Disk::load`] can be given an error in the place
//! of the contents.

use std::cell::Cell;
use std::collections::{BTreeMap, VecDeque};

use super::clock::Micros;
use super::rng::Rng;

/// Something a node asks its disk to do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DiskOp {
    /// Writes `data` at `offset` of the file, creating the file and
    /// filling a gap before `offset` with zeroes as needed.
    Write {
        /// Name of the file.
        file: String,
        /// Where in the file.
        offset: u64,
        /// What to write.
        data: Vec<u8>,
    },
    /// Makes everything written to the file so far survive a power loss.
    Sync {
        /// Name of the file.
        file: String,
    },
    /// Cuts the file to `len` bytes, or extends it with zeroes.
    Truncate {
        /// Name of the file.
        file: String,
        /// The new length.
        len: u64,
    },
    /// Removes the file.
    Remove {
        /// Name of the file.
        file: String,
    },
    /// Gives the file `from` the name `to`. A file that has that name is
    /// replaced, as by `rename(2)`.
    Rename {
        /// The name the file has.
        from: String,
        /// The name it gets.
        to: String,
    },
    /// Makes the renames and removals so far, and the existence of the
    /// files created so far, survive a power loss.
    SyncDir,
}

impl DiskOp {
    /// The file the operation is on: for a rename the name the file has,
    /// for a sync of the directory the empty name.
    pub fn file(&self) -> &str {
        match self {
            Self::Write { file, .. }
            | Self::Sync { file }
            | Self::Truncate { file, .. }
            | Self::Remove { file }
            | Self::Rename { from: file, .. } => file,
            Self::SyncDir => "",
        }
    }
}

/// Why an operation failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiskError {
    /// The device reported an error. Nothing of the operation took effect.
    Io,
    /// A write ended early: the first `written` bytes of its data are in
    /// the file, the rest is not.
    Short {
        /// Number of bytes written; at least one, and fewer than asked.
        written: u64,
    },
    /// The file does not exist.
    NotFound,
}

/// How a node goes down.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Crash {
    /// The process dies; the machine and its page cache live on.
    Process,
    /// The machine loses power; what was not synced may be gone.
    Power,
}

/// How a disk behaves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiskConfig {
    /// The shortest and the longest time a write, a truncation or a
    /// removal takes.
    pub write_latency: (Micros, Micros),
    /// The shortest and the longest time a sync takes.
    pub sync_latency: (Micros, Micros),
    /// How many writes in a thousand fail.
    pub write_error_permille: u32,
    /// How many syncs in a thousand fail, of a file or of the directory.
    pub sync_error_permille: u32,
    /// How many writes of more than one byte, in a thousand of those that
    /// do not fail, end early ([`DiskError::Short`]).
    pub short_write_permille: u32,
    /// How many starts of a node in a thousand find a disk that fails the
    /// node's first read ([`Disk::load`]).
    pub read_error_permille: u32,
    /// Whether a power loss may keep the beginning of a write.
    pub torn_writes: bool,
}

impl DiskConfig {
    /// The same disk without errors of any kind.
    pub fn without_errors(self) -> Self {
        Self {
            write_error_permille: 0,
            sync_error_permille: 0,
            short_write_permille: 0,
            read_error_permille: 0,
            ..self
        }
    }
}

impl Default for DiskConfig {
    /// A disk without errors: writes take 20 to 200 µs, syncs 0.2 to 2 ms,
    /// and a power loss may tear a write.
    fn default() -> Self {
        Self {
            write_latency: (20, 200),
            sync_latency: (200, 2_000),
            write_error_permille: 0,
            sync_error_permille: 0,
            short_write_permille: 0,
            read_error_permille: 0,
            torn_writes: true,
        }
    }
}

/// A change to a file that the disk does not hold yet.
#[derive(Clone, Debug)]
enum Change {
    Write { offset: u64, data: Vec<u8> },
    Truncate(u64),
}

impl Change {
    fn apply(&self, bytes: &mut Vec<u8>) {
        match self {
            Self::Write { offset, data } => write_at(bytes, *offset, data),
            Self::Truncate(len) => bytes.resize(*len as usize, 0),
        }
    }
}

fn write_at(bytes: &mut Vec<u8>, offset: u64, data: &[u8]) {
    let offset = offset as usize;
    let end = offset + data.len();
    if bytes.len() < end {
        bytes.resize(end, 0);
    }
    bytes[offset..end].copy_from_slice(data);
}

#[derive(Clone, Debug, Default)]
struct File {
    /// What reading the file gives.
    data: Vec<u8>,
    /// What the disk holds; `None` while the file has never been synced.
    durable: Option<Vec<u8>>,
    /// What was done to the file since the last sync, oldest first.
    unsynced: Vec<Change>,
    /// The directory was synced since the file was created.
    linked: bool,
}

/// A change to the directory that the disk does not hold yet, with what it
/// takes to undo it.
#[derive(Clone, Debug)]
enum DirChange {
    Rename {
        from: String,
        to: String,
        /// The file that had the name `to`.
        replaced: Option<File>,
    },
    Remove {
        name: String,
        file: File,
    },
}

/// The disk of one node.
#[derive(Clone, Debug)]
pub struct Disk {
    config: DiskConfig,
    files: BTreeMap<String, File>,
    /// Operations asked for and not yet carried out, with their tokens.
    queue: VecDeque<(u64, DiskOp)>,
    /// The renames and removals since the last sync of the directory,
    /// oldest first.
    unsynced_dir: Vec<DirChange>,
    /// Number of calls of [`Disk::load`] that fail next.
    failing_reads: Cell<u32>,
}

impl Disk {
    /// An empty disk.
    pub fn new(config: DiskConfig) -> Self {
        Self {
            config,
            files: BTreeMap::new(),
            queue: VecDeque::new(),
            unsynced_dir: Vec::new(),
            failing_reads: Cell::new(0),
        }
    }

    /// How the disk behaves.
    pub fn config(&self) -> DiskConfig {
        self.config
    }

    /// Changes how the disk behaves from now on.
    pub fn set_config(&mut self, config: DiskConfig) {
        self.config = config;
    }

    /// The contents of a file, if it exists. This never fails: it is how a
    /// test looks at a disk, and how a node reads that does not care for
    /// read errors.
    pub fn read(&self, file: &str) -> Option<&[u8]> {
        self.files.get(file).map(|file| file.data.as_slice())
    }

    /// The contents of a file as a node reads them: like
    /// [`read`](Self::read), or an error if the disk was told to fail
    /// reads ([`fail_reads`](Self::fail_reads)).
    pub fn load(&self, file: &str) -> Result<Option<&[u8]>, DiskError> {
        let failing = self.failing_reads.get();
        if failing > 0 {
            self.failing_reads.set(failing - 1);
            return Err(DiskError::Io);
        }
        Ok(self.read(file))
    }

    /// Makes the next `count` calls of [`load`](Self::load) fail, and no
    /// call after those.
    pub fn fail_reads(&mut self, count: u32) {
        self.failing_reads.set(count);
    }

    /// Number of renames and removals that a power loss could still undo.
    pub fn unsynced_dir_changes(&self) -> usize {
        self.unsynced_dir.len()
    }

    /// The part of a file's contents that would survive a power loss for
    /// certain: what the disk held at the last sync. `None` if the file
    /// does not exist or has never been synced.
    pub fn durable(&self, file: &str) -> Option<&[u8]> {
        self.files.get(file)?.durable.as_deref()
    }

    /// The names of the files, in order.
    pub fn files(&self) -> impl Iterator<Item = &str> {
        self.files.keys().map(String::as_str)
    }

    /// Number of operations asked for and not yet carried out.
    pub fn queued(&self) -> usize {
        self.queue.len()
    }

    /// Queues an operation; `token` comes back with its completion.
    /// Returns `true` if no other operation was waiting, in which case the
    /// caller has to arrange for [`complete`](Self::complete) to be called
    /// after [`latency`](Self::latency).
    pub fn submit(&mut self, token: u64, op: DiskOp) -> bool {
        self.queue.push_back((token, op));
        self.queue.len() == 1
    }

    /// How long the operation at the head of the queue takes, if there is
    /// one.
    pub fn latency(&self, rng: &mut Rng) -> Option<Micros> {
        let (_, op) = self.queue.front()?;
        let (low, high) = match op {
            DiskOp::Sync { .. } | DiskOp::SyncDir => self.config.sync_latency,
            _ => self.config.write_latency,
        };
        Some(rng.between(low, high))
    }

    /// Carries out the operation at the head of the queue, or fails it,
    /// and returns its token and outcome.
    pub fn complete(&mut self, rng: &mut Rng) -> Option<(u64, Result<(), DiskError>)> {
        let (token, mut op) = self.queue.pop_front()?;
        let fails = match op {
            DiskOp::Write { .. } => rng.chance(self.config.write_error_permille),
            DiskOp::Sync { .. } | DiskOp::SyncDir => rng.chance(self.config.sync_error_permille),
            _ => false,
        };
        if fails {
            return Some((token, Err(DiskError::Io)));
        }
        let mut short = None;
        if let DiskOp::Write { data, .. } = &mut op
            && data.len() > 1
            && rng.chance(self.config.short_write_permille)
        {
            data.truncate(1 + rng.index(data.len() - 1));
            short = Some(data.len() as u64);
        }
        let result = self.apply(op).and(match short {
            Some(written) => Err(DiskError::Short { written }),
            None => Ok(()),
        });
        Some((token, result))
    }

    /// Carries out one operation at once, ahead of the queue.
    pub fn apply(&mut self, op: DiskOp) -> Result<(), DiskError> {
        match op {
            DiskOp::Write { file, offset, data } => {
                let file = self.files.entry(file).or_default();
                write_at(&mut file.data, offset, &data);
                file.unsynced.push(Change::Write { offset, data });
            }
            DiskOp::Truncate { file, len } => {
                let file = self.files.entry(file).or_default();
                file.data.resize(len as usize, 0);
                file.unsynced.push(Change::Truncate(len));
            }
            DiskOp::Sync { file } => {
                let file = self.files.get_mut(&file).ok_or(DiskError::NotFound)?;
                let durable = file.durable.get_or_insert_default();
                for change in file.unsynced.drain(..) {
                    change.apply(durable);
                }
            }
            DiskOp::Remove { file: name } => {
                let file = self.files.remove(&name).ok_or(DiskError::NotFound)?;
                self.unsynced_dir.push(DirChange::Remove { name, file });
            }
            DiskOp::Rename { from, to } => {
                if !self.files.contains_key(&from) {
                    return Err(DiskError::NotFound);
                }
                if from != to {
                    let file = self.files.remove(&from).unwrap_or_default();
                    let replaced = self.files.insert(to.clone(), file);
                    self.unsynced_dir
                        .push(DirChange::Rename { from, to, replaced });
                }
            }
            DiskOp::SyncDir => {
                self.unsynced_dir.clear();
                for file in self.files.values_mut() {
                    file.linked = true;
                }
            }
        }
        Ok(())
    }

    /// The node goes down. Of the operations still waiting, the first few
    /// are carried out and the rest forgotten; none is reported. After a
    /// power loss the directory is left with the first few of its unsynced
    /// changes, and every file with what the disk held plus a part of what
    /// was written since (see the [module](self)).
    pub fn crash(&mut self, rng: &mut Rng, crash: Crash) {
        while let Some((_, op)) = self.queue.pop_front() {
            if rng.chance(500) {
                break;
            }
            // An operation that fails here would have failed the same way
            // had the node lived to see it.
            let _ = self.apply(op);
        }
        self.queue.clear();
        if crash == Crash::Process {
            return;
        }
        if !self.unsynced_dir.is_empty() {
            let kept = rng.index(self.unsynced_dir.len() + 1);
            // Undone from the latest back, each finds the directory as it
            // left it. A file that was created under a name that an undone
            // change gives back to another file goes with the change: it
            // was created after it.
            for change in self.unsynced_dir.drain(kept..).rev() {
                match change {
                    DirChange::Rename { from, to, replaced } => {
                        if let Some(file) = self.files.remove(&to) {
                            self.files.insert(from, file);
                        }
                        if let Some(replaced) = replaced {
                            self.files.insert(to, replaced);
                        }
                    }
                    DirChange::Remove { name, file } => {
                        self.files.insert(name, file);
                    }
                }
            }
            // What is left of the changes is on the disk now.
            self.unsynced_dir.clear();
        }
        let torn_writes = self.config.torn_writes;
        self.files.retain(|_, file| {
            let changes = std::mem::take(&mut file.unsynced);
            let kept = rng.index(changes.len() + 1);
            let mut exists = file.durable.is_some() || file.linked || kept > 0;
            let mut bytes = file.durable.take().unwrap_or_default();
            for change in &changes[..kept] {
                change.apply(&mut bytes);
            }
            if torn_writes
                && let Some(Change::Write { offset, data }) = changes.get(kept)
                && rng.chance(500)
            {
                let cut = rng.index(data.len());
                if cut > 0 {
                    write_at(&mut bytes, *offset, &data[..cut]);
                    exists = true;
                }
            }
            file.data.clone_from(&bytes);
            file.durable = Some(bytes);
            file.linked = true;
            exists
        });
    }

    /// The files that `gone` names are lost, as if they had never been
    /// written, and everything else stays. For a node that is down.
    pub fn lose(&mut self, gone: impl Fn(&str) -> bool) {
        self.files.retain(|name, _| !gone(name));
    }

    /// Flips the bit `bit` of a file, in what reading gives and in what the
    /// disk holds. Returns `false` if the file has no such bit.
    pub fn flip(&mut self, file: &str, bit: u64) -> bool {
        let (at, mask) = ((bit / 8) as usize, 1u8 << (bit % 8));
        let Some(file) = self.files.get_mut(file) else {
            return false;
        };
        let Some(byte) = file.data.get_mut(at) else {
            return false;
        };
        *byte ^= mask;
        if let Some(durable) = file.durable.as_mut()
            && let Some(byte) = durable.get_mut(at)
        {
            *byte ^= mask;
        }
        true
    }

    /// Flips one bit of one file, in what reading gives and in what the
    /// disk holds. Returns the file and the number of the bit in it, or
    /// `None` if no file has any content.
    pub fn flip_bit(&mut self, rng: &mut Rng) -> Option<(String, u64)> {
        let whole = |(name, file): (&String, &File)| (name.clone(), 0..file.data.len());
        let parts: Vec<_> = self.files.iter().map(whole).collect();
        self.flip_bit_in(rng, &parts)
    }

    /// Flips one bit of one file like [`flip_bit`](Self::flip_bit), in one
    /// of `parts`: files by their names, in the order of the names, each
    /// with a range of its bytes. Returns `None` if every range is empty.
    pub fn flip_bit_in(
        &mut self,
        rng: &mut Rng,
        parts: &[(String, std::ops::Range<usize>)],
    ) -> Option<(String, u64)> {
        let candidates: Vec<&(String, std::ops::Range<usize>)> =
            parts.iter().filter(|(_, part)| !part.is_empty()).collect();
        if candidates.is_empty() {
            return None;
        }
        let (name, part) = candidates[rng.index(candidates.len())].clone();
        let bit = part.start as u64 * 8 + rng.below(part.len() as u64 * 8);
        self.flip(&name, bit);
        Some((name, bit))
    }
}

#[cfg(test)]
mod tests;
