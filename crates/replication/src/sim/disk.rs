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
//! Removing a file takes effect on the disk at once; a file that was
//! created and never synced can be gone after a power loss.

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
}

impl DiskOp {
    /// The file the operation is on.
    pub fn file(&self) -> &str {
        match self {
            Self::Write { file, .. }
            | Self::Sync { file }
            | Self::Truncate { file, .. }
            | Self::Remove { file } => file,
        }
    }
}

/// Why an operation failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiskError {
    /// The device reported an error. Nothing of the operation took effect.
    Io,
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
    /// How many syncs in a thousand fail.
    pub sync_error_permille: u32,
    /// Whether a power loss may keep the beginning of a write.
    pub torn_writes: bool,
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
}

/// The disk of one node.
#[derive(Clone, Debug)]
pub struct Disk {
    config: DiskConfig,
    files: BTreeMap<String, File>,
    /// Operations asked for and not yet carried out, with their tokens.
    queue: VecDeque<(u64, DiskOp)>,
}

impl Disk {
    /// An empty disk.
    pub fn new(config: DiskConfig) -> Self {
        Self {
            config,
            files: BTreeMap::new(),
            queue: VecDeque::new(),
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

    /// The contents of a file, if it exists.
    pub fn read(&self, file: &str) -> Option<&[u8]> {
        self.files.get(file).map(|file| file.data.as_slice())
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
            DiskOp::Sync { .. } => self.config.sync_latency,
            _ => self.config.write_latency,
        };
        Some(rng.between(low, high))
    }

    /// Carries out the operation at the head of the queue, or fails it,
    /// and returns its token and outcome.
    pub fn complete(&mut self, rng: &mut Rng) -> Option<(u64, Result<(), DiskError>)> {
        let (token, op) = self.queue.pop_front()?;
        let fails = match op {
            DiskOp::Write { .. } => rng.chance(self.config.write_error_permille),
            DiskOp::Sync { .. } => rng.chance(self.config.sync_error_permille),
            _ => false,
        };
        let result = if fails {
            Err(DiskError::Io)
        } else {
            self.apply(op)
        };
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
            DiskOp::Remove { file } => {
                self.files.remove(&file).ok_or(DiskError::NotFound)?;
            }
        }
        Ok(())
    }

    /// The node goes down. Of the operations still waiting, the first few
    /// are carried out and the rest forgotten; none is reported. After a
    /// power loss every file is left with what the disk held plus a part
    /// of what was written since (see the [module](self)).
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
        let torn_writes = self.config.torn_writes;
        self.files.retain(|_, file| {
            let changes = std::mem::take(&mut file.unsynced);
            let kept = rng.index(changes.len() + 1);
            let mut exists = file.durable.is_some() || kept > 0;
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
            exists
        });
    }

    /// Flips one bit of one file, in what reading gives and in what the
    /// disk holds. Returns the file and the number of the bit in it, or
    /// `None` if no file has any content.
    pub fn flip_bit(&mut self, rng: &mut Rng) -> Option<(String, u64)> {
        let candidates: Vec<&String> = self
            .files
            .iter()
            .filter(|(_, file)| !file.data.is_empty())
            .map(|(name, _)| name)
            .collect();
        if candidates.is_empty() {
            return None;
        }
        let name = candidates[rng.index(candidates.len())].clone();
        let file = self.files.get_mut(&name)?;
        let bit = rng.below(file.data.len() as u64 * 8);
        let (byte, mask) = ((bit / 8) as usize, 1u8 << (bit % 8));
        file.data[byte] ^= mask;
        if let Some(durable) = file.durable.as_mut()
            && let Some(byte) = durable.get_mut(byte)
        {
            *byte ^= mask;
        }
        Some((name, bit))
    }
}
