//! The file of a snapshot that arrives, written by a thread of its own.
//!
//! A write goes into the page cache, but the kernel makes the writer wait
//! there when too much is waiting for the disk, and creating or removing a
//! file waits for the journal of the file system. On a disk that is busy
//! with something else that takes longer than a heartbeat interval: on one
//! that took 30 MB/s and was written to by another process, single writes of
//! a piece were seen to wait for up to 2.3 s. So the thread of the shard only says what is to be done, and
//! the thread of the [`Disk`] does it, one thing after the other:
//!
//! ```text
//! begin     create the temporary file
//! write     append a piece to it
//! keep      fsync, rename, fsync of the directory
//! discard   close the file and remove it under its temporary name
//! ```
//!
//! **In their order, over all snapshots.** There is one thread for the
//! shard, started with the first snapshot that arrives, and it is never
//! replaced while it waits for the disk. So the file of a snapshot that was
//! broken off is gone before the one of the next is created, which can have
//! the same name: the same snapshot, sent again.
//!
//! **An error ends the snapshot, not the thread.** The first error is the
//! [`outcome`](Disk::outcome), and what is still to be written is dropped.
//! The temporary file stays until the owner says [`discard`](Disk::discard).
//!
//! **What waits for the disk is counted** ([`waiting`](Disk::waiting)), and
//! the owner stops taking in more of the snapshot when it is too much.
//! Discarding a snapshot drops the pieces that wait, so that afterwards no
//! more than the piece that is being written is left of it.

use std::collections::VecDeque;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};

use crate::killpoint;
use crate::snapshot::TMP_SUFFIX;

/// What the thread is to do next.
#[derive(Debug)]
enum Order {
    /// Begins the file that will have this name.
    Create(String),
    Write(Vec<u8>),
    Keep,
    Discard,
}

#[derive(Debug, Default)]
struct State {
    orders: VecDeque<Order>,
    /// The bytes of the pieces in `orders`, and of the one that is being
    /// written.
    waiting: usize,
    /// Counts the snapshots that were begun: what became of one that was
    /// replaced since is of no interest.
    snapshot: u64,
    /// How the snapshot begun last has ended.
    outcome: Option<Result<(), String>>,
    /// The owner is gone.
    closed: bool,
}

#[derive(Debug, Default)]
struct Shared {
    state: Mutex<State>,
    /// There is an order, or the owner is gone.
    changed: Condvar,
}

impl Shared {
    /// Held for a few instructions at a time and never during a file
    /// operation.
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// See the [module](self) documentation.
#[derive(Debug)]
pub(super) struct Disk {
    /// The directory of the shard.
    dir: PathBuf,
    shared: Arc<Shared>,
    /// `None` until the first snapshot arrives.
    thread: Option<JoinHandle<()>>,
}

impl Disk {
    pub(super) fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            shared: Arc::default(),
            thread: None,
        }
    }

    /// Begins the file of a snapshot, which is called `name` once it is
    /// kept. The snapshot before it has been kept or discarded.
    ///
    /// # Errors
    ///
    /// If there is no thread to write it. Every other problem is an
    /// [`outcome`](Self::outcome).
    pub(super) fn begin(&mut self, name: &str) -> io::Result<()> {
        if self.ended() {
            let shared = Arc::new(Shared::default());
            let (dir, theirs) = (self.dir.clone(), Arc::clone(&shared));
            let thread = thread::Builder::new()
                .name("scdb-install".to_owned())
                .spawn(move || run(&dir, &theirs))?;
            self.shared = shared;
            self.thread = Some(thread);
        }
        let mut state = self.shared.state();
        state.snapshot += 1;
        state.outcome = None;
        drop(state);
        self.order(Order::Create(name.to_owned()));
        Ok(())
    }

    /// Appends `bytes` to the file, at some later time.
    pub(super) fn write(&self, bytes: Vec<u8>) {
        self.shared.state().waiting += bytes.len();
        self.order(Order::Write(bytes));
    }

    /// The file is complete: makes it durable under its name. Whether that
    /// was done is the [`outcome`](Self::outcome).
    pub(super) fn keep(&self) {
        self.order(Order::Keep);
    }

    /// Removes the temporary file of the snapshot, whatever has become of
    /// it, and forgets what was still to be written.
    pub(super) fn discard(&self) {
        if self.thread.is_none() {
            return;
        }
        let mut state = self.shared.state();
        let mut dropped = 0;
        state.orders.retain(|order| match order {
            Order::Write(bytes) => {
                dropped += bytes.len();
                false
            }
            Order::Keep => false,
            Order::Create(_) | Order::Discard => true,
        });
        state.waiting -= dropped;
        drop(state);
        self.order(Order::Discard);
    }

    /// The bytes handed to [`write`](Self::write) that are not in the file
    /// yet.
    pub(super) fn waiting(&self) -> usize {
        match self.thread {
            None => 0,
            Some(_) => self.shared.state().waiting,
        }
    }

    /// How the snapshot begun last has ended: its file is durable under its
    /// name, or why it will not be. `None` while neither is so.
    pub(super) fn outcome(&self) -> Option<Result<(), String>> {
        let outcome = self.shared.state().outcome.clone();
        let gone = || Err("the thread that writes its file has ended".to_owned());
        outcome.or_else(|| self.ended().then(gone))
    }

    fn ended(&self) -> bool {
        self.thread.as_ref().is_none_or(JoinHandle::is_finished)
    }

    fn order(&self, order: Order) {
        self.shared.state().orders.push_back(order);
        self.shared.changed.notify_one();
    }
}

impl Drop for Disk {
    /// The thread ends when it is through with what it is doing, which
    /// nobody waits for: the disk can take its time. A temporary file is
    /// left as it is, for the next start to remove.
    fn drop(&mut self) {
        let mut state = self.shared.state();
        state.orders.clear();
        state.closed = true;
        drop(state);
        self.shared.changed.notify_one();
    }
}

/// The thread.
fn run(dir: &Path, shared: &Shared) {
    let mut name = String::new();
    // `None` also after an error: nothing more is done for that snapshot.
    let mut file = None;
    let mut snapshot = 0;
    loop {
        let order = {
            let mut state = shared.state();
            loop {
                if state.closed {
                    return;
                }
                if let Some(order) = state.orders.pop_front() {
                    break order;
                }
                state = (shared.changed.wait(state)).unwrap_or_else(PoisonError::into_inner);
            }
        };
        let mut written = 0;
        let outcome = match order {
            Order::Create(new) => {
                name = new;
                snapshot += 1;
                match File::create(temporary(dir, &name)) {
                    Ok(created) => {
                        file = Some(created);
                        None
                    }
                    Err(error) => Some(Err(format!("cannot create its file: {error}"))),
                }
            }
            Order::Write(bytes) => {
                written = bytes.len();
                let done = file.as_mut().map(|file| file.write_all(&bytes));
                match done {
                    Some(Err(error)) => {
                        file = None;
                        Some(Err(format!("cannot write its file: {error}")))
                    }
                    Some(Ok(())) | None => None,
                }
            }
            Order::Keep => (file.take())
                .map(|file| make_durable(dir, &name, file).map_err(|error| error.to_string())),
            Order::Discard => {
                file = None;
                let _ = fs::remove_file(temporary(dir, &name));
                None
            }
        };
        let mut state = shared.state();
        state.waiting -= written;
        if outcome.is_some() && state.snapshot == snapshot {
            state.outcome = outcome;
        }
    }
}

fn temporary(dir: &Path, name: &str) -> PathBuf {
    dir.join(format!("{name}{TMP_SUFFIX}"))
}

fn make_durable(dir: &Path, name: &str, file: File) -> io::Result<()> {
    killpoint::reached("install-sync");
    file.sync_all()?;
    drop(file);
    killpoint::reached("install-rename");
    fs::rename(temporary(dir, name), dir.join(name))?;
    killpoint::reached("install-syncdir");
    File::open(dir)?.sync_all()
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::os::unix::ffi::OsStrExt;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::{Duration, Instant};

    use super::super::{HOLD_ABOVE, Transfers};
    use super::*;

    const NAME: &str = "snap-0000000000000007-1.scdb";
    const PIECE: usize = 64 * 1024;

    struct Dir(PathBuf);

    impl Dir {
        fn new() -> Self {
            static NEXT: AtomicU32 = AtomicU32::new(0);
            let name = format!(
                "scdb-disk-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            );
            let path = std::env::temp_dir().join(name);
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        /// A pipe where the file of the snapshot [`NAME`] is created:
        /// creating it waits until the pipe is opened for reading, and a
        /// write waits once the pipe is full.
        fn jam(&self) -> PathBuf {
            let path = temporary(&self.0, NAME);
            let name = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
            // SAFETY: `name` ends with a zero byte and lives through the
            // call.
            assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
            path
        }

        fn names(&self) -> Vec<String> {
            let entries = fs::read_dir(&self.0).unwrap();
            entries
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect()
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[track_caller]
    fn eventually(mut done: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !done() {
            assert!(Instant::now() < deadline, "it does not happen");
            thread::sleep(Duration::from_millis(1));
        }
    }

    fn outcome(disk: &Disk) -> Result<(), String> {
        eventually(|| disk.outcome().is_some());
        disk.outcome().unwrap()
    }

    #[test]
    fn pieces_are_kept_in_their_order() {
        let dir = Dir::new();
        let mut disk = Disk::new(dir.0.clone());
        assert_eq!(disk.waiting(), 0);
        disk.begin(NAME).unwrap();
        for piece in 0..50u8 {
            disk.write(vec![piece; PIECE]);
        }
        assert_eq!(disk.outcome(), None, "it is not complete");
        disk.keep();
        assert_eq!(outcome(&disk), Ok(()));
        assert_eq!(disk.waiting(), 0);
        assert_eq!(dir.names(), [NAME]);
        let expected: Vec<u8> = (0..50u8).flat_map(|piece| vec![piece; PIECE]).collect();
        assert!(fs::read(dir.0.join(NAME)).unwrap() == expected);
    }

    /// Nothing waits for the disk, and the same snapshot sent again gets a
    /// file of its own, after the first one is gone.
    #[test]
    fn a_snapshot_discarded_while_the_disk_is_jammed_does_not_touch_the_next() {
        let dir = Dir::new();
        let jam = dir.jam();
        let mut disk = Disk::new(dir.0.clone());
        disk.begin(NAME).unwrap();
        let mut pipe = File::open(&jam).unwrap();
        for _ in 0..50 {
            disk.write(vec![1; PIECE]);
        }
        // A piece that fits into the pipe may have gone there.
        let waiting = disk.waiting();
        assert!(waiting >= 40 * PIECE, "{waiting} bytes wait");
        disk.keep();
        disk.discard();
        assert!(disk.waiting() <= PIECE, "what waited is dropped");
        disk.begin(NAME).unwrap();
        disk.write(vec![2; PIECE]);
        disk.keep();
        assert!(jam.exists());
        assert_eq!(disk.outcome(), None);

        pipe.read_to_end(&mut Vec::new()).unwrap();
        assert_eq!(outcome(&disk), Ok(()));
        assert_eq!(dir.names(), [NAME]);
        assert!(fs::read(dir.0.join(NAME)).unwrap() == vec![2; PIECE]);
    }

    #[test]
    fn an_error_is_the_outcome_and_the_next_snapshot_is_written() {
        let dir = Dir::new();
        let mut disk = Disk::new(dir.0.clone());
        // Created: a directory is in the way.
        let earlier = "snap-0000000000000006-1.scdb";
        fs::create_dir(temporary(&dir.0, earlier)).unwrap();
        disk.begin(earlier).unwrap();
        disk.write(vec![1; PIECE]);
        disk.keep();
        let problem = outcome(&disk).unwrap_err();
        assert!(problem.starts_with("cannot create its file: "), "{problem}");
        disk.discard();
        eventually(|| disk.waiting() == 0);
        fs::remove_dir(temporary(&dir.0, earlier)).unwrap();

        // Written: nobody reads the pipe any more.
        let jam = dir.jam();
        disk.begin(NAME).unwrap();
        drop(File::open(&jam).unwrap());
        for _ in 0..50 {
            disk.write(vec![1; PIECE]);
        }
        let problem = outcome(&disk).unwrap_err();
        assert!(problem.starts_with("cannot write its file: "), "{problem}");
        eventually(|| disk.waiting() == 0);
        disk.discard();

        disk.begin(NAME).unwrap();
        assert_eq!(disk.outcome(), None, "the error is that of another");
        disk.write(vec![3; 10]);
        disk.keep();
        assert_eq!(outcome(&disk), Ok(()));
        assert_eq!(dir.names(), [NAME]);
        assert_eq!(fs::read(dir.0.join(NAME)).unwrap(), [3; 10]);
    }

    /// The shard goes away while its disk is jammed: nothing waits for it.
    #[test]
    fn dropping_it_does_not_wait_for_the_disk() {
        let dir = Dir::new();
        let jam = dir.jam();
        let mut disk = Disk::new(dir.0.clone());
        disk.begin(NAME).unwrap();
        let mut pipe = File::open(&jam).unwrap();
        for _ in 0..50 {
            disk.write(vec![1; PIECE]);
        }
        disk.keep();
        let thread = disk.thread.take().unwrap();
        drop(disk);
        assert!(!thread.is_finished());
        pipe.read_to_end(&mut Vec::new()).unwrap();
        thread.join().unwrap();
        assert!(!dir.0.join(NAME).exists(), "a part of it was kept");
    }

    /// What waits for the disk counts like what is not loaded yet: the
    /// thread stops receiving, and goes on once the disk has caught up.
    #[test]
    fn a_jammed_disk_stops_the_thread_from_receiving() {
        let dir = Dir::new();
        let jam = dir.jam();
        let mut transfers = Transfers::new(dir.0.clone(), 0, 1, 0);
        transfers.disk.begin(NAME).unwrap();
        let mut pipe = File::open(&jam).unwrap();
        transfers.disk.write(vec![1; HOLD_ABOVE / 2]);
        assert!(!transfers.congested());
        assert!(!transfers.busy());
        transfers.disk.write(vec![1; HOLD_ABOVE]);
        assert!(transfers.congested());
        assert!(transfers.busy(), "the loop does not look again");
        let reader = thread::spawn(move || {
            let mut bytes = vec![0; HOLD_ABOVE / 2 * 3];
            pipe.read_exact(&mut bytes).unwrap();
        });
        eventually(|| !transfers.congested());
        assert!(!transfers.busy());
        reader.join().unwrap();
    }
}
