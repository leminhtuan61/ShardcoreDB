//! The lock on a data directory.
//!
//! Two servers that write the same logs would each undo what the other
//! relies on. A server therefore takes an exclusive lock on the file `LOCK`
//! in its data directory before it reads or writes anything else there, and
//! holds it for as long as it runs. The lock is the operating system's
//! (`flock`), on the open file: it is gone when the process is, however it
//! ends, and a file that a dead server left behind locks nobody out.
//!
//! The file holds the process id of the server that has the lock, for the
//! message of a server that does not get it.

use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, Read as _, Write as _};
use std::path::{Path, PathBuf};

use super::{Error, LOCK_NAME};

/// The lock a running server holds on its data directory; released when
/// dropped.
#[derive(Debug)]
pub struct DirLock {
    /// The open file the lock is on.
    _file: File,
    path: PathBuf,
}

impl DirLock {
    /// Takes the lock on the data directory `dir`, without waiting.
    /// `None` if there is no such directory: there is nothing to read in
    /// it, and nothing is created here.
    pub fn acquire(dir: &Path) -> Result<Option<Self>, Error> {
        let path = dir.join(LOCK_NAME);
        let failed = |error| Error::Io {
            action: "lock",
            path: path.clone(),
            error,
        };
        let opened = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path);
        let mut file = match opened {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound && !dir.exists() => {
                return Ok(None);
            }
            Err(error) => return Err(failed(error)),
        };
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                let mut holder = String::new();
                // Best effort: the message is of use without it.
                let _ = file.read_to_string(&mut holder);
                let holder = holder.trim().to_owned();
                return Err(Error::Locked { path, holder });
            }
            Err(TryLockError::Error(error)) => return Err(failed(error)),
        }
        file.set_len(0).map_err(failed)?;
        writeln!(file, "{}", std::process::id()).map_err(failed)?;
        Ok(Some(Self { _file: file, path }))
    }

    /// The lock file.
    pub fn path(&self) -> &Path {
        &self.path
    }
}
