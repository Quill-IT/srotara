use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};

use fs2::FileExt;
use thiserror::Error;

/// Exclusive lifetime ownership of one Srotara data directory.
#[derive(Debug)]
pub struct DataDirectoryLock {
    file: File,
    path: PathBuf,
}

/// Failure to create or exclusively own a data directory.
#[derive(Debug, Error)]
pub enum DataDirectoryError {
    /// A filesystem operation failed.
    #[error("data directory operation failed: {0}")]
    Io(#[from] std::io::Error),
    /// Another process owns this data directory.
    #[error("data directory is already locked by another server")]
    AlreadyLocked,
}

impl DataDirectoryLock {
    /// Creates the directory and acquires an exclusive OS lock on `<data_dir>/LOCK`.
    pub fn acquire(data_dir: &Path) -> Result<Self, DataDirectoryError> {
        fs::create_dir_all(data_dir)?;
        let path = data_dir.join("LOCK");
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)?;

        file.try_lock_exclusive().map_err(|error| {
            let windows_lock_conflict = matches!(error.raw_os_error(), Some(32 | 33));
            if error.kind() == std::io::ErrorKind::WouldBlock || windows_lock_conflict {
                DataDirectoryError::AlreadyLocked
            } else {
                DataDirectoryError::Io(error)
            }
        })?;

        Ok(Self { file, path })
    }

    /// Path of the lock file, used only for diagnostics.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for DataDirectoryLock {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.file);
    }
}
