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
    /// Production refuses group/world-accessible persistent state.
    #[error("production data directory permissions must grant access only to the service identity")]
    UnsafePermissions,
}

impl DataDirectoryLock {
    /// Creates the directory and acquires an exclusive OS lock on `<data_dir>/LOCK`.
    pub fn acquire(data_dir: &Path, production: bool) -> Result<Self, DataDirectoryError> {
        fs::create_dir_all(data_dir)?;
        secure_directory(data_dir, production)?;
        let path = data_dir.join("LOCK");
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)?;
        secure_file(&path)?;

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

#[cfg(unix)]
fn secure_directory(data_dir: &Path, production: bool) -> Result<(), DataDirectoryError> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    if !production {
        return Ok(());
    }
    fs::set_permissions(data_dir, fs::Permissions::from_mode(0o700))?;
    let metadata = fs::metadata(data_dir)?;
    if metadata.mode() & 0o077 != 0 {
        return Err(DataDirectoryError::UnsafePermissions);
    }
    Ok(())
}

#[cfg(not(unix))]
fn secure_directory(_data_dir: &Path, _production: bool) -> Result<(), DataDirectoryError> {
    Ok(())
}

#[cfg(unix)]
fn secure_file(path: &Path) -> Result<(), DataDirectoryError> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok(())
}

#[cfg(not(unix))]
fn secure_file(_path: &Path) -> Result<(), DataDirectoryError> {
    Ok(())
}

impl Drop for DataDirectoryLock {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.file);
    }
}
