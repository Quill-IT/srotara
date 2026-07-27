//! Checked mutable-mapping boundary for bounded recovery and delta files.

use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

use memmap2::{MmapMut, MmapOptions};

use crate::{
    COMMON_HEADER_LEN, FILE_MAGIC, FORMAT_MAJOR, FORMAT_MINOR, FileKind, StorageError,
    partition_id_from_path, validate_common_header,
};

/// Owned bounded mutable mapping.
///
/// Callers cannot access the raw mapping and every read/write range is checked.
#[derive(Debug)]
pub struct MutableMappedFile {
    path: PathBuf,
    file: File,
    map: MmapMut,
}

impl MutableMappedFile {
    /// Creates and initializes a never-reused preallocated mutable file.
    pub fn create(
        path: &Path,
        kind: FileKind,
        collection_id: [u8; 16],
        schema_version: u32,
        creation_sequence: u64,
        capacity: usize,
    ) -> Result<Self, StorageError> {
        if capacity < COMMON_HEADER_LEN + 64 || capacity % 8 != 0 {
            return Err(StorageError::InvalidRange);
        }
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = create_restricted_rw(path)?;
        file.set_len(u64::try_from(capacity).map_err(|_| StorageError::InvalidRange)?)?;
        let mut map = map_mutable(&file)?;
        map.fill(0);
        map[0..8].copy_from_slice(&FILE_MAGIC);
        map[8..10].copy_from_slice(&(kind as u16).to_le_bytes());
        map[10..12].copy_from_slice(&FORMAT_MAJOR.to_le_bytes());
        map[12..14].copy_from_slice(&FORMAT_MINOR.to_le_bytes());
        map[14..16].copy_from_slice(
            &u16::try_from(COMMON_HEADER_LEN)
                .map_err(|_| StorageError::InvalidRange)?
                .to_le_bytes(),
        );
        map[16..32].copy_from_slice(&collection_id);
        map[32..36].copy_from_slice(&partition_id_from_path(path).unwrap_or(0).to_le_bytes());
        map[36..40].copy_from_slice(&schema_version.to_le_bytes());
        map[40..48].copy_from_slice(&creation_sequence.to_le_bytes());
        map[48..56].copy_from_slice(
            &u64::try_from(capacity)
                .map_err(|_| StorageError::InvalidRange)?
                .to_le_bytes(),
        );
        map[56..60].copy_from_slice(&0_u32.to_le_bytes());
        let header_crc = crc32c::crc32c(&map[0..60]);
        map[60..64].copy_from_slice(&header_crc.to_le_bytes());
        map.flush()?;
        Ok(Self {
            path: path.to_path_buf(),
            file,
            map,
        })
    }

    /// Opens an existing mutable file and validates its common identity.
    pub fn open(
        path: &Path,
        expected_kind: FileKind,
        expected_collection: [u8; 16],
    ) -> Result<Self, StorageError> {
        let file = OpenOptions::new().read(true).write(true).open(path)?;
        let map = map_mutable(&file)?;
        let header = validate_common_header(&map)?;
        if header.kind != expected_kind {
            return Err(StorageError::WrongFileKind {
                expected: expected_kind,
                actual: header.kind,
            });
        }
        if header.collection_id != expected_collection {
            return Err(StorageError::WrongCollection);
        }
        if let Some(partition_id) = partition_id_from_path(path)
            && header.partition_id != partition_id
        {
            return Err(StorageError::WrongPartition);
        }
        Ok(Self {
            path: path.to_path_buf(),
            file,
            map,
        })
    }

    /// Path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Mapping capacity.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Whether the mapping has zero capacity.
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Checked immutable bytes.
    pub fn read(&self, offset: usize, length: usize) -> Result<&[u8], StorageError> {
        let end = offset
            .checked_add(length)
            .ok_or(StorageError::InvalidRange)?;
        self.map.get(offset..end).ok_or(StorageError::Truncated)
    }

    /// Checked overwrite.
    pub fn write(&mut self, offset: usize, bytes: &[u8]) -> Result<(), StorageError> {
        let end = offset
            .checked_add(bytes.len())
            .ok_or(StorageError::InvalidRange)?;
        self.map
            .get_mut(offset..end)
            .ok_or(StorageError::Truncated)?
            .copy_from_slice(bytes);
        Ok(())
    }

    /// Zeros one checked range.
    pub fn zero(&mut self, offset: usize, length: usize) -> Result<(), StorageError> {
        let end = offset
            .checked_add(length)
            .ok_or(StorageError::InvalidRange)?;
        self.map
            .get_mut(offset..end)
            .ok_or(StorageError::Truncated)?
            .fill(0);
        Ok(())
    }

    /// Synchronously flushes the complete mapping.
    pub fn flush(&self) -> Result<(), StorageError> {
        self.map.flush()?;
        self.file.sync_data()?;
        Ok(())
    }

    /// Synchronously flushes one checked changed range and the file handle.
    pub fn flush_range(&self, offset: usize, length: usize) -> Result<(), StorageError> {
        let end = offset
            .checked_add(length)
            .ok_or(StorageError::InvalidRange)?;
        if end > self.map.len() {
            return Err(StorageError::Truncated);
        }
        self.map.flush_range(offset, length)?;
        self.file.sync_data()?;
        Ok(())
    }

    /// Requests an asynchronous operating-system flush for a changed range.
    pub fn flush_async_range(&self, offset: usize, length: usize) -> Result<(), StorageError> {
        let end = offset
            .checked_add(length)
            .ok_or(StorageError::InvalidRange)?;
        if end > self.map.len() {
            return Err(StorageError::Truncated);
        }
        self.map.flush_async_range(offset, length)?;
        Ok(())
    }
}

#[allow(unsafe_code)]
fn map_mutable(file: &File) -> Result<MmapMut, StorageError> {
    // SAFETY: MutableMappedFile owns the open file for the entire mapping lifetime, the server
    // holds the exclusive data-directory lock, capacity is fixed before mapping and never
    // truncated, and consumers can mutate only through checked methods on `&mut self`.
    Ok(unsafe { MmapOptions::new().map_mut(file) }?)
}

#[cfg(unix)]
fn create_restricted_rw(path: &Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;
    OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .mode(0o600)
        .open(path)
}

#[cfg(not(unix))]
fn create_restricted_rw(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(path)
}
