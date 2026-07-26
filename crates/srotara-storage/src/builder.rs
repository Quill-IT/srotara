//! File-backed builder for immutable single-block V1 files.

use std::fs;
use std::path::{Path, PathBuf};

use uuid::Uuid;

use crate::{
    ALIGNMENT, BLOCK_HEADER_LEN, COMMON_HEADER_LEN, FileKind, MappedFile, MutableMappedFile,
    PublishedFile, StorageError, sha256_bytes,
};

/// Mmap-backed temporary construction of one immutable V1 file.
#[derive(Debug)]
pub struct ImmutableFileBuilder {
    target: PathBuf,
    temporary: PathBuf,
    kind: FileKind,
    mapping: Option<MutableMappedFile>,
    payload_length: usize,
}

impl ImmutableFileBuilder {
    /// Creates a same-directory restrictive temporary mapping.
    pub fn create(
        target: &Path,
        kind: FileKind,
        collection_id: [u8; 16],
        schema_version: u32,
        creation_sequence: u64,
        payload_length: usize,
    ) -> Result<Self, StorageError> {
        let parent = target.parent().ok_or_else(|| {
            StorageError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "immutable target has no parent",
            ))
        })?;
        fs::create_dir_all(parent)?;
        if target.exists() {
            return Err(StorageError::TargetExists);
        }
        let file_name = target
            .file_name()
            .and_then(|value| value.to_str())
            .ok_or(StorageError::InvalidRange)?;
        let temporary = parent.join(format!(".{file_name}.tmp-{}", Uuid::new_v4()));
        let unaligned = COMMON_HEADER_LEN
            .checked_add(BLOCK_HEADER_LEN)
            .and_then(|value| value.checked_add(payload_length))
            .ok_or(StorageError::InvalidRange)?;
        let capacity = unaligned
            .checked_add(ALIGNMENT - 1)
            .map(|value| value & !(ALIGNMENT - 1))
            .ok_or(StorageError::InvalidRange)?
            .max(COMMON_HEADER_LEN + 64);
        let mapping = MutableMappedFile::create(
            &temporary,
            kind,
            collection_id,
            schema_version,
            creation_sequence,
            capacity,
        )?;
        Ok(Self {
            target: target.to_path_buf(),
            temporary,
            kind,
            mapping: Some(mapping),
            payload_length,
        })
    }

    /// Writes a checked payload-relative range.
    pub fn write_payload(&mut self, offset: usize, bytes: &[u8]) -> Result<(), StorageError> {
        let end = offset
            .checked_add(bytes.len())
            .ok_or(StorageError::InvalidRange)?;
        if end > self.payload_length {
            return Err(StorageError::Truncated);
        }
        self.mapping
            .as_mut()
            .ok_or(StorageError::InvalidRange)?
            .write(COMMON_HEADER_LEN + BLOCK_HEADER_LEN + offset, bytes)
    }

    /// Reads a checked payload-relative range during construction.
    pub fn read_payload(&self, offset: usize, length: usize) -> Result<&[u8], StorageError> {
        let end = offset
            .checked_add(length)
            .ok_or(StorageError::InvalidRange)?;
        if end > self.payload_length {
            return Err(StorageError::Truncated);
        }
        self.mapping
            .as_ref()
            .ok_or(StorageError::InvalidRange)?
            .read(COMMON_HEADER_LEN + BLOCK_HEADER_LEN + offset, length)
    }

    /// Payload length.
    pub fn payload_length(&self) -> usize {
        self.payload_length
    }

    /// Completes checksums, flushes, atomically publishes, and validates the mapping.
    pub fn publish(
        mut self,
        block_kind: u16,
        block_flags: u16,
    ) -> Result<PublishedFile, StorageError> {
        let payload_crc = crc32c::crc32c(self.read_payload(0, self.payload_length)?);
        self.mapping
            .as_mut()
            .ok_or(StorageError::InvalidRange)?
            .write(COMMON_HEADER_LEN, &block_kind.to_le_bytes())?;
        self.mapping
            .as_mut()
            .ok_or(StorageError::InvalidRange)?
            .write(COMMON_HEADER_LEN + 2, &block_flags.to_le_bytes())?;
        self.mapping
            .as_mut()
            .ok_or(StorageError::InvalidRange)?
            .write(
                COMMON_HEADER_LEN + 4,
                &u64::try_from(self.payload_length)
                    .map_err(|_| StorageError::InvalidRange)?
                    .to_le_bytes(),
            )?;
        self.mapping
            .as_mut()
            .ok_or(StorageError::InvalidRange)?
            .write(COMMON_HEADER_LEN + 12, &payload_crc.to_le_bytes())?;
        let mapping = self.mapping.as_ref().ok_or(StorageError::InvalidRange)?;
        fault_injection(self.kind, "before_flush");
        mapping.flush()?;
        fault_injection(self.kind, "after_flush");
        let length = u64::try_from(mapping.len()).map_err(|_| StorageError::InvalidRange)?;
        let digest = sha256_bytes(mapping.read(0, mapping.len())?);
        drop(self.mapping.take());
        fault_injection(self.kind, "before_rename");
        fs::rename(&self.temporary, &self.target)?;
        fault_injection(self.kind, "after_rename");
        sync_parent(self.target.parent().ok_or(StorageError::InvalidRange)?)?;
        let mapping = MappedFile::open(&self.target, self.kind, None)?;
        mapping.first_block(block_kind)?;
        Ok(PublishedFile {
            path: self.target.clone(),
            sha256: digest,
            length,
        })
    }
}

fn fault_injection(kind: FileKind, boundary: &str) {
    let expected = format!("immutable_{}_{}", kind.label().replace('-', "_"), boundary);
    if std::env::var("SROTARA_FAULT_INJECT").as_deref() == Ok(expected.as_str()) {
        std::process::abort();
    }
}

impl Drop for ImmutableFileBuilder {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.temporary);
    }
}

#[cfg(unix)]
fn sync_parent(parent: &Path) -> std::io::Result<()> {
    std::fs::File::open(parent)?.sync_all()
}

#[cfg(not(unix))]
fn sync_parent(_parent: &Path) -> std::io::Result<()> {
    Ok(())
}
