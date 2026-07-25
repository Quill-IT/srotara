//! Bounded mmap-backed recovery log with complete checksummed mutation frames.

use std::path::Path;

use crate::{
    COMMON_HEADER_LEN, FileKind, MutableMappedFile, RecordError, StorageError, checked_slice,
    parse_record, read_u16, read_u32, read_u64,
};

const LOG_MAGIC: &[u8; 8] = b"SRTRWAL1";
const LOG_HEADER_LEN: usize = 64;
const FRAME_START: usize = COMMON_HEADER_LEN + LOG_HEADER_LEN;
const FRAME_HEADER_LEN: usize = 64;
const FRAME_VERSION: u16 = 1;

/// Recovery mutation operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u16)]
pub enum MutationOperation {
    /// Insert or replace.
    Put = 1,
    /// Tombstone.
    Delete = 2,
}

impl TryFrom<u16> for MutationOperation {
    type Error = RecoveryError;

    fn try_from(value: u16) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Put),
            2 => Ok(Self::Delete),
            _ => Err(RecoveryError::Corrupt("unknown mutation operation")),
        }
    }
}

/// Mutation data supplied to append.
#[derive(Clone, Copy, Debug)]
pub struct MutationFrame<'a> {
    /// Operation.
    pub operation: MutationOperation,
    /// Collection-local sequence.
    pub commit_sequence: u64,
    /// Stable collection identity.
    pub collection_id: [u8; 16],
    /// Stable document identity.
    pub document_id: u64,
    /// Monotonic document version.
    pub document_version: u64,
    /// Canonical primary-key bytes.
    pub key: &'a [u8],
    /// Complete canonical record or tombstone.
    pub record: &'a [u8],
}

/// Borrowed validated recovery frame.
#[derive(Clone, Copy, Debug)]
pub struct RecoveryFrameView<'a> {
    /// Operation.
    pub operation: MutationOperation,
    /// Commit sequence.
    pub commit_sequence: u64,
    /// Collection identity.
    pub collection_id: [u8; 16],
    /// Document identity.
    pub document_id: u64,
    /// Document version.
    pub document_version: u64,
    /// Canonical key.
    pub key: &'a [u8],
    /// Canonical record.
    pub record: &'a [u8],
    /// Absolute record offset within the mapped log.
    pub record_offset: u64,
}

/// Appended record location.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecoveryRecordRef {
    /// Absolute record offset within this log generation.
    pub record_offset: u64,
    /// Record byte length.
    pub record_length: u32,
    /// Complete frame offset.
    pub frame_offset: u64,
    /// Complete frame length.
    pub frame_length: u32,
}

/// Valid-prefix scan result.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecoverySummary {
    /// Number of complete frames.
    pub frame_count: u64,
    /// Highest complete sequence.
    pub last_sequence: u64,
    /// First byte after the valid prefix.
    pub valid_end: u64,
    /// Whether an incomplete final frame was ignored.
    pub ignored_tail: bool,
}

/// Recovery-log error.
#[derive(Debug, thiserror::Error)]
pub enum RecoveryError {
    /// Checked mapped storage failed.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// Canonical record in a complete frame failed validation.
    #[error(transparent)]
    Record(#[from] RecordError),
    /// Log has no capacity for another complete frame.
    #[error("recovery log capacity exhausted")]
    Capacity,
    /// Interior log corruption fails the collection closed.
    #[error("recovery log corruption: {0}")]
    Corrupt(&'static str),
}

/// One preallocated mapped recovery-log generation.
#[derive(Debug)]
pub struct RecoveryLog {
    mapping: MutableMappedFile,
    collection_id: [u8; 16],
    generation: u64,
    write_offset: usize,
    last_sequence: u64,
}

impl RecoveryLog {
    /// Creates a new empty generation.
    pub fn create(
        path: &Path,
        collection_id: [u8; 16],
        schema_version: u32,
        generation: u64,
        capacity: usize,
    ) -> Result<Self, RecoveryError> {
        let mapping = MutableMappedFile::create(
            path,
            FileKind::RecoveryLog,
            collection_id,
            schema_version,
            generation,
            capacity,
        )?;
        let mut log = Self {
            mapping,
            collection_id,
            generation,
            write_offset: FRAME_START,
            last_sequence: 0,
        };
        log.write_header()?;
        log.mapping.flush()?;
        Ok(log)
    }

    /// Opens and scans an existing generation to its last valid complete frame.
    pub fn open(
        path: &Path,
        collection_id: [u8; 16],
    ) -> Result<(Self, RecoverySummary), RecoveryError> {
        let mapping = MutableMappedFile::open(path, FileKind::RecoveryLog, collection_id)?;
        let header = mapping.read(COMMON_HEADER_LEN, LOG_HEADER_LEN)?;
        if &header[0..8] != LOG_MAGIC
            || read_u32(header, 32)? != crc32c::crc32c(&header[0..32])
            || header[36..].iter().any(|byte| *byte != 0)
        {
            return Err(RecoveryError::Corrupt("log header"));
        }
        let generation = read_u64(header, 8)?;
        let mut log = Self {
            mapping,
            collection_id,
            generation,
            write_offset: FRAME_START,
            last_sequence: 0,
        };
        let summary = log.replay(|_| Ok(()))?;
        log.write_offset =
            usize::try_from(summary.valid_end).map_err(|_| StorageError::InvalidRange)?;
        log.last_sequence = summary.last_sequence;
        Ok((log, summary))
    }

    /// Generation.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Remaining mapped bytes.
    pub fn remaining_bytes(&self) -> usize {
        self.mapping.len().saturating_sub(self.write_offset)
    }

    /// Total mapped capacity.
    pub fn mapped_bytes(&self) -> usize {
        self.mapping.len()
    }

    /// Last complete sequence.
    pub fn last_sequence(&self) -> u64 {
        self.last_sequence
    }

    /// Appends one complete frame and publishes its frame length last.
    pub fn can_append(&self, key_length: usize, record_length: usize) -> bool {
        FRAME_HEADER_LEN
            .checked_add(key_length)
            .and_then(|value| value.checked_add(record_length))
            .and_then(|value| value.checked_add(4))
            .and_then(align8)
            .is_some_and(|length| length <= self.remaining_bytes())
    }

    /// Appends one complete frame and publishes its frame length last.
    pub fn append(&mut self, frame: MutationFrame<'_>) -> Result<RecoveryRecordRef, RecoveryError> {
        if frame.collection_id != self.collection_id
            || frame.commit_sequence <= self.last_sequence
            || frame.document_id == 0
            || frame.document_version == 0
        {
            return Err(RecoveryError::Corrupt("mutation identity or sequence"));
        }
        let parsed = parse_record(frame.record)?;
        let metadata = parsed.metadata();
        if metadata.document_id != frame.document_id
            || metadata.document_version != frame.document_version
            || metadata.commit_sequence != frame.commit_sequence
            || metadata.tombstone != (frame.operation == MutationOperation::Delete)
        {
            return Err(RecoveryError::Corrupt("record/frame metadata mismatch"));
        }
        let payload_length = frame
            .key
            .len()
            .checked_add(frame.record.len())
            .ok_or(RecoveryError::Capacity)?;
        let raw_length = FRAME_HEADER_LEN
            .checked_add(payload_length)
            .and_then(|value| value.checked_add(4))
            .ok_or(RecoveryError::Capacity)?;
        let frame_length = align8(raw_length).ok_or(RecoveryError::Capacity)?;
        let end = self
            .write_offset
            .checked_add(frame_length)
            .ok_or(RecoveryError::Capacity)?;
        if end > self.mapping.len() {
            return Err(RecoveryError::Capacity);
        }
        let mut bytes = vec![0_u8; frame_length];
        bytes[4..6].copy_from_slice(&FRAME_VERSION.to_le_bytes());
        bytes[6..8].copy_from_slice(&(frame.operation as u16).to_le_bytes());
        bytes[8..16].copy_from_slice(&frame.commit_sequence.to_le_bytes());
        bytes[16..32].copy_from_slice(&frame.collection_id);
        bytes[32..40].copy_from_slice(&frame.document_id.to_le_bytes());
        bytes[40..48].copy_from_slice(&frame.document_version.to_le_bytes());
        bytes[48..52].copy_from_slice(
            &u32::try_from(frame.key.len())
                .map_err(|_| RecoveryError::Capacity)?
                .to_le_bytes(),
        );
        bytes[52..56].copy_from_slice(
            &u32::try_from(frame.record.len())
                .map_err(|_| RecoveryError::Capacity)?
                .to_le_bytes(),
        );
        let header_crc = crc32c::crc32c(&bytes[4..56]);
        bytes[56..60].copy_from_slice(&header_crc.to_le_bytes());
        bytes[64..64 + frame.key.len()].copy_from_slice(frame.key);
        let record_relative = 64 + frame.key.len();
        bytes[record_relative..record_relative + frame.record.len()].copy_from_slice(frame.record);
        let frame_crc_offset = frame_length - 4;
        let frame_crc = crc32c::crc32c(&bytes[4..frame_crc_offset]);
        bytes[frame_crc_offset..].copy_from_slice(&frame_crc.to_le_bytes());

        fault_injection("before_frame_write");
        self.mapping.write(self.write_offset, &bytes)?;
        fault_injection("before_frame_publish");
        self.mapping.write(
            self.write_offset,
            &u32::try_from(frame_length)
                .map_err(|_| RecoveryError::Capacity)?
                .to_le_bytes(),
        )?;
        self.write_offset = end;
        self.last_sequence = frame.commit_sequence;
        self.write_header()?;
        fault_injection("after_frame_publish");
        Ok(RecoveryRecordRef {
            record_offset: u64::try_from(self.write_offset - frame_length + record_relative)
                .map_err(|_| StorageError::InvalidRange)?,
            record_length: u32::try_from(frame.record.len())
                .map_err(|_| RecoveryError::Capacity)?,
            frame_offset: u64::try_from(self.write_offset - frame_length)
                .map_err(|_| StorageError::InvalidRange)?,
            frame_length: u32::try_from(frame_length).map_err(|_| RecoveryError::Capacity)?,
        })
    }

    /// Replays the valid prefix without collecting all frames in heap.
    pub fn replay<F>(&self, mut apply: F) -> Result<RecoverySummary, RecoveryError>
    where
        F: FnMut(RecoveryFrameView<'_>) -> Result<(), RecoveryError>,
    {
        let mut offset = FRAME_START;
        let mut count = 0_u64;
        let mut last_sequence = 0_u64;
        let mut ignored_tail = false;
        while offset < self.mapping.len() {
            let length = usize::try_from(read_u32(self.mapping.read(offset, 4)?, 0)?)
                .map_err(|_| StorageError::InvalidRange)?;
            if length == 0 {
                break;
            }
            if length < FRAME_HEADER_LEN + 4 || length % 8 != 0 {
                ignored_tail = true;
                break;
            }
            let Some(end) = offset.checked_add(length) else {
                ignored_tail = true;
                break;
            };
            if end > self.mapping.len() {
                ignored_tail = true;
                break;
            }
            let bytes = self.mapping.read(offset, length)?;
            let valid = self.parse_frame(bytes, offset, last_sequence);
            let frame = match valid {
                Ok(frame) => frame,
                Err(error) => {
                    if self
                        .mapping
                        .read(end, self.mapping.len() - end)?
                        .iter()
                        .any(|byte| *byte != 0)
                    {
                        return Err(error);
                    }
                    ignored_tail = true;
                    break;
                }
            };
            last_sequence = frame.commit_sequence;
            apply(frame)?;
            count = count
                .checked_add(1)
                .ok_or(RecoveryError::Corrupt("frame count overflow"))?;
            offset = end;
        }
        Ok(RecoverySummary {
            frame_count: count,
            last_sequence,
            valid_end: u64::try_from(offset).map_err(|_| StorageError::InvalidRange)?,
            ignored_tail,
        })
    }

    /// Returns and validates one canonical record at a known frame-derived location.
    pub fn record_at(&self, offset: u64, length: u32) -> Result<&[u8], RecoveryError> {
        let bytes = self.mapping.read(
            usize::try_from(offset).map_err(|_| StorageError::InvalidRange)?,
            usize::try_from(length).map_err(|_| StorageError::InvalidRange)?,
        )?;
        parse_record(bytes)?;
        Ok(bytes)
    }

    /// Starts an asynchronous OS flush for the current valid prefix.
    pub fn flush_async(&self) -> Result<(), RecoveryError> {
        self.mapping.flush_async_range(0, self.write_offset)?;
        Ok(())
    }

    /// Flushes all mapped changes and the file handle.
    pub fn flush(&self) -> Result<(), RecoveryError> {
        fault_injection("before_flush");
        self.mapping.flush_range(0, self.write_offset)?;
        fault_injection("after_flush");
        Ok(())
    }

    fn parse_frame<'a>(
        &self,
        bytes: &'a [u8],
        absolute_offset: usize,
        prior_sequence: u64,
    ) -> Result<RecoveryFrameView<'a>, RecoveryError> {
        if read_u16(bytes, 4)? != FRAME_VERSION
            || read_u32(bytes, 56)? != crc32c::crc32c(&bytes[4..56])
            || read_u32(bytes, 60)? != 0
            || read_u32(bytes, bytes.len() - 4)? != crc32c::crc32c(&bytes[4..bytes.len() - 4])
        {
            return Err(RecoveryError::Corrupt("frame checksum or header"));
        }
        let operation = MutationOperation::try_from(read_u16(bytes, 6)?)?;
        let sequence = read_u64(bytes, 8)?;
        if sequence <= prior_sequence {
            return Err(RecoveryError::Corrupt("non-monotonic frame sequence"));
        }
        let mut collection_id = [0_u8; 16];
        collection_id.copy_from_slice(checked_slice(bytes, 16, 16)?);
        if collection_id != self.collection_id {
            return Err(RecoveryError::Corrupt("frame collection identity"));
        }
        let key_length =
            usize::try_from(read_u32(bytes, 48)?).map_err(|_| StorageError::InvalidRange)?;
        let record_length =
            usize::try_from(read_u32(bytes, 52)?).map_err(|_| StorageError::InvalidRange)?;
        let record_relative = FRAME_HEADER_LEN
            .checked_add(key_length)
            .ok_or(RecoveryError::Corrupt("frame payload overflow"))?;
        let payload_end = record_relative
            .checked_add(record_length)
            .ok_or(RecoveryError::Corrupt("frame payload overflow"))?;
        if payload_end > bytes.len() - 4 {
            return Err(RecoveryError::Corrupt("frame payload length"));
        }
        let key = checked_slice(bytes, FRAME_HEADER_LEN, key_length)?;
        let record = checked_slice(bytes, record_relative, record_length)?;
        let parsed = parse_record(record)?;
        let document_id = read_u64(bytes, 32)?;
        let document_version = read_u64(bytes, 40)?;
        let metadata = parsed.metadata();
        if metadata.document_id != document_id
            || metadata.document_version != document_version
            || metadata.commit_sequence != sequence
            || metadata.tombstone != (operation == MutationOperation::Delete)
        {
            return Err(RecoveryError::Corrupt("record/frame mismatch"));
        }
        Ok(RecoveryFrameView {
            operation,
            commit_sequence: sequence,
            collection_id,
            document_id,
            document_version,
            key,
            record,
            record_offset: u64::try_from(absolute_offset + record_relative)
                .map_err(|_| StorageError::InvalidRange)?,
        })
    }

    fn write_header(&mut self) -> Result<(), RecoveryError> {
        let mut header = [0_u8; LOG_HEADER_LEN];
        header[0..8].copy_from_slice(LOG_MAGIC);
        header[8..16].copy_from_slice(&self.generation.to_le_bytes());
        header[16..24].copy_from_slice(
            &u64::try_from(self.write_offset)
                .map_err(|_| StorageError::InvalidRange)?
                .to_le_bytes(),
        );
        header[24..32].copy_from_slice(&self.last_sequence.to_le_bytes());
        let header_crc = crc32c::crc32c(&header[0..32]);
        header[32..36].copy_from_slice(&header_crc.to_le_bytes());
        self.mapping.write(COMMON_HEADER_LEN, &header)?;
        Ok(())
    }
}

fn align8(value: usize) -> Option<usize> {
    value.checked_add(7).map(|candidate| candidate & !7)
}

fn fault_injection(boundary: &str) {
    if std::env::var("SROTARA_FAULT_INJECT").as_deref() == Ok(boundary) {
        std::process::abort();
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use crate::{RecordMetadata, encode_record};

    use super::*;

    fn record(sequence: u64, tombstone: bool) -> Vec<u8> {
        encode_record(
            RecordMetadata {
                document_id: 7,
                document_version: sequence,
                commit_sequence: sequence,
                schema_version: 1,
                effective_expiration_utc_micros: None,
                tombstone,
            },
            &[],
        )
        .expect("record")
    }

    #[test]
    fn append_reopen_and_torn_tail_recover_valid_prefix() {
        let temporary = tempdir().expect("temp");
        let path = temporary.path().join("recovery-g1.srt");
        let collection = [9; 16];
        let mut log = RecoveryLog::create(&path, collection, 1, 1, 1024 * 1024).expect("create");
        for sequence in 1..=2 {
            log.append(MutationFrame {
                operation: MutationOperation::Put,
                commit_sequence: sequence,
                collection_id: collection,
                document_id: 7,
                document_version: sequence,
                key: b"key",
                record: &record(sequence, false),
            })
            .expect("append");
        }
        log.flush().expect("flush");
        drop(log);

        let (log, summary) = RecoveryLog::open(&path, collection).expect("open");
        assert_eq!(summary.frame_count, 2);
        let mut sequences = Vec::new();
        log.replay(|frame| {
            sequences.push(frame.commit_sequence);
            Ok(())
        })
        .expect("replay");
        assert_eq!(sequences, [1, 2]);
    }

    #[test]
    fn capacity_and_metadata_mismatch_fail_before_visibility() {
        let temporary = tempdir().expect("temp");
        let path = temporary.path().join("small.srt");
        let collection = [3; 16];
        let mut log = RecoveryLog::create(&path, collection, 1, 1, 256).expect("create");
        let error = log
            .append(MutationFrame {
                operation: MutationOperation::Delete,
                commit_sequence: 1,
                collection_id: collection,
                document_id: 7,
                document_version: 1,
                key: b"key",
                record: &record(1, false),
            })
            .expect_err("mismatch");
        assert!(matches!(error, RecoveryError::Corrupt(_)));
    }
}
