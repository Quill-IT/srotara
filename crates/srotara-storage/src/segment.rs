//! Immutable mmap-native canonical record segments.

use std::path::Path;

use crate::{
    BLOCK_HEADER_LEN, COMMON_HEADER_LEN, FileKind, ImmutableFileBuilder, MappedFile, PublishedFile,
    RecordError, StorageError, checked_slice, parse_record, read_u32, read_u64,
};

const RECORD_BLOCK_KIND: u16 = 3;
const SEGMENT_HEADER_LEN: usize = 64;
const DIRECTORY_ENTRY_LEN: usize = 16;

/// Immutable record-segment failure.
#[derive(Debug, thiserror::Error)]
pub enum RecordSegmentError {
    /// Checked storage operation failed.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// Canonical record failed validation.
    #[error(transparent)]
    Record(#[from] RecordError),
    /// Segment structure is corrupt or builder input is inconsistent.
    #[error("record segment corruption: {0}")]
    Corrupt(&'static str),
}

/// Published record location within a segment payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SegmentRecordRef {
    /// Payload-relative record offset.
    pub record_offset: u64,
    /// Record length.
    pub record_length: u32,
    /// Record ordinal.
    pub record_ordinal: u64,
}

/// Mmap-backed builder for one immutable record generation.
#[derive(Debug)]
pub struct RecordSegmentBuilder {
    builder: ImmutableFileBuilder,
    expected_count: usize,
    inserted_count: usize,
    expected_record_bytes: usize,
    written_record_bytes: usize,
    minimum_document_id: u64,
    maximum_document_id: u64,
    minimum_sequence: u64,
    maximum_sequence: u64,
    directory_offset: usize,
    data_offset: usize,
    data_tail: usize,
}

impl RecordSegmentBuilder {
    /// Creates a segment builder from exact counts/ranges.
    #[allow(clippy::too_many_arguments)]
    pub fn create(
        path: &Path,
        collection_id: [u8; 16],
        schema_version: u32,
        generation: u64,
        record_count: usize,
        aligned_record_bytes: usize,
        minimum_document_id: u64,
        maximum_document_id: u64,
        minimum_sequence: u64,
        maximum_sequence: u64,
    ) -> Result<Self, RecordSegmentError> {
        if record_count == 0
            || minimum_document_id == 0
            || minimum_document_id > maximum_document_id
            || minimum_sequence == 0
            || minimum_sequence > maximum_sequence
        {
            return Err(RecordSegmentError::Corrupt("builder ranges"));
        }
        let directory_offset = SEGMENT_HEADER_LEN;
        let directory_length = record_count
            .checked_mul(DIRECTORY_ENTRY_LEN)
            .ok_or(RecordSegmentError::Corrupt("directory length"))?;
        let data_offset = align8(
            directory_offset
                .checked_add(directory_length)
                .ok_or(RecordSegmentError::Corrupt("data offset"))?,
        )
        .ok_or(RecordSegmentError::Corrupt("data alignment"))?;
        let payload_length = data_offset
            .checked_add(aligned_record_bytes)
            .ok_or(RecordSegmentError::Corrupt("payload length"))?;
        let builder = ImmutableFileBuilder::create(
            path,
            FileKind::Record,
            collection_id,
            schema_version,
            generation,
            payload_length,
        )?;
        Ok(Self {
            builder,
            expected_count: record_count,
            inserted_count: 0,
            expected_record_bytes: aligned_record_bytes,
            written_record_bytes: 0,
            minimum_document_id,
            maximum_document_id,
            minimum_sequence,
            maximum_sequence,
            directory_offset,
            data_offset,
            data_tail: data_offset,
        })
    }

    /// Appends one complete canonical record.
    pub fn append(&mut self, record: &[u8]) -> Result<SegmentRecordRef, RecordSegmentError> {
        if self.inserted_count >= self.expected_count {
            return Err(RecordSegmentError::Corrupt("too many records"));
        }
        let view = parse_record(record)?;
        let metadata = view.metadata();
        if !(self.minimum_document_id..=self.maximum_document_id).contains(&metadata.document_id)
            || !(self.minimum_sequence..=self.maximum_sequence).contains(&metadata.commit_sequence)
        {
            return Err(RecordSegmentError::Corrupt(
                "record outside declared ranges",
            ));
        }
        let aligned = align8(record.len()).ok_or(RecordSegmentError::Corrupt("record length"))?;
        if self
            .written_record_bytes
            .checked_add(aligned)
            .is_none_or(|value| value > self.expected_record_bytes)
        {
            return Err(RecordSegmentError::Corrupt("record byte count"));
        }
        self.builder.write_payload(self.data_tail, record)?;
        let entry_offset = self.directory_offset + self.inserted_count * DIRECTORY_ENTRY_LEN;
        let mut entry = [0_u8; DIRECTORY_ENTRY_LEN];
        entry[0..8].copy_from_slice(
            &u64::try_from(self.data_tail)
                .map_err(|_| RecordSegmentError::Corrupt("record offset"))?
                .to_le_bytes(),
        );
        entry[8..12].copy_from_slice(
            &u32::try_from(record.len())
                .map_err(|_| RecordSegmentError::Corrupt("record length"))?
                .to_le_bytes(),
        );
        entry[12..16].copy_from_slice(&crc32c::crc32c(record).to_le_bytes());
        self.builder.write_payload(entry_offset, &entry)?;
        let result = SegmentRecordRef {
            record_offset: u64::try_from(self.data_tail)
                .map_err(|_| RecordSegmentError::Corrupt("record offset"))?,
            record_length: u32::try_from(record.len())
                .map_err(|_| RecordSegmentError::Corrupt("record length"))?,
            record_ordinal: u64::try_from(self.inserted_count)
                .map_err(|_| RecordSegmentError::Corrupt("record ordinal"))?,
        };
        self.inserted_count += 1;
        self.written_record_bytes += aligned;
        self.data_tail += aligned;
        Ok(result)
    }

    /// Completes and publishes the segment.
    pub fn publish(mut self) -> Result<PublishedFile, RecordSegmentError> {
        if self.inserted_count != self.expected_count
            || self.written_record_bytes != self.expected_record_bytes
        {
            return Err(RecordSegmentError::Corrupt("incomplete record builder"));
        }
        let mut header = [0_u8; SEGMENT_HEADER_LEN];
        header[0..8].copy_from_slice(b"SRTRREC1");
        header[8..16].copy_from_slice(&self.minimum_document_id.to_le_bytes());
        header[16..24].copy_from_slice(&self.maximum_document_id.to_le_bytes());
        header[24..32].copy_from_slice(&self.minimum_sequence.to_le_bytes());
        header[32..40].copy_from_slice(&self.maximum_sequence.to_le_bytes());
        header[40..48].copy_from_slice(
            &u64::try_from(self.directory_offset)
                .map_err(|_| RecordSegmentError::Corrupt("directory offset"))?
                .to_le_bytes(),
        );
        header[48..56].copy_from_slice(
            &u64::try_from(self.expected_count)
                .map_err(|_| RecordSegmentError::Corrupt("record count"))?
                .to_le_bytes(),
        );
        header[56..64].copy_from_slice(
            &u64::try_from(self.data_offset)
                .map_err(|_| RecordSegmentError::Corrupt("data offset"))?
                .to_le_bytes(),
        );
        self.builder.write_payload(0, &header)?;
        Ok(self.builder.publish(RECORD_BLOCK_KIND, 0)?)
    }
}

/// Immutable mapped record segment.
#[derive(Debug)]
pub struct RecordSegment {
    mapping: MappedFile,
    payload_length: usize,
    record_count: usize,
    directory_offset: usize,
    maximum_sequence: u64,
}

impl RecordSegment {
    /// Opens and validates every directory entry and record.
    pub fn open(path: &Path) -> Result<Self, RecordSegmentError> {
        let mapping = MappedFile::open(path, FileKind::Record, None)?;
        let payload = mapping.first_block(RECORD_BLOCK_KIND)?.payload;
        if payload.len() < SEGMENT_HEADER_LEN || &payload[0..8] != b"SRTRREC1" {
            return Err(RecordSegmentError::Corrupt("segment header"));
        }
        let minimum_document_id = read_u64(payload, 8)?;
        let maximum_document_id = read_u64(payload, 16)?;
        let minimum_sequence = read_u64(payload, 24)?;
        let maximum_sequence = read_u64(payload, 32)?;
        let directory_offset = usize_from_u64(read_u64(payload, 40)?)?;
        let record_count = usize_from_u64(read_u64(payload, 48)?)?;
        let data_offset = usize_from_u64(read_u64(payload, 56)?)?;
        if record_count == 0
            || minimum_document_id == 0
            || minimum_document_id > maximum_document_id
            || minimum_sequence == 0
            || minimum_sequence > maximum_sequence
            || data_offset % 8 != 0
        {
            return Err(RecordSegmentError::Corrupt("segment ranges"));
        }
        checked_slice(
            payload,
            directory_offset,
            record_count
                .checked_mul(DIRECTORY_ENTRY_LEN)
                .ok_or(RecordSegmentError::Corrupt("directory length"))?,
        )?;
        let payload_length = payload.len();
        let segment = Self {
            mapping,
            payload_length,
            record_count,
            directory_offset,
            maximum_sequence,
        };
        for ordinal in 0..record_count {
            let record = segment.record(ordinal)?;
            let metadata = record.metadata();
            if !(minimum_document_id..=maximum_document_id).contains(&metadata.document_id)
                || !(minimum_sequence..=maximum_sequence).contains(&metadata.commit_sequence)
            {
                return Err(RecordSegmentError::Corrupt("record outside ranges"));
            }
        }
        Ok(segment)
    }

    /// Record count.
    pub fn record_count(&self) -> usize {
        self.record_count
    }

    /// Mapped file bytes.
    pub fn mapped_bytes(&self) -> usize {
        self.mapping.bytes().len()
    }

    /// Highest commit sequence in the segment.
    pub fn maximum_sequence(&self) -> u64 {
        self.maximum_sequence
    }

    /// Direct record lookup by directory ordinal.
    pub fn record(&self, ordinal: usize) -> Result<crate::RecordView<'_>, RecordSegmentError> {
        if ordinal >= self.record_count {
            return Err(RecordSegmentError::Corrupt("record ordinal"));
        }
        let payload = self.payload()?;
        let entry = checked_slice(
            payload,
            self.directory_offset + ordinal * DIRECTORY_ENTRY_LEN,
            DIRECTORY_ENTRY_LEN,
        )?;
        let offset = usize_from_u64(read_u64(entry, 0)?)?;
        let length = usize::try_from(read_u32(entry, 8)?)
            .map_err(|_| RecordSegmentError::Corrupt("record length"))?;
        let bytes = checked_slice(payload, offset, length)?;
        if read_u32(entry, 12)? != crc32c::crc32c(bytes) {
            return Err(RecordSegmentError::Corrupt("record directory checksum"));
        }
        Ok(parse_record(bytes)?)
    }

    /// Direct record lookup by payload-relative reference.
    pub fn record_at(
        &self,
        offset: u64,
        length: u32,
    ) -> Result<crate::RecordView<'_>, RecordSegmentError> {
        let payload = self.payload()?;
        Ok(parse_record(checked_slice(
            payload,
            usize_from_u64(offset)?,
            usize::try_from(length).map_err(|_| RecordSegmentError::Corrupt("record length"))?,
        )?)?)
    }

    fn payload(&self) -> Result<&[u8], RecordSegmentError> {
        Ok(checked_slice(
            self.mapping.bytes(),
            COMMON_HEADER_LEN + BLOCK_HEADER_LEN,
            self.payload_length,
        )?)
    }
}

fn align8(value: usize) -> Option<usize> {
    value.checked_add(7).map(|candidate| candidate & !7)
}

fn usize_from_u64(value: u64) -> Result<usize, RecordSegmentError> {
    usize::try_from(value).map_err(|_| RecordSegmentError::Corrupt("usize conversion"))
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use crate::{RecordMetadata, encode_record};

    use super::*;

    #[test]
    fn mmap_builder_and_reader_round_trip() {
        let temporary = tempdir().expect("temp");
        let path = temporary.path().join("records.srt");
        let records = (1..=3)
            .map(|sequence| {
                encode_record(
                    RecordMetadata {
                        document_id: sequence,
                        document_version: 1,
                        commit_sequence: sequence,
                        schema_version: 1,
                        effective_expiration_utc_micros: None,
                        tombstone: false,
                    },
                    &[],
                )
                .expect("record")
            })
            .collect::<Vec<_>>();
        let bytes = records.iter().map(|record| record.len()).sum();
        let mut builder = RecordSegmentBuilder::create(&path, [1; 16], 1, 1, 3, bytes, 1, 3, 1, 3)
            .expect("builder");
        for record in &records {
            builder.append(record).expect("append");
        }
        builder.publish().expect("publish");
        let segment = RecordSegment::open(&path).expect("open");
        assert_eq!(segment.record_count(), 3);
        assert_eq!(segment.record(2).expect("record").metadata().document_id, 3);
    }
}
