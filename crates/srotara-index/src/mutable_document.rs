//! Mmap-native current-generation document-ID lookup.

use std::path::Path;

use srotara_storage::{FileKind, MutableMappedFile, read_u16, read_u32, read_u64};

use crate::{PrimaryEntry, PrimaryError, PrimaryRecordRef};

const HEADER_OFFSET: usize = 64;
const HEADER_LEN: usize = 128;
const HEADER_MAGIC: &[u8; 8] = b"SRTRDDL1";
const SLOT_LEN: usize = 80;
const OCCUPIED: u32 = 1;
const TOMBSTONE: u32 = 2;
const MAX_PROBES: usize = 64;
const MAX_LOAD_NUMERATOR: u64 = 7;
const MAX_LOAD_DENOMINATOR: u64 = 10;

/// Bounded open-addressed lookup from stable document ID to current recovery reference.
#[derive(Debug)]
pub struct MutableDocumentDelta {
    mapping: MutableMappedFile,
    slot_count: usize,
    entry_count: u64,
}

impl MutableDocumentDelta {
    /// Creates an empty document delta.
    pub fn create(
        path: &Path,
        collection_id: [u8; 16],
        schema_version: u32,
        generation: u64,
        capacity: usize,
    ) -> Result<Self, PrimaryError> {
        if capacity < 64 * 1024 {
            return Err(PrimaryError::Capacity);
        }
        let available = capacity
            .checked_sub(HEADER_OFFSET + HEADER_LEN)
            .ok_or(PrimaryError::Capacity)?;
        let slot_count = floor_power_of_two(available / SLOT_LEN).max(64);
        if HEADER_OFFSET + HEADER_LEN + slot_count * SLOT_LEN > capacity {
            return Err(PrimaryError::Capacity);
        }
        let mapping = MutableMappedFile::create(
            path,
            FileKind::MutableDelta,
            collection_id,
            schema_version,
            generation,
            capacity,
        )?;
        let mut delta = Self {
            mapping,
            slot_count,
            entry_count: 0,
        };
        delta.write_header()?;
        delta.mapping.flush()?;
        Ok(delta)
    }

    /// Preflights lookup-table load and probe bounds.
    pub fn can_upsert(&self, document_id: u64) -> Result<(), PrimaryError> {
        match self.find(document_id)? {
            Search::Found(_) => Ok(()),
            Search::Empty(_, _) => {
                let next = self
                    .entry_count
                    .checked_add(1)
                    .ok_or(PrimaryError::Capacity)?;
                if next * MAX_LOAD_DENOMINATOR
                    > u64::try_from(self.slot_count).map_err(|_| PrimaryError::Capacity)?
                        * MAX_LOAD_NUMERATOR
                {
                    Err(PrimaryError::Capacity)
                } else {
                    Ok(())
                }
            }
        }
    }

    /// Inserts or replaces one current document reference.
    pub fn upsert(&mut self, entry: PrimaryEntry) -> Result<(), PrimaryError> {
        if entry.document_id == 0 {
            return Err(PrimaryError::Corrupt("document delta identity"));
        }
        self.can_upsert(entry.document_id)?;
        let (index, distance, new) = match self.find(entry.document_id)? {
            Search::Found(index) => {
                let existing = decode(self.slot(index)?)?;
                if entry.record.document_version <= existing.record.document_version {
                    return Err(PrimaryError::Corrupt("document delta version"));
                }
                (index, usize::from(read_u16(self.slot(index)?, 60)?), false)
            }
            Search::Empty(index, distance) => (index, distance, true),
        };
        let mut slot = [0_u8; SLOT_LEN];
        slot[0..8].copy_from_slice(&entry.document_id.to_le_bytes());
        slot[8..16].copy_from_slice(&entry.record.file_generation.to_le_bytes());
        slot[16..24].copy_from_slice(&entry.record.record_offset.to_le_bytes());
        slot[24..28].copy_from_slice(&entry.record.record_length.to_le_bytes());
        slot[28..32].copy_from_slice(&entry.record.schema_version.to_le_bytes());
        slot[32..40].copy_from_slice(&entry.record.document_version.to_le_bytes());
        slot[40..48].copy_from_slice(&entry.record.commit_sequence.to_le_bytes());
        slot[48..56].copy_from_slice(
            &entry
                .record
                .effective_expiration_utc_micros
                .unwrap_or(i64::MAX)
                .to_le_bytes(),
        );
        let flags = OCCUPIED | if entry.record.tombstone { TOMBSTONE } else { 0 };
        slot[56..60].copy_from_slice(&flags.to_le_bytes());
        slot[60..62].copy_from_slice(
            &u16::try_from(distance)
                .map_err(|_| PrimaryError::Capacity)?
                .to_le_bytes(),
        );
        let checksum = crc32c::crc32c(&slot[0..64]);
        slot[64..68].copy_from_slice(&checksum.to_le_bytes());
        self.mapping
            .write(HEADER_OFFSET + HEADER_LEN + index * SLOT_LEN, &slot)?;
        if new {
            self.entry_count = self.entry_count.saturating_add(1);
        }
        self.write_header()?;
        Ok(())
    }

    /// Resolves a stable document ID.
    pub fn lookup(&self, document_id: u64) -> Result<Option<PrimaryEntry>, PrimaryError> {
        match self.find(document_id)? {
            Search::Found(index) => decode(self.slot(index)?).map(Some),
            Search::Empty(_, _) => Ok(None),
        }
    }

    /// Visits every current document reference.
    pub fn for_each<F>(&self, mut apply: F) -> Result<(), PrimaryError>
    where
        F: FnMut(PrimaryEntry) -> Result<(), PrimaryError>,
    {
        for index in 0..self.slot_count {
            let slot = self.slot(index)?;
            if read_u32(slot, 56)? & OCCUPIED != 0 {
                apply(decode(slot)?)?;
            }
        }
        Ok(())
    }

    /// Mapped capacity.
    pub fn mapped_bytes(&self) -> usize {
        self.mapping.len()
    }

    /// Flushes current references.
    pub fn flush(&self) -> Result<(), PrimaryError> {
        self.mapping.flush()?;
        Ok(())
    }

    fn find(&self, document_id: u64) -> Result<Search, PrimaryError> {
        if document_id == 0 {
            return Err(PrimaryError::Corrupt("document delta identity"));
        }
        let fingerprint = mix_document_id(document_id);
        let initial = usize::try_from(fingerprint & (self.slot_count as u64 - 1))
            .map_err(|_| PrimaryError::Corrupt("document delta slot"))?;
        for distance in 0..MAX_PROBES.min(self.slot_count) {
            let index = (initial + distance) & (self.slot_count - 1);
            let slot = self.slot(index)?;
            if read_u32(slot, 56)? & OCCUPIED == 0 {
                return Ok(Search::Empty(index, distance));
            }
            validate_slot(slot)?;
            if read_u64(slot, 0)? == document_id {
                return Ok(Search::Found(index));
            }
        }
        Err(PrimaryError::Capacity)
    }

    fn slot(&self, index: usize) -> Result<&[u8], PrimaryError> {
        Ok(self
            .mapping
            .read(HEADER_OFFSET + HEADER_LEN + index * SLOT_LEN, SLOT_LEN)?)
    }

    fn write_header(&mut self) -> Result<(), PrimaryError> {
        let mut header = [0_u8; HEADER_LEN];
        header[0..8].copy_from_slice(HEADER_MAGIC);
        header[8..16].copy_from_slice(
            &u64::try_from(self.slot_count)
                .map_err(|_| PrimaryError::Capacity)?
                .to_le_bytes(),
        );
        header[16..24].copy_from_slice(&self.entry_count.to_le_bytes());
        let checksum = crc32c::crc32c(&header[0..24]);
        header[24..28].copy_from_slice(&checksum.to_le_bytes());
        self.mapping.write(HEADER_OFFSET, &header)?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
enum Search {
    Found(usize),
    Empty(usize, usize),
}

fn decode(slot: &[u8]) -> Result<PrimaryEntry, PrimaryError> {
    validate_slot(slot)?;
    Ok(PrimaryEntry {
        document_id: read_u64(slot, 0)?,
        record: PrimaryRecordRef {
            file_generation: read_u64(slot, 8)?,
            record_offset: read_u64(slot, 16)?,
            record_length: read_u32(slot, 24)?,
            schema_version: read_u32(slot, 28)?,
            document_version: read_u64(slot, 32)?,
            commit_sequence: read_u64(slot, 40)?,
            effective_expiration_utc_micros: match i64::from_le_bytes(
                slot[48..56]
                    .try_into()
                    .map_err(|_| PrimaryError::Corrupt("document expiration"))?,
            ) {
                i64::MAX => None,
                value => Some(value),
            },
            tombstone: read_u32(slot, 56)? & TOMBSTONE != 0,
        },
    })
}

fn validate_slot(slot: &[u8]) -> Result<(), PrimaryError> {
    if read_u32(slot, 56)? & OCCUPIED == 0
        || read_u32(slot, 64)? != crc32c::crc32c(&slot[0..64])
        || slot[62..64].iter().any(|byte| *byte != 0)
        || slot[68..].iter().any(|byte| *byte != 0)
    {
        Err(PrimaryError::Corrupt("document delta slot"))
    } else {
        Ok(())
    }
}

fn mix_document_id(mut value: u64) -> u64 {
    value ^= value >> 30;
    value = value.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value ^= value >> 27;
    value = value.wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn floor_power_of_two(value: usize) -> usize {
    if value == 0 {
        0
    } else {
        1_usize << (usize::BITS - 1 - value.leading_zeros())
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    fn entry(document_id: u64, version: u64) -> PrimaryEntry {
        PrimaryEntry {
            document_id,
            record: PrimaryRecordRef {
                file_generation: 1,
                record_offset: document_id * 128,
                record_length: 88,
                schema_version: 1,
                document_version: version,
                commit_sequence: version,
                effective_expiration_utc_micros: None,
                tombstone: false,
            },
        }
    }

    #[test]
    fn direct_current_document_lookup_replaces_by_version() {
        let root = tempdir().expect("root");
        let mut delta = MutableDocumentDelta::create(
            &root.path().join("documents.srt"),
            [3; 16],
            1,
            1,
            64 * 1024,
        )
        .expect("create");
        delta.upsert(entry(42, 1)).expect("insert");
        delta.upsert(entry(42, 2)).expect("replace");
        assert_eq!(
            delta
                .lookup(42)
                .expect("lookup")
                .expect("entry")
                .record
                .document_version,
            2
        );
        assert!(delta.lookup(43).expect("missing").is_none());
    }
}
