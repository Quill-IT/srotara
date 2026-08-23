//! Mmap-native primary-index and document-table structures.

mod equality;
mod mutable_document;
mod mutable_equality;
mod range;

pub use equality::{
    EqualityBuilder, EqualityError, EqualityIndex, EqualityPostingCursor, EqualityTerm,
    PostingRepresentation, PublishedEquality,
};
pub use mutable_document::{MutableDocumentDelta, MutableDocumentPostingCursor};
pub use mutable_equality::{MutableEqualityDelta, MutableEqualityPostingCursor};
pub use range::{
    MutableRangeDelta, MutableRangePostingCursor, RangeBound, RangeBuilder, RangeEntry, RangeError,
    RangeIndex, RangePostingCursor, RangeTerm,
};

use std::path::Path;

use sha2::{Digest, Sha256};
use srotara_storage::{
    BLOCK_HEADER_LEN, COMMON_HEADER_LEN, FileKind, ImmutableFileBuilder, MappedFile,
    MutableMappedFile, PublishedFile, StorageError, checked_slice, read_u16, read_u32, read_u64,
};
use xxhash_rust::xxh3::xxh3_64_with_seed;

const DELTA_HEADER_OFFSET: usize = 64;
const DELTA_HEADER_LEN: usize = 128;
const DELTA_SLOT_LEN: usize = 96;
const DELTA_MAGIC: &[u8; 8] = b"SRTRPDL1";
const IMMUTABLE_HEADER_LEN: usize = 72;
const IMMUTABLE_SLOT_LEN: usize = 32;
const PRIMARY_BLOCK_KIND: u16 = 4;
const DOCUMENT_BLOCK_KIND: u16 = 5;
const DOCUMENT_HEADER_LEN: usize = 32;
const DOCUMENT_ENTRY_LEN: usize = 32;
const OCCUPIED: u32 = 1;
const TOMBSTONE: u32 = 2;
const MAX_PROBES: usize = 64;
const MAX_LOAD_NUMERATOR: u64 = 7;
const MAX_LOAD_DENOMINATOR: u64 = 10;

/// Current implementation milestone for diagnostics.
pub const PHASE_STATUS: &str = "phase-2-primary-v1";

/// Current authoritative record reference.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PrimaryRecordRef {
    /// Recovery/record generation.
    pub file_generation: u64,
    /// Absolute record offset.
    pub record_offset: u64,
    /// Record byte length.
    pub record_length: u32,
    /// Schema version.
    pub schema_version: u32,
    /// Document version.
    pub document_version: u64,
    /// Commit sequence.
    pub commit_sequence: u64,
    /// Absolute expiration, if any.
    pub effective_expiration_utc_micros: Option<i64>,
    /// Delete marker.
    pub tombstone: bool,
}

/// Resolved primary entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PrimaryEntry {
    /// Stable document identity.
    pub document_id: u64,
    /// Current reference.
    pub record: PrimaryRecordRef,
}

/// Primary-index failure.
#[derive(Debug, thiserror::Error)]
pub enum PrimaryError {
    /// Checked mmap/storage failure.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// Mutable table must seal/grow before this operation can continue.
    #[error("primary delta capacity or probe bound reached")]
    Capacity,
    /// Invalid/corrupt primary format.
    #[error("primary index corruption: {0}")]
    Corrupt(&'static str),
}

/// Bounded mutable mmap open-addressed primary delta.
#[derive(Debug)]
pub struct MutablePrimaryDelta {
    mapping: MutableMappedFile,
    seed: u64,
    slot_count: usize,
    entry_count: u64,
    key_tail: usize,
    next_document_id: u64,
    last_sequence: u64,
}

impl MutablePrimaryDelta {
    /// Creates an empty bounded delta.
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
            .checked_sub(DELTA_HEADER_OFFSET + DELTA_HEADER_LEN)
            .ok_or(PrimaryError::Capacity)?;
        let target_slots = (available / 4) / DELTA_SLOT_LEN;
        let slot_count = floor_power_of_two(target_slots).max(64);
        let key_tail = DELTA_HEADER_OFFSET + DELTA_HEADER_LEN + slot_count * DELTA_SLOT_LEN;
        if key_tail >= capacity {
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
            seed: primary_seed(collection_id),
            slot_count,
            entry_count: 0,
            key_tail,
            next_document_id: 1,
            last_sequence: 0,
        };
        delta.write_header()?;
        delta.mapping.flush()?;
        Ok(delta)
    }

    /// Opens and validates an existing delta. Recovery normally rebuilds instead.
    pub fn open(path: &Path, collection_id: [u8; 16]) -> Result<Self, PrimaryError> {
        let mapping = MutableMappedFile::open(path, FileKind::MutableDelta, collection_id)?;
        let header = mapping.read(DELTA_HEADER_OFFSET, DELTA_HEADER_LEN)?;
        if &header[0..8] != DELTA_MAGIC
            || read_u32(header, 56)? != crc32c::crc32c(&header[0..56])
            || header[60..].iter().any(|byte| *byte != 0)
        {
            return Err(PrimaryError::Corrupt("mutable header"));
        }
        let slot_count = usize_from_u64(read_u64(header, 16)?)?;
        if !slot_count.is_power_of_two() || slot_count < 64 {
            return Err(PrimaryError::Corrupt("slot count"));
        }
        let delta = Self {
            seed: read_u64(header, 8)?,
            slot_count,
            entry_count: read_u64(header, 24)?,
            key_tail: usize_from_u64(read_u64(header, 32)?)?,
            next_document_id: read_u64(header, 40)?,
            last_sequence: read_u64(header, 48)?,
            mapping,
        };
        delta.validate_all()?;
        Ok(delta)
    }

    /// Number of distinct keys including current tombstones.
    pub fn entry_count(&self) -> u64 {
        self.entry_count
    }

    /// Next never-reused document ID.
    pub fn next_document_id(&self) -> u64 {
        self.next_document_id
    }

    /// Highest applied sequence.
    pub fn last_sequence(&self) -> u64 {
        self.last_sequence
    }

    /// Mapped capacity.
    pub fn mapped_bytes(&self) -> usize {
        self.mapping.len()
    }

    /// Exact canonical key bytes currently stored.
    pub fn key_bytes_used(&self) -> Result<usize, PrimaryError> {
        let key_region_start =
            DELTA_HEADER_OFFSET + DELTA_HEADER_LEN + self.slot_count * DELTA_SLOT_LEN;
        self.key_tail
            .checked_sub(key_region_start)
            .ok_or(PrimaryError::Corrupt("key region bounds"))
    }

    /// Looks up a canonical key with full-byte verification.
    pub fn lookup(&self, key: &[u8]) -> Result<Option<PrimaryEntry>, PrimaryError> {
        let fingerprint = xxh3_64_with_seed(key, self.seed);
        let initial = usize::try_from(fingerprint & (self.slot_count as u64 - 1))
            .map_err(|_| PrimaryError::Corrupt("slot conversion"))?;
        for distance in 0..MAX_PROBES.min(self.slot_count) {
            let slot = self.slot((initial + distance) & (self.slot_count - 1))?;
            let flags = read_u32(slot, 28)?;
            if flags & OCCUPIED == 0 {
                return Ok(None);
            }
            if read_u64(slot, 0)? == fingerprint && self.slot_key(slot)? == key {
                return Ok(Some(decode_delta_entry(slot)?));
            }
        }
        Ok(None)
    }

    /// Preflights load, probe, and key-region capacity without changing state.
    pub fn can_upsert(&self, key: &[u8]) -> Result<(), PrimaryError> {
        if key.is_empty() {
            return Err(PrimaryError::Corrupt("empty key"));
        }
        let fingerprint = xxh3_64_with_seed(key, self.seed);
        let initial = usize::try_from(fingerprint & (self.slot_count as u64 - 1))
            .map_err(|_| PrimaryError::Corrupt("slot conversion"))?;
        for distance in 0..MAX_PROBES.min(self.slot_count) {
            let slot = self.slot((initial + distance) & (self.slot_count - 1))?;
            let flags = read_u32(slot, 28)?;
            if flags & OCCUPIED == 0 {
                let next = self
                    .entry_count
                    .checked_add(1)
                    .ok_or(PrimaryError::Capacity)?;
                if next * MAX_LOAD_DENOMINATOR
                    > u64::try_from(self.slot_count).map_err(|_| PrimaryError::Capacity)?
                        * MAX_LOAD_NUMERATOR
                    || self
                        .key_tail
                        .checked_add(key.len())
                        .is_none_or(|end| end > self.mapping.len())
                {
                    return Err(PrimaryError::Capacity);
                }
                return Ok(());
            }
            if read_u64(slot, 0)? == fingerprint && self.slot_key(slot)? == key {
                return Ok(());
            }
        }
        Err(PrimaryError::Capacity)
    }

    /// Inserts/replaces/tombstones one key. The caller supplies stable identity/version metadata.
    pub fn upsert(
        &mut self,
        key: &[u8],
        document_id: u64,
        record: PrimaryRecordRef,
    ) -> Result<bool, PrimaryError> {
        if key.is_empty()
            || document_id == 0
            || record.document_version == 0
            || record.commit_sequence <= self.last_sequence
        {
            return Err(PrimaryError::Corrupt("upsert identity or sequence"));
        }
        let fingerprint = xxh3_64_with_seed(key, self.seed);
        let initial = usize::try_from(fingerprint & (self.slot_count as u64 - 1))
            .map_err(|_| PrimaryError::Corrupt("slot conversion"))?;
        let mut empty = None;
        for distance in 0..MAX_PROBES.min(self.slot_count) {
            let index = (initial + distance) & (self.slot_count - 1);
            let slot = self.slot(index)?;
            let flags = read_u32(slot, 28)?;
            if flags & OCCUPIED == 0 {
                empty = Some((index, distance));
                break;
            }
            if read_u64(slot, 0)? == fingerprint && self.slot_key(slot)? == key {
                let existing = decode_delta_entry(slot)?;
                if existing.document_id != document_id
                    || record.document_version <= existing.record.document_version
                {
                    return Err(PrimaryError::Corrupt("stable document identity/version"));
                }
                self.write_slot_reference(
                    index,
                    fingerprint,
                    existing_key_location(slot)?,
                    document_id,
                    record,
                )?;
                self.last_sequence = record.commit_sequence;
                self.next_document_id = self.next_document_id.max(document_id.saturating_add(1));
                self.write_header()?;
                return Ok(true);
            }
        }
        let (index, distance) = empty.ok_or(PrimaryError::Capacity)?;
        let next_count = self
            .entry_count
            .checked_add(1)
            .ok_or(PrimaryError::Capacity)?;
        if next_count * MAX_LOAD_DENOMINATOR
            > u64::try_from(self.slot_count).map_err(|_| PrimaryError::Capacity)?
                * MAX_LOAD_NUMERATOR
        {
            return Err(PrimaryError::Capacity);
        }
        let key_end = self
            .key_tail
            .checked_add(key.len())
            .ok_or(PrimaryError::Capacity)?;
        if key_end > self.mapping.len() {
            return Err(PrimaryError::Capacity);
        }
        let key_offset = self.key_tail;
        self.mapping.write(key_offset, key)?;
        self.write_slot(
            index,
            fingerprint,
            key_offset,
            key.len(),
            u16::try_from(distance).map_err(|_| PrimaryError::Capacity)?,
            document_id,
            record,
        )?;
        self.key_tail = align8(key_end).ok_or(PrimaryError::Capacity)?;
        if self.key_tail > self.mapping.len() {
            return Err(PrimaryError::Capacity);
        }
        self.entry_count = next_count;
        self.last_sequence = record.commit_sequence;
        self.next_document_id = self.next_document_id.max(document_id.saturating_add(1));
        self.write_header()?;
        Ok(false)
    }

    /// Streams every occupied entry without constructing a heap key map.
    pub fn for_each<F>(&self, mut apply: F) -> Result<(), PrimaryError>
    where
        F: FnMut(&[u8], PrimaryEntry) -> Result<(), PrimaryError>,
    {
        for index in 0..self.slot_count {
            let slot = self.slot(index)?;
            if read_u32(slot, 28)? & OCCUPIED != 0 {
                apply(self.slot_key(slot)?, decode_delta_entry(slot)?)?;
            }
        }
        Ok(())
    }

    /// Flushes delta changes.
    pub fn flush(&self) -> Result<(), PrimaryError> {
        self.mapping.flush()?;
        Ok(())
    }

    fn slot(&self, index: usize) -> Result<&[u8], PrimaryError> {
        Ok(self.mapping.read(
            DELTA_HEADER_OFFSET + DELTA_HEADER_LEN + index * DELTA_SLOT_LEN,
            DELTA_SLOT_LEN,
        )?)
    }

    fn slot_key<'a>(&'a self, slot: &[u8]) -> Result<&'a [u8], PrimaryError> {
        Ok(self.mapping.read(
            usize_from_u64(read_u64(slot, 16)?)?,
            usize::try_from(read_u32(slot, 24)?)
                .map_err(|_| PrimaryError::Corrupt("key length"))?,
        )?)
    }

    #[allow(clippy::too_many_arguments)]
    fn write_slot(
        &mut self,
        index: usize,
        fingerprint: u64,
        key_offset: usize,
        key_length: usize,
        probe_distance: u16,
        document_id: u64,
        record: PrimaryRecordRef,
    ) -> Result<(), PrimaryError> {
        let mut slot = [0_u8; DELTA_SLOT_LEN];
        slot[0..8].copy_from_slice(&fingerprint.to_le_bytes());
        slot[8..16].copy_from_slice(&document_id.to_le_bytes());
        slot[16..24].copy_from_slice(
            &u64::try_from(key_offset)
                .map_err(|_| PrimaryError::Capacity)?
                .to_le_bytes(),
        );
        slot[24..28].copy_from_slice(
            &u32::try_from(key_length)
                .map_err(|_| PrimaryError::Capacity)?
                .to_le_bytes(),
        );
        let flags = OCCUPIED | if record.tombstone { TOMBSTONE } else { 0 };
        slot[28..32].copy_from_slice(&flags.to_le_bytes());
        slot[32..40].copy_from_slice(&record.file_generation.to_le_bytes());
        slot[40..48].copy_from_slice(&record.record_offset.to_le_bytes());
        slot[48..52].copy_from_slice(&record.record_length.to_le_bytes());
        slot[52..56].copy_from_slice(&record.schema_version.to_le_bytes());
        slot[56..64].copy_from_slice(&record.document_version.to_le_bytes());
        slot[64..72].copy_from_slice(&record.commit_sequence.to_le_bytes());
        slot[72..80].copy_from_slice(
            &record
                .effective_expiration_utc_micros
                .unwrap_or(i64::MAX)
                .to_le_bytes(),
        );
        slot[80..82].copy_from_slice(&probe_distance.to_le_bytes());
        let checksum = crc32c::crc32c(&slot[0..84]);
        slot[84..88].copy_from_slice(&checksum.to_le_bytes());
        self.mapping.write(
            DELTA_HEADER_OFFSET + DELTA_HEADER_LEN + index * DELTA_SLOT_LEN,
            &slot,
        )?;
        Ok(())
    }

    fn write_slot_reference(
        &mut self,
        index: usize,
        fingerprint: u64,
        (key_offset, key_length, distance): (usize, usize, u16),
        document_id: u64,
        record: PrimaryRecordRef,
    ) -> Result<(), PrimaryError> {
        self.write_slot(
            index,
            fingerprint,
            key_offset,
            key_length,
            distance,
            document_id,
            record,
        )
    }

    fn write_header(&mut self) -> Result<(), PrimaryError> {
        let mut header = [0_u8; DELTA_HEADER_LEN];
        header[0..8].copy_from_slice(DELTA_MAGIC);
        header[8..16].copy_from_slice(&self.seed.to_le_bytes());
        header[16..24].copy_from_slice(
            &u64::try_from(self.slot_count)
                .map_err(|_| PrimaryError::Capacity)?
                .to_le_bytes(),
        );
        header[24..32].copy_from_slice(&self.entry_count.to_le_bytes());
        header[32..40].copy_from_slice(
            &u64::try_from(self.key_tail)
                .map_err(|_| PrimaryError::Capacity)?
                .to_le_bytes(),
        );
        header[40..48].copy_from_slice(&self.next_document_id.to_le_bytes());
        header[48..56].copy_from_slice(&self.last_sequence.to_le_bytes());
        let checksum = crc32c::crc32c(&header[0..56]);
        header[56..60].copy_from_slice(&checksum.to_le_bytes());
        self.mapping.write(DELTA_HEADER_OFFSET, &header)?;
        Ok(())
    }

    fn validate_all(&self) -> Result<(), PrimaryError> {
        if self.key_tail > self.mapping.len()
            || self.entry_count * MAX_LOAD_DENOMINATOR
                > u64::try_from(self.slot_count).map_err(|_| PrimaryError::Corrupt("slot count"))?
                    * MAX_LOAD_NUMERATOR
        {
            return Err(PrimaryError::Corrupt("mutable bounds/load"));
        }
        let mut count = 0_u64;
        for index in 0..self.slot_count {
            let slot = self.slot(index)?;
            if read_u32(slot, 28)? & OCCUPIED != 0 {
                validate_delta_slot(slot)?;
                self.slot_key(slot)?;
                count += 1;
            } else if slot.iter().any(|byte| *byte != 0) {
                return Err(PrimaryError::Corrupt("nonzero empty slot"));
            }
        }
        if count != self.entry_count {
            return Err(PrimaryError::Corrupt("entry count"));
        }
        Ok(())
    }
}

fn validate_delta_slot(slot: &[u8]) -> Result<(), PrimaryError> {
    let flags = read_u32(slot, 28)?;
    if flags & OCCUPIED == 0
        || flags & !(OCCUPIED | TOMBSTONE) != 0
        || read_u32(slot, 84)? != crc32c::crc32c(&slot[0..84])
        || slot[88..].iter().any(|byte| *byte != 0)
        || usize::from(read_u16(slot, 80)?) >= MAX_PROBES
    {
        return Err(PrimaryError::Corrupt("mutable slot"));
    }
    Ok(())
}

fn existing_key_location(slot: &[u8]) -> Result<(usize, usize, u16), PrimaryError> {
    Ok((
        usize_from_u64(read_u64(slot, 16)?)?,
        usize::try_from(read_u32(slot, 24)?).map_err(|_| PrimaryError::Corrupt("key length"))?,
        read_u16(slot, 80)?,
    ))
}

fn decode_delta_entry(slot: &[u8]) -> Result<PrimaryEntry, PrimaryError> {
    validate_delta_slot(slot)?;
    let flags = read_u32(slot, 28)?;
    let expiration = i64::from_le_bytes(
        checked_slice(slot, 72, 8)?
            .try_into()
            .map_err(|_| PrimaryError::Corrupt("expiration"))?,
    );
    Ok(PrimaryEntry {
        document_id: read_u64(slot, 8)?,
        record: PrimaryRecordRef {
            file_generation: read_u64(slot, 32)?,
            record_offset: read_u64(slot, 40)?,
            record_length: read_u32(slot, 48)?,
            schema_version: read_u32(slot, 52)?,
            document_version: read_u64(slot, 56)?,
            commit_sequence: read_u64(slot, 64)?,
            effective_expiration_utc_micros: (expiration != i64::MAX).then_some(expiration),
            tombstone: flags & TOMBSTONE != 0,
        },
    })
}

/// Mmap-backed builder for the immutable V1 primary-key hash segment.
#[derive(Debug)]
pub struct ImmutablePrimaryBuilder {
    builder: ImmutableFileBuilder,
    seed: u64,
    slot_count: usize,
    expected_entries: u64,
    inserted_entries: u64,
    slot_offset: usize,
    key_offset: usize,
    key_tail: usize,
}

impl ImmutablePrimaryBuilder {
    /// Creates a mapped build file sized from exact entry/key counts.
    pub fn create(
        path: &Path,
        collection_id: [u8; 16],
        schema_version: u32,
        generation: u64,
        entry_count: u64,
        key_bytes: usize,
    ) -> Result<Self, PrimaryError> {
        let minimum = entry_count
            .checked_mul(MAX_LOAD_DENOMINATOR)
            .and_then(|value| value.checked_add(MAX_LOAD_NUMERATOR - 1))
            .map(|value| value / MAX_LOAD_NUMERATOR)
            .ok_or(PrimaryError::Capacity)?
            .max(2);
        let slot_count = usize::try_from(minimum)
            .map_err(|_| PrimaryError::Capacity)?
            .next_power_of_two();
        let slot_offset = IMMUTABLE_HEADER_LEN;
        let key_offset = slot_offset
            .checked_add(
                slot_count
                    .checked_mul(IMMUTABLE_SLOT_LEN)
                    .ok_or(PrimaryError::Capacity)?,
            )
            .ok_or(PrimaryError::Capacity)?;
        let payload_length = key_offset
            .checked_add(key_bytes)
            .ok_or(PrimaryError::Capacity)?;
        let mut builder = ImmutableFileBuilder::create(
            path,
            FileKind::PrimaryIndex,
            collection_id,
            schema_version,
            generation,
            payload_length,
        )?;
        let seed = primary_seed(collection_id);
        let mut header = [0_u8; IMMUTABLE_HEADER_LEN];
        header[0..2].copy_from_slice(&1_u16.to_le_bytes());
        header[2..4].copy_from_slice(&1_u16.to_le_bytes());
        header[4..6].copy_from_slice(
            &u16::try_from(IMMUTABLE_SLOT_LEN)
                .map_err(|_| PrimaryError::Capacity)?
                .to_le_bytes(),
        );
        header[6..8].copy_from_slice(&7000_u16.to_le_bytes());
        header[8..10].copy_from_slice(&64_u16.to_le_bytes());
        header[16..24].copy_from_slice(&seed.to_le_bytes());
        for (offset, value) in [
            (
                24,
                u64::try_from(slot_count).map_err(|_| PrimaryError::Capacity)?,
            ),
            (32, entry_count),
            (
                40,
                u64::try_from(slot_offset).map_err(|_| PrimaryError::Capacity)?,
            ),
            (
                48,
                u64::try_from(slot_count * IMMUTABLE_SLOT_LEN)
                    .map_err(|_| PrimaryError::Capacity)?,
            ),
            (
                56,
                u64::try_from(key_offset).map_err(|_| PrimaryError::Capacity)?,
            ),
            (
                64,
                u64::try_from(key_bytes).map_err(|_| PrimaryError::Capacity)?,
            ),
        ] {
            header[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
        }
        builder.write_payload(0, &header)?;
        Ok(Self {
            builder,
            seed,
            slot_count,
            expected_entries: entry_count,
            inserted_entries: 0,
            slot_offset,
            key_offset,
            key_tail: 0,
        })
    }

    /// Inserts one distinct key.
    pub fn insert(
        &mut self,
        key: &[u8],
        document_id: u64,
        tombstone: bool,
    ) -> Result<(), PrimaryError> {
        if key.is_empty() || document_id == 0 {
            return Err(PrimaryError::Corrupt("immutable insert identity"));
        }
        let fingerprint = xxh3_64_with_seed(key, self.seed);
        let initial = usize::try_from(fingerprint & (self.slot_count as u64 - 1))
            .map_err(|_| PrimaryError::Capacity)?;
        for distance in 0..MAX_PROBES.min(self.slot_count) {
            let index = (initial + distance) & (self.slot_count - 1);
            let offset = self.slot_offset + index * IMMUTABLE_SLOT_LEN;
            let existing = self.builder.read_payload(offset, IMMUTABLE_SLOT_LEN)?;
            if read_u16(existing, 30)? == 0 {
                let absolute_key = self
                    .key_offset
                    .checked_add(self.key_tail)
                    .ok_or(PrimaryError::Capacity)?;
                self.builder.write_payload(absolute_key, key)?;
                let mut slot = [0_u8; IMMUTABLE_SLOT_LEN];
                slot[0..8].copy_from_slice(&fingerprint.to_le_bytes());
                slot[8..16].copy_from_slice(&document_id.to_le_bytes());
                slot[16..24].copy_from_slice(
                    &u64::try_from(self.key_tail)
                        .map_err(|_| PrimaryError::Capacity)?
                        .to_le_bytes(),
                );
                slot[24..28].copy_from_slice(
                    &u32::try_from(key.len())
                        .map_err(|_| PrimaryError::Capacity)?
                        .to_le_bytes(),
                );
                slot[28..30].copy_from_slice(
                    &u16::try_from(distance)
                        .map_err(|_| PrimaryError::Capacity)?
                        .to_le_bytes(),
                );
                slot[30..32]
                    .copy_from_slice(&(1_u16 | if tombstone { 2 } else { 0 }).to_le_bytes());
                self.builder.write_payload(offset, &slot)?;
                self.key_tail = self
                    .key_tail
                    .checked_add(key.len())
                    .ok_or(PrimaryError::Capacity)?;
                self.inserted_entries += 1;
                return Ok(());
            }
        }
        Err(PrimaryError::Capacity)
    }

    /// Publishes and opens the immutable segment.
    pub fn publish(self) -> Result<(PublishedFile, PrimaryIndex), PrimaryError> {
        if self.inserted_entries != self.expected_entries
            || self.key_offset + self.key_tail != self.builder.payload_length()
        {
            return Err(PrimaryError::Corrupt("immutable build counts"));
        }
        let published = self.builder.publish(PRIMARY_BLOCK_KIND, 0)?;
        let index = PrimaryIndex::open(&published.path)?;
        Ok((published, index))
    }
}

/// Immutable mmap-native V1 primary-key hash segment.
#[derive(Debug)]
pub struct PrimaryIndex {
    mapping: MappedFile,
    payload_length: usize,
    seed: u64,
    slot_count: usize,
    entry_count: u64,
    slot_offset: usize,
    key_offset: usize,
    key_length: usize,
}

impl PrimaryIndex {
    /// Opens and fully validates a segment.
    pub fn open(path: &Path) -> Result<Self, PrimaryError> {
        let mapping = MappedFile::open(path, FileKind::PrimaryIndex, None)?;
        let payload = mapping.first_block(PRIMARY_BLOCK_KIND)?.payload;
        if payload.len() < IMMUTABLE_HEADER_LEN
            || read_u16(payload, 0)? != 1
            || read_u16(payload, 2)? != 1
            || usize::from(read_u16(payload, 4)?) != IMMUTABLE_SLOT_LEN
            || read_u16(payload, 6)? != 7000
            || read_u16(payload, 8)? != 64
            || payload[10..16].iter().any(|byte| *byte != 0)
        {
            return Err(PrimaryError::Corrupt("immutable header"));
        }
        let slot_count = usize_from_u64(read_u64(payload, 24)?)?;
        let entry_count = read_u64(payload, 32)?;
        let slot_offset = usize_from_u64(read_u64(payload, 40)?)?;
        let slot_length = usize_from_u64(read_u64(payload, 48)?)?;
        let key_offset = usize_from_u64(read_u64(payload, 56)?)?;
        let key_length = usize_from_u64(read_u64(payload, 64)?)?;
        if !slot_count.is_power_of_two()
            || slot_length != slot_count * IMMUTABLE_SLOT_LEN
            || entry_count * MAX_LOAD_DENOMINATOR
                > u64::try_from(slot_count).map_err(|_| PrimaryError::Corrupt("slot count"))?
                    * MAX_LOAD_NUMERATOR
        {
            return Err(PrimaryError::Corrupt("immutable bounds/load"));
        }
        checked_slice(payload, slot_offset, slot_length)?;
        checked_slice(payload, key_offset, key_length)?;
        let payload_length = payload.len();
        let index = Self {
            seed: read_u64(payload, 16)?,
            mapping,
            payload_length,
            slot_count,
            entry_count,
            slot_offset,
            key_offset,
            key_length,
        };
        index.validate_entries(entry_count)?;
        Ok(index)
    }

    /// Number of distinct keys represented by this generation.
    pub fn entry_count(&self) -> u64 {
        self.entry_count
    }

    /// Mapped file bytes.
    pub fn mapped_bytes(&self) -> usize {
        self.mapping.bytes().len()
    }

    /// Looks up a key with full-key verification.
    pub fn lookup(&self, key: &[u8]) -> Result<Option<(u64, bool)>, PrimaryError> {
        let payload = self.payload()?;
        let fingerprint = xxh3_64_with_seed(key, self.seed);
        let initial = usize::try_from(fingerprint & (self.slot_count as u64 - 1))
            .map_err(|_| PrimaryError::Corrupt("slot conversion"))?;
        for distance in 0..MAX_PROBES.min(self.slot_count) {
            let slot = checked_slice(
                payload,
                self.slot_offset
                    + ((initial + distance) & (self.slot_count - 1)) * IMMUTABLE_SLOT_LEN,
                IMMUTABLE_SLOT_LEN,
            )?;
            let flags = read_u16(slot, 30)?;
            if flags == 0 {
                return Ok(None);
            }
            if read_u64(slot, 0)? == fingerprint && self.key(payload, slot)? == key {
                return Ok(Some((read_u64(slot, 8)?, flags & 2 != 0)));
            }
        }
        Ok(None)
    }

    /// Visits each immutable key and its document identity/tombstone flag.
    pub fn for_each(
        &self,
        mut visit: impl FnMut(&[u8], u64, bool) -> Result<(), PrimaryError>,
    ) -> Result<(), PrimaryError> {
        let payload = self.payload()?;
        for index in 0..self.slot_count {
            let slot = checked_slice(
                payload,
                self.slot_offset + index * IMMUTABLE_SLOT_LEN,
                IMMUTABLE_SLOT_LEN,
            )?;
            let flags = read_u16(slot, 30)?;
            if flags != 0 {
                visit(self.key(payload, slot)?, read_u64(slot, 8)?, flags & 2 != 0)?;
            }
        }
        Ok(())
    }

    fn key<'a>(&self, payload: &'a [u8], slot: &[u8]) -> Result<&'a [u8], PrimaryError> {
        let relative = usize_from_u64(read_u64(slot, 16)?)?;
        let length = usize::try_from(read_u32(slot, 24)?)
            .map_err(|_| PrimaryError::Corrupt("key length"))?;
        if relative
            .checked_add(length)
            .is_none_or(|end| end > self.key_length)
        {
            return Err(PrimaryError::Corrupt("key bounds"));
        }
        Ok(checked_slice(payload, self.key_offset + relative, length)?)
    }

    fn validate_entries(&self, expected: u64) -> Result<(), PrimaryError> {
        let payload = self.payload()?;
        let mut count = 0_u64;
        for index in 0..self.slot_count {
            let slot = checked_slice(
                payload,
                self.slot_offset + index * IMMUTABLE_SLOT_LEN,
                IMMUTABLE_SLOT_LEN,
            )?;
            let flags = read_u16(slot, 30)?;
            if flags == 0 {
                if slot.iter().any(|byte| *byte != 0) {
                    return Err(PrimaryError::Corrupt("nonzero empty immutable slot"));
                }
                continue;
            }
            if flags & !3 != 0 || usize::from(read_u16(slot, 28)?) >= MAX_PROBES {
                return Err(PrimaryError::Corrupt("immutable slot flags/probe"));
            }
            self.key(payload, slot)?;
            count += 1;
        }
        if count != expected {
            return Err(PrimaryError::Corrupt("immutable entry count"));
        }
        Ok(())
    }

    fn payload(&self) -> Result<&[u8], PrimaryError> {
        Ok(checked_slice(
            self.mapping.bytes(),
            COMMON_HEADER_LEN + BLOCK_HEADER_LEN,
            self.payload_length,
        )?)
    }
}

/// One dense immutable document-table entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DocumentTableEntry {
    /// Stable document ID.
    pub document_id: u64,
    /// Record file ordinal.
    pub record_file_ordinal: u32,
    /// Entry flags.
    pub flags: u32,
    /// Record offset.
    pub record_offset: u64,
    /// Record length.
    pub record_length: u32,
    /// Schema version.
    pub schema_version: u32,
    /// Document version.
    pub document_version: u64,
}

/// Mmap-backed dense document-table builder.
#[derive(Debug)]
pub struct DocumentTableBuilder {
    builder: ImmutableFileBuilder,
    base_document_id: u64,
    entry_count: usize,
}

impl DocumentTableBuilder {
    /// Creates an exact dense range; missing IDs remain zero entries.
    pub fn create(
        path: &Path,
        collection_id: [u8; 16],
        schema_version: u32,
        generation: u64,
        base_document_id: u64,
        maximum_document_id: u64,
    ) -> Result<Self, PrimaryError> {
        if base_document_id == 0 || maximum_document_id < base_document_id {
            return Err(PrimaryError::Corrupt("document table range"));
        }
        let entry_count = maximum_document_id
            .checked_sub(base_document_id)
            .and_then(|value| value.checked_add(1))
            .and_then(|value| usize::try_from(value).ok())
            .ok_or(PrimaryError::Capacity)?;
        let payload_length = DOCUMENT_HEADER_LEN
            .checked_add(
                entry_count
                    .checked_mul(DOCUMENT_ENTRY_LEN)
                    .ok_or(PrimaryError::Capacity)?,
            )
            .ok_or(PrimaryError::Capacity)?;
        let mut builder = ImmutableFileBuilder::create(
            path,
            FileKind::DocumentTable,
            collection_id,
            schema_version,
            generation,
            payload_length,
        )?;
        let mut header = [0_u8; DOCUMENT_HEADER_LEN];
        header[0..8].copy_from_slice(b"SRTRDOC1");
        header[8..16].copy_from_slice(&base_document_id.to_le_bytes());
        header[16..24].copy_from_slice(
            &u64::try_from(entry_count)
                .map_err(|_| PrimaryError::Capacity)?
                .to_le_bytes(),
        );
        header[24..32].copy_from_slice(
            &u64::try_from(DOCUMENT_HEADER_LEN)
                .map_err(|_| PrimaryError::Capacity)?
                .to_le_bytes(),
        );
        builder.write_payload(0, &header)?;
        Ok(Self {
            builder,
            base_document_id,
            entry_count,
        })
    }

    /// Writes one current reference at its direct dense slot.
    pub fn insert(&mut self, entry: DocumentTableEntry) -> Result<(), PrimaryError> {
        let index = entry
            .document_id
            .checked_sub(self.base_document_id)
            .and_then(|value| usize::try_from(value).ok())
            .ok_or(PrimaryError::Corrupt("document table identity"))?;
        if index >= self.entry_count || entry.flags == 0 {
            return Err(PrimaryError::Corrupt("document table entry"));
        }
        let mut bytes = [0_u8; DOCUMENT_ENTRY_LEN];
        bytes[0..4].copy_from_slice(&entry.record_file_ordinal.to_le_bytes());
        bytes[4..8].copy_from_slice(&entry.flags.to_le_bytes());
        bytes[8..16].copy_from_slice(&entry.record_offset.to_le_bytes());
        bytes[16..20].copy_from_slice(&entry.record_length.to_le_bytes());
        bytes[20..24].copy_from_slice(&entry.schema_version.to_le_bytes());
        bytes[24..32].copy_from_slice(&entry.document_version.to_le_bytes());
        self.builder
            .write_payload(DOCUMENT_HEADER_LEN + index * DOCUMENT_ENTRY_LEN, &bytes)?;
        Ok(())
    }

    /// Publishes the complete dense table.
    pub fn publish(self) -> Result<PublishedFile, PrimaryError> {
        Ok(self.builder.publish(DOCUMENT_BLOCK_KIND, 0)?)
    }
}

/// Builds one dense document-ID table. Missing IDs remain explicit zero entries.
pub fn build_document_table(
    path: &Path,
    collection_id: [u8; 16],
    schema_version: u32,
    generation: u64,
    base_document_id: u64,
    entries: &[DocumentTableEntry],
) -> Result<PublishedFile, PrimaryError> {
    let maximum_document_id = entries
        .iter()
        .map(|entry| entry.document_id)
        .max()
        .ok_or(PrimaryError::Corrupt("empty document table"))?;
    let mut builder = DocumentTableBuilder::create(
        path,
        collection_id,
        schema_version,
        generation,
        base_document_id,
        maximum_document_id,
    )?;
    for entry in entries {
        builder.insert(*entry)?;
    }
    builder.publish()
}

/// Immutable dense document-ID lookup table.
#[derive(Debug)]
pub struct DocumentTable {
    mapping: MappedFile,
    payload_length: usize,
    base_document_id: u64,
    entry_count: usize,
    entries_offset: usize,
}

impl DocumentTable {
    /// Opens and validates the table header and section.
    pub fn open(path: &Path) -> Result<Self, PrimaryError> {
        let mapping = MappedFile::open(path, FileKind::DocumentTable, None)?;
        let payload = mapping.first_block(DOCUMENT_BLOCK_KIND)?.payload;
        if payload.len() < DOCUMENT_HEADER_LEN || &payload[0..8] != b"SRTRDOC1" {
            return Err(PrimaryError::Corrupt("document table header"));
        }
        let entry_count = usize_from_u64(read_u64(payload, 16)?)?;
        let entries_offset = usize_from_u64(read_u64(payload, 24)?)?;
        checked_slice(
            payload,
            entries_offset,
            entry_count
                .checked_mul(DOCUMENT_ENTRY_LEN)
                .ok_or(PrimaryError::Corrupt("document table length"))?,
        )?;
        let payload_length = payload.len();
        Ok(Self {
            base_document_id: read_u64(payload, 8)?,
            mapping,
            payload_length,
            entry_count,
            entries_offset,
        })
    }

    /// Direct document-ID resolution.
    pub fn get(&self, document_id: u64) -> Result<Option<DocumentTableEntry>, PrimaryError> {
        let Some(index) = document_id
            .checked_sub(self.base_document_id)
            .and_then(|value| usize::try_from(value).ok())
        else {
            return Ok(None);
        };
        if index >= self.entry_count {
            return Ok(None);
        }
        let payload = checked_slice(
            self.mapping.bytes(),
            COMMON_HEADER_LEN + BLOCK_HEADER_LEN,
            self.payload_length,
        )?;
        let bytes = checked_slice(
            payload,
            self.entries_offset + index * DOCUMENT_ENTRY_LEN,
            DOCUMENT_ENTRY_LEN,
        )?;
        let flags = read_u32(bytes, 4)?;
        if flags == 0 {
            return Ok(None);
        }
        Ok(Some(DocumentTableEntry {
            document_id,
            record_file_ordinal: read_u32(bytes, 0)?,
            flags,
            record_offset: read_u64(bytes, 8)?,
            record_length: read_u32(bytes, 16)?,
            schema_version: read_u32(bytes, 20)?,
            document_version: read_u64(bytes, 24)?,
        }))
    }

    /// Highest ID covered by the dense table.
    pub fn maximum_document_id(&self) -> u64 {
        self.base_document_id
            .saturating_add(u64::try_from(self.entry_count).unwrap_or(u64::MAX))
            .saturating_sub(1)
    }

    /// Lowest ID covered by the dense table.
    pub fn minimum_document_id(&self) -> u64 {
        self.base_document_id
    }

    /// Mapped file bytes.
    pub fn mapped_bytes(&self) -> usize {
        self.mapping.bytes().len()
    }
}

/// Stable per-collection XXH3 seed.
pub fn primary_seed(collection_id: [u8; 16]) -> u64 {
    let mut hasher = Sha256::new();
    hasher.update(collection_id);
    hasher.update(b"primary-v1");
    let digest = hasher.finalize();
    u64::from_le_bytes(digest[0..8].try_into().expect("SHA-256 prefix width"))
}

fn floor_power_of_two(value: usize) -> usize {
    if value == 0 {
        0
    } else {
        1_usize << (usize::BITS - 1 - value.leading_zeros())
    }
}

fn align8(value: usize) -> Option<usize> {
    value.checked_add(7).map(|candidate| candidate & !7)
}

fn usize_from_u64(value: u64) -> Result<usize, PrimaryError> {
    usize::try_from(value).map_err(|_| PrimaryError::Corrupt("usize conversion"))
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;
    use uuid::Uuid;

    use super::*;

    fn reference(sequence: u64, tombstone: bool) -> PrimaryRecordRef {
        PrimaryRecordRef {
            file_generation: 1,
            record_offset: sequence * 128,
            record_length: 88,
            schema_version: 1,
            document_version: sequence,
            commit_sequence: sequence,
            effective_expiration_utc_micros: None,
            tombstone,
        }
    }

    #[test]
    fn mutable_full_key_lookup_replace_tombstone_and_reopen() {
        let temporary = tempdir().expect("temp");
        let path = temporary.path().join("primary-delta.srt");
        let collection = *Uuid::new_v4().as_bytes();
        let mut delta =
            MutablePrimaryDelta::create(&path, collection, 1, 1, 1024 * 1024).expect("create");
        assert!(
            !delta
                .upsert(b"alpha", 1, reference(1, false))
                .expect("insert")
        );
        assert!(
            delta
                .upsert(b"alpha", 1, reference(2, false))
                .expect("replace")
        );
        assert!(
            !delta
                .upsert(b"beta", 2, reference(3, false))
                .expect("insert")
        );
        assert!(
            delta
                .upsert(b"alpha", 1, reference(4, true))
                .expect("delete")
        );
        delta.flush().expect("flush");
        drop(delta);
        let delta = MutablePrimaryDelta::open(&path, collection).expect("reopen");
        assert!(delta.lookup(b"missing").expect("miss").is_none());
        assert!(
            delta
                .lookup(b"alpha")
                .expect("hit")
                .expect("entry")
                .record
                .tombstone
        );
        assert_eq!(
            delta
                .lookup(b"beta")
                .expect("hit")
                .expect("entry")
                .document_id,
            2
        );
    }

    #[test]
    fn immutable_primary_and_dense_document_table_round_trip() {
        let temporary = tempdir().expect("temp");
        let collection = *Uuid::new_v4().as_bytes();
        let primary_path = temporary.path().join("primary.srt");
        let mut builder = ImmutablePrimaryBuilder::create(&primary_path, collection, 1, 1, 2, 9)
            .expect("builder");
        builder.insert(b"alpha", 5, false).expect("alpha");
        builder.insert(b"beta", 6, true).expect("beta");
        let (_, index) = builder.publish().expect("publish");
        assert_eq!(index.lookup(b"alpha").expect("lookup"), Some((5, false)));
        assert_eq!(index.lookup(b"beta").expect("lookup"), Some((6, true)));
        assert_eq!(index.lookup(b"none").expect("lookup"), None);

        let table_path = temporary.path().join("documents.srt");
        build_document_table(
            &table_path,
            collection,
            1,
            1,
            5,
            &[
                DocumentTableEntry {
                    document_id: 5,
                    record_file_ordinal: 0,
                    flags: 1,
                    record_offset: 100,
                    record_length: 88,
                    schema_version: 1,
                    document_version: 2,
                },
                DocumentTableEntry {
                    document_id: 6,
                    record_file_ordinal: 0,
                    flags: 3,
                    record_offset: 200,
                    record_length: 88,
                    schema_version: 1,
                    document_version: 4,
                },
            ],
        )
        .expect("table");
        let table = DocumentTable::open(&table_path).expect("open table");
        assert_eq!(
            table.get(5).expect("get").expect("entry").record_offset,
            100
        );
        assert_eq!(table.get(6).expect("get").expect("entry").flags, 3);
        assert!(table.get(7).expect("get").is_none());
    }
}
