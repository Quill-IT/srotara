//! Mmap-native immutable sorted range runs and active append deltas.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;

use srotara_storage::{
    BLOCK_HEADER_LEN, COMMON_HEADER_LEN, FileKind, ImmutableFileBuilder, MappedFile,
    MutableMappedFile, PublishedFile, StorageError, checked_slice, read_u16, read_u32, read_u64,
};

const RANGE_BLOCK_KIND: u16 = 8;
const IMMUTABLE_HEADER_LEN: usize = 32;
const MUTABLE_HEADER_OFFSET: usize = 64;
const MUTABLE_HEADER_LEN: usize = 64;
const ENTRY_LEN: usize = 40;
const MAX_KEY_BYTES: usize = 16;

/// One sortable range value and document identity.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct RangeEntry {
    /// Stable schema field ID.
    pub field_id: u16,
    /// Canonical record value-type tag.
    pub value_type: u8,
    /// Sort-preserving canonical bytes.
    pub key: Vec<u8>,
    /// Stable collection-local document ID.
    pub document_id: u64,
}

/// Inclusive or exclusive query boundary.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RangeBound {
    /// Sort-preserving canonical bytes.
    pub key: Vec<u8>,
    /// Boundary inclusion.
    pub inclusive: bool,
}

/// One field range.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RangeTerm {
    /// Stable schema field ID.
    pub field_id: u16,
    /// Canonical record value-type tag.
    pub value_type: u8,
    /// Optional lower boundary.
    pub lower: Option<RangeBound>,
    /// Optional upper boundary.
    pub upper: Option<RangeBound>,
}

/// Range index failure.
#[derive(Debug, thiserror::Error)]
pub enum RangeError {
    /// Checked storage operation failed.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// Builder or active delta exhausted a configured bound.
    #[error("range index capacity exhausted")]
    Capacity,
    /// Mapped range structure is invalid.
    #[error("range index corruption: {0}")]
    Corrupt(&'static str),
}

/// Bounded sorted immutable range builder.
#[derive(Debug)]
pub struct RangeBuilder {
    entries: BTreeSet<RangeEntry>,
    accounted_bytes: usize,
    budget_bytes: usize,
}

impl Default for RangeBuilder {
    fn default() -> Self {
        Self::new(128 * 1024 * 1024)
    }
}

impl RangeBuilder {
    /// Creates a builder with an explicit memory admission limit.
    pub fn new(budget_bytes: usize) -> Self {
        Self {
            entries: BTreeSet::new(),
            accounted_bytes: 0,
            budget_bytes,
        }
    }

    /// Adds a value/document pair, deduplicating repeated array elements.
    pub fn add(&mut self, entry: RangeEntry) -> Result<(), RangeError> {
        validate_entry(&entry)?;
        if self.entries.insert(entry) {
            self.accounted_bytes = self
                .accounted_bytes
                .checked_add(ENTRY_LEN.saturating_add(32))
                .ok_or(RangeError::Capacity)?;
            if self.accounted_bytes > self.budget_bytes {
                return Err(RangeError::Capacity);
            }
        }
        Ok(())
    }

    /// Publishes one sorted immutable run.
    pub fn publish(
        self,
        path: &Path,
        collection_id: [u8; 16],
        schema_version: u32,
        generation: u64,
    ) -> Result<(PublishedFile, RangeIndex), RangeError> {
        let entry_bytes = self
            .entries
            .len()
            .checked_mul(ENTRY_LEN)
            .ok_or(RangeError::Capacity)?;
        let payload_length = IMMUTABLE_HEADER_LEN
            .checked_add(entry_bytes)
            .ok_or(RangeError::Capacity)?;
        let mut builder = ImmutableFileBuilder::create(
            path,
            FileKind::Range,
            collection_id,
            schema_version,
            generation,
            payload_length,
        )?;
        let mut header = [0_u8; IMMUTABLE_HEADER_LEN];
        header[0..8].copy_from_slice(b"SRTRRNG1");
        header[8..16].copy_from_slice(
            &u64::try_from(self.entries.len())
                .map_err(|_| RangeError::Capacity)?
                .to_le_bytes(),
        );
        header[16..24].copy_from_slice(
            &u64::try_from(IMMUTABLE_HEADER_LEN)
                .map_err(|_| RangeError::Capacity)?
                .to_le_bytes(),
        );
        header[24..32].copy_from_slice(
            &u64::try_from(entry_bytes)
                .map_err(|_| RangeError::Capacity)?
                .to_le_bytes(),
        );
        builder.write_payload(0, &header)?;
        for (ordinal, entry) in self.entries.iter().enumerate() {
            builder.write_payload(
                IMMUTABLE_HEADER_LEN + ordinal * ENTRY_LEN,
                &encode_entry(entry)?,
            )?;
        }
        let published = builder.publish(RANGE_BLOCK_KIND, 0)?;
        let index = RangeIndex::open(path)?;
        Ok((published, index))
    }
}

/// Mmap-backed sorted range run.
#[derive(Debug)]
pub struct RangeIndex {
    mapping: MappedFile,
    payload_length: usize,
    entry_count: usize,
    entries_offset: usize,
}

impl RangeIndex {
    /// Opens and validates ordering and every fixed entry.
    pub fn open(path: &Path) -> Result<Self, RangeError> {
        let mapping = MappedFile::open(path, FileKind::Range, None)?;
        let payload = mapping.first_block(RANGE_BLOCK_KIND)?.payload;
        if payload.len() < IMMUTABLE_HEADER_LEN || &payload[0..8] != b"SRTRRNG1" {
            return Err(RangeError::Corrupt("immutable header"));
        }
        let entry_count = usize_from_u64(read_u64(payload, 8)?)?;
        let entries_offset = usize_from_u64(read_u64(payload, 16)?)?;
        let entries_length = usize_from_u64(read_u64(payload, 24)?)?;
        if entries_length != entry_count.saturating_mul(ENTRY_LEN) {
            return Err(RangeError::Corrupt("immutable count"));
        }
        checked_slice(payload, entries_offset, entries_length)?;
        let index = Self {
            payload_length: payload.len(),
            mapping,
            entry_count,
            entries_offset,
        };
        let mut prior = None;
        for ordinal in 0..entry_count {
            let entry = index.entry(ordinal)?;
            if prior.as_ref().is_some_and(|value| value >= &entry) {
                return Err(RangeError::Corrupt("immutable ordering"));
            }
            prior = Some(entry);
        }
        Ok(index)
    }

    /// Returns sorted, deduplicated document candidates for a bounded field range.
    pub fn lookup(&self, term: &RangeTerm) -> Result<Vec<u64>, RangeError> {
        validate_term(term)?;
        let mut low = 0_usize;
        let mut high = self.entry_count;
        while low < high {
            let middle = low + (high - low) / 2;
            let entry = self.entry(middle)?;
            if (entry.field_id, entry.value_type) < (term.field_id, term.value_type)
                || ((entry.field_id, entry.value_type) == (term.field_id, term.value_type)
                    && term
                        .lower
                        .as_ref()
                        .is_some_and(|bound| entry.key < bound.key))
            {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        let mut documents = BTreeSet::new();
        for ordinal in low..self.entry_count {
            let entry = self.entry(ordinal)?;
            if (entry.field_id, entry.value_type) != (term.field_id, term.value_type) {
                break;
            }
            if matches_term(&entry.key, term) {
                documents.insert(entry.document_id);
            } else if term
                .upper
                .as_ref()
                .is_some_and(|bound| entry.key > bound.key)
            {
                break;
            }
        }
        Ok(documents.into_iter().collect())
    }

    /// Total mapped bytes.
    pub fn mapped_bytes(&self) -> usize {
        self.mapping.bytes().len()
    }

    fn entry(&self, ordinal: usize) -> Result<RangeEntry, RangeError> {
        if ordinal >= self.entry_count {
            return Err(RangeError::Corrupt("entry ordinal"));
        }
        let payload = checked_slice(
            self.mapping.bytes(),
            COMMON_HEADER_LEN + BLOCK_HEADER_LEN,
            self.payload_length,
        )?;
        decode_entry(checked_slice(
            payload,
            self.entries_offset + ordinal * ENTRY_LEN,
            ENTRY_LEN,
        )?)
    }
}

/// Bounded append-only active-generation range entries.
#[derive(Debug)]
pub struct MutableRangeDelta {
    mapping: MutableMappedFile,
    entry_count: usize,
    entry_capacity: usize,
}

impl MutableRangeDelta {
    /// Creates an empty active range delta.
    pub fn create(
        path: &Path,
        collection_id: [u8; 16],
        schema_version: u32,
        generation: u64,
        capacity: usize,
    ) -> Result<Self, RangeError> {
        if capacity < 64 * 1024 {
            return Err(RangeError::Capacity);
        }
        let entry_capacity = capacity
            .checked_sub(MUTABLE_HEADER_OFFSET + MUTABLE_HEADER_LEN)
            .ok_or(RangeError::Capacity)?
            / ENTRY_LEN;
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
            entry_count: 0,
            entry_capacity,
        };
        delta.write_header()?;
        delta.mapping.flush()?;
        Ok(delta)
    }

    /// Preflights a document's deduplicated values.
    pub fn can_add(&self, entries: &[RangeEntry]) -> Result<(), RangeError> {
        let count = entries.iter().collect::<BTreeSet<_>>().len();
        if self
            .entry_count
            .checked_add(count)
            .is_none_or(|next| next > self.entry_capacity)
        {
            Err(RangeError::Capacity)
        } else {
            Ok(())
        }
    }

    /// Preflights mapped removal markers followed by additions.
    pub fn can_change(
        &self,
        removals: &[RangeEntry],
        additions: &[RangeEntry],
    ) -> Result<(), RangeError> {
        let count = removals
            .iter()
            .collect::<BTreeSet<_>>()
            .len()
            .checked_add(additions.iter().collect::<BTreeSet<_>>().len())
            .ok_or(RangeError::Capacity)?;
        if self
            .entry_count
            .checked_add(count)
            .is_none_or(|next| next > self.entry_capacity)
        {
            Err(RangeError::Capacity)
        } else {
            Ok(())
        }
    }

    /// Appends one document's deduplicated sortable values.
    pub fn add_document(&mut self, entries: &[RangeEntry]) -> Result<(), RangeError> {
        self.can_add(entries)?;
        self.append(entries, 1)
    }

    /// Appends mapped removal markers for one prior document version.
    pub fn remove_document(&mut self, entries: &[RangeEntry]) -> Result<(), RangeError> {
        self.can_add(entries)?;
        self.append(entries, 2)
    }

    fn append(&mut self, entries: &[RangeEntry], operation: u8) -> Result<(), RangeError> {
        for entry in entries.iter().collect::<BTreeSet<_>>() {
            validate_entry(entry)?;
            self.mapping.write(
                MUTABLE_HEADER_OFFSET + MUTABLE_HEADER_LEN + self.entry_count * ENTRY_LEN,
                &encode_mutable_entry(entry, operation)?,
            )?;
            self.entry_count = self.entry_count.saturating_add(1);
        }
        self.write_header()?;
        Ok(())
    }

    /// Scans the bounded active range and returns deduplicated candidates.
    pub fn lookup(&self, term: &RangeTerm) -> Result<Vec<u64>, RangeError> {
        validate_term(term)?;
        let mut documents = BTreeMap::new();
        for ordinal in 0..self.entry_count {
            let (entry, operation) = decode_mutable_entry(self.mapping.read(
                MUTABLE_HEADER_OFFSET + MUTABLE_HEADER_LEN + ordinal * ENTRY_LEN,
                ENTRY_LEN,
            )?)?;
            if (entry.field_id, entry.value_type) == (term.field_id, term.value_type)
                && matches_term(&entry.key, term)
            {
                documents.insert(entry.document_id, operation == 1);
            }
        }
        Ok(documents
            .into_iter()
            .filter_map(|(document_id, present)| present.then_some(document_id))
            .collect())
    }

    /// Mapped capacity.
    pub fn mapped_bytes(&self) -> usize {
        self.mapping.len()
    }

    /// Flushes active entries.
    pub fn flush(&self) -> Result<(), RangeError> {
        self.mapping.flush()?;
        Ok(())
    }

    fn write_header(&mut self) -> Result<(), RangeError> {
        let mut header = [0_u8; MUTABLE_HEADER_LEN];
        header[0..8].copy_from_slice(b"SRTRRDL1");
        header[8..16].copy_from_slice(
            &u64::try_from(self.entry_count)
                .map_err(|_| RangeError::Capacity)?
                .to_le_bytes(),
        );
        header[16..24].copy_from_slice(
            &u64::try_from(self.entry_capacity)
                .map_err(|_| RangeError::Capacity)?
                .to_le_bytes(),
        );
        let checksum = crc32c::crc32c(&header[0..24]);
        header[24..28].copy_from_slice(&checksum.to_le_bytes());
        self.mapping.write(MUTABLE_HEADER_OFFSET, &header)?;
        Ok(())
    }
}

fn encode_entry(entry: &RangeEntry) -> Result<[u8; ENTRY_LEN], RangeError> {
    validate_entry(entry)?;
    let mut bytes = [0_u8; ENTRY_LEN];
    bytes[0..2].copy_from_slice(&entry.field_id.to_le_bytes());
    bytes[2] = entry.value_type;
    bytes[3] = u8::try_from(entry.key.len()).map_err(|_| RangeError::Capacity)?;
    bytes[4..4 + entry.key.len()].copy_from_slice(&entry.key);
    bytes[24..32].copy_from_slice(&entry.document_id.to_le_bytes());
    let checksum = crc32c::crc32c(&bytes[0..32]);
    bytes[32..36].copy_from_slice(&checksum.to_le_bytes());
    Ok(bytes)
}

fn decode_entry(bytes: &[u8]) -> Result<RangeEntry, RangeError> {
    if bytes.len() != ENTRY_LEN
        || read_u32(bytes, 32)? != crc32c::crc32c(&bytes[0..32])
        || bytes[36..].iter().any(|byte| *byte != 0)
    {
        return Err(RangeError::Corrupt("entry checksum"));
    }
    let key_length = usize::from(bytes[3]);
    if key_length == 0
        || key_length > MAX_KEY_BYTES
        || bytes[4 + key_length..24].iter().any(|byte| *byte != 0)
    {
        return Err(RangeError::Corrupt("entry key"));
    }
    let entry = RangeEntry {
        field_id: read_u16(bytes, 0)?,
        value_type: bytes[2],
        key: bytes[4..4 + key_length].to_vec(),
        document_id: read_u64(bytes, 24)?,
    };
    validate_entry(&entry)?;
    Ok(entry)
}

fn encode_mutable_entry(entry: &RangeEntry, operation: u8) -> Result<[u8; ENTRY_LEN], RangeError> {
    if !matches!(operation, 1 | 2) {
        return Err(RangeError::Corrupt("mutable operation"));
    }
    let mut bytes = encode_entry(entry)?;
    bytes[36] = operation;
    Ok(bytes)
}

fn decode_mutable_entry(bytes: &[u8]) -> Result<(RangeEntry, u8), RangeError> {
    if bytes.len() != ENTRY_LEN
        || !matches!(bytes[36], 1 | 2)
        || bytes[37..].iter().any(|byte| *byte != 0)
    {
        return Err(RangeError::Corrupt("mutable entry operation"));
    }
    let operation = bytes[36];
    let mut immutable = [0_u8; ENTRY_LEN];
    immutable.copy_from_slice(bytes);
    immutable[36] = 0;
    Ok((decode_entry(&immutable)?, operation))
}

fn validate_entry(entry: &RangeEntry) -> Result<(), RangeError> {
    if entry.value_type == 0
        || entry.document_id == 0
        || entry.key.is_empty()
        || entry.key.len() > MAX_KEY_BYTES
    {
        Err(RangeError::Corrupt("entry identity"))
    } else {
        Ok(())
    }
}

fn validate_term(term: &RangeTerm) -> Result<(), RangeError> {
    if term.value_type == 0
        || term
            .lower
            .as_ref()
            .is_some_and(|bound| bound.key.is_empty() || bound.key.len() > MAX_KEY_BYTES)
        || term
            .upper
            .as_ref()
            .is_some_and(|bound| bound.key.is_empty() || bound.key.len() > MAX_KEY_BYTES)
        || matches!(
            (&term.lower, &term.upper),
            (Some(lower), Some(upper)) if lower.key > upper.key
        )
    {
        Err(RangeError::Corrupt("range term"))
    } else {
        Ok(())
    }
}

fn matches_term(key: &[u8], term: &RangeTerm) -> bool {
    let lower = term
        .lower
        .as_ref()
        .is_none_or(|bound| key > bound.key.as_slice() || (bound.inclusive && key == bound.key));
    let upper = term
        .upper
        .as_ref()
        .is_none_or(|bound| key < bound.key.as_slice() || (bound.inclusive && key == bound.key));
    lower && upper
}

fn usize_from_u64(value: u64) -> Result<usize, RangeError> {
    usize::try_from(value).map_err(|_| RangeError::Corrupt("usize conversion"))
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn immutable_and_mutable_ranges_deduplicate_documents_and_respect_bounds() {
        let root = tempdir().expect("root");
        let entries = (1..=10)
            .map(|value| RangeEntry {
                field_id: 2,
                value_type: 2,
                key: vec![value],
                document_id: u64::from(value),
            })
            .collect::<Vec<_>>();
        let mut builder = RangeBuilder::default();
        let mut delta =
            MutableRangeDelta::create(&root.path().join("delta.srt"), [2; 16], 1, 1, 64 * 1024)
                .expect("delta");
        for entry in &entries {
            builder.add(entry.clone()).expect("builder add");
        }
        delta.add_document(&entries).expect("delta add");
        delta
            .remove_document(&[entries[3].clone()])
            .expect("delta remove");
        let (_, index) = builder
            .publish(&root.path().join("range.srt"), [2; 16], 1, 1)
            .expect("publish");
        let term = RangeTerm {
            field_id: 2,
            value_type: 2,
            lower: Some(RangeBound {
                key: vec![3],
                inclusive: false,
            }),
            upper: Some(RangeBound {
                key: vec![7],
                inclusive: true,
            }),
        };
        assert_eq!(index.lookup(&term).expect("immutable"), vec![4, 5, 6, 7]);
        assert_eq!(delta.lookup(&term).expect("mutable"), vec![5, 6, 7]);
    }
}
