//! Mmap-native immutable sorted range runs and active append deltas.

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
const MUTABLE_RANGE_BLOCK_ENTRIES: usize = 512;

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
    field_runs: Vec<RangeFieldRun>,
}

#[derive(Debug)]
struct RangeFieldRun {
    field_id: u16,
    value_type: u8,
    start: usize,
    end: usize,
    minimum_key: Vec<u8>,
    maximum_key: Vec<u8>,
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
        let mut index = Self {
            payload_length: payload.len(),
            mapping,
            entry_count,
            entries_offset,
            field_runs: Vec::new(),
        };
        let mut prior: Option<RangeEntry> = None;
        let mut run_start = 0_usize;
        let mut run_minimum_key = Vec::new();
        for ordinal in 0..entry_count {
            let entry = index.entry(ordinal)?;
            if prior.as_ref().is_some_and(|value| value >= &entry) {
                return Err(RangeError::Corrupt("immutable ordering"));
            }
            if prior.as_ref().is_some_and(|value| {
                (value.field_id, value.value_type) != (entry.field_id, entry.value_type)
            }) {
                let previous = prior
                    .as_ref()
                    .ok_or(RangeError::Corrupt("immutable field run"))?;
                index.field_runs.push(RangeFieldRun {
                    field_id: previous.field_id,
                    value_type: previous.value_type,
                    start: run_start,
                    end: ordinal,
                    minimum_key: std::mem::take(&mut run_minimum_key),
                    maximum_key: previous.key.clone(),
                });
                run_start = ordinal;
            }
            if run_minimum_key.is_empty() {
                run_minimum_key = entry.key.clone();
            }
            prior = Some(entry);
        }
        if let Some(previous) = prior {
            index.field_runs.push(RangeFieldRun {
                field_id: previous.field_id,
                value_type: previous.value_type,
                start: run_start,
                end: entry_count,
                minimum_key: run_minimum_key,
                maximum_key: previous.key,
            });
        }
        Ok(index)
    }

    /// Returns sorted, deduplicated document candidates for a bounded field range.
    pub fn lookup(&self, term: &RangeTerm) -> Result<Vec<u64>, RangeError> {
        let (low, high) = self.matching_ordinals(term)?;
        let mut documents = Vec::new();
        documents
            .try_reserve_exact(high.saturating_sub(low))
            .map_err(|_| RangeError::Capacity)?;
        for ordinal in low..high {
            documents.push(self.entry_document_id(ordinal)?);
        }
        documents.sort_unstable();
        documents.dedup();
        Ok(documents)
    }

    /// Upper-bound cardinality estimate without materializing document IDs.
    pub fn estimated_cardinality(&self, term: &RangeTerm) -> Result<u64, RangeError> {
        let (low, high) = self.matching_ordinals(term)?;
        u64::try_from(high.saturating_sub(low)).map_err(|_| RangeError::Capacity)
    }

    /// Total mapped bytes.
    pub fn mapped_bytes(&self) -> usize {
        self.mapping.bytes().len()
    }

    fn entry(&self, ordinal: usize) -> Result<RangeEntry, RangeError> {
        decode_entry(self.entry_bytes(ordinal)?)
    }

    fn matching_ordinals(&self, term: &RangeTerm) -> Result<(usize, usize), RangeError> {
        validate_term(term)?;
        let Ok(run_ordinal) = self
            .field_runs
            .binary_search_by_key(&(term.field_id, term.value_type), |run| {
                (run.field_id, run.value_type)
            })
        else {
            return Ok((0, 0));
        };
        let run = &self.field_runs[run_ordinal];
        if term.lower.as_ref().is_some_and(|bound| {
            run.maximum_key < bound.key || (!bound.inclusive && run.maximum_key == bound.key)
        }) || term.upper.as_ref().is_some_and(|bound| {
            run.minimum_key > bound.key || (!bound.inclusive && run.minimum_key == bound.key)
        }) {
            return Ok((0, 0));
        }

        let mut low = run.start;
        let mut high = run.end;
        while low < high {
            let middle = low + (high - low) / 2;
            let key = self.entry_key(middle)?;
            let before = term.lower.as_ref().is_some_and(|bound| {
                key < bound.key.as_slice() || (!bound.inclusive && key == bound.key)
            });
            if before {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        let first = low;

        high = run.end;
        while low < high {
            let middle = low + (high - low) / 2;
            let key = self.entry_key(middle)?;
            let accepted = term.upper.as_ref().is_none_or(|bound| {
                key < bound.key.as_slice() || (bound.inclusive && key == bound.key)
            });
            if accepted {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        Ok((first, low))
    }

    fn entry_bytes(&self, ordinal: usize) -> Result<&[u8], RangeError> {
        if ordinal >= self.entry_count {
            return Err(RangeError::Corrupt("entry ordinal"));
        }
        let payload_offset = COMMON_HEADER_LEN
            .checked_add(BLOCK_HEADER_LEN)
            .ok_or(RangeError::Corrupt("payload offset"))?;
        let payload = checked_slice(self.mapping.bytes(), payload_offset, self.payload_length)?;
        let relative = ordinal
            .checked_mul(ENTRY_LEN)
            .and_then(|value| self.entries_offset.checked_add(value))
            .ok_or(RangeError::Corrupt("entry offset"))?;
        Ok(checked_slice(payload, relative, ENTRY_LEN)?)
    }

    fn entry_key(&self, ordinal: usize) -> Result<&[u8], RangeError> {
        let entry = self.entry_bytes(ordinal)?;
        let key_length = usize::from(entry[3]);
        if key_length == 0 || key_length > MAX_KEY_BYTES {
            return Err(RangeError::Corrupt("entry key"));
        }
        Ok(checked_slice(entry, 4, key_length)?)
    }

    fn entry_document_id(&self, ordinal: usize) -> Result<u64, RangeError> {
        Ok(read_u64(self.entry_bytes(ordinal)?, 24)?)
    }
}

/// Bounded append-only active-generation range entries.
#[derive(Debug)]
pub struct MutableRangeDelta {
    mapping: MutableMappedFile,
    entry_count: usize,
    entry_capacity: usize,
    blocks: Vec<MutableRangeBlock>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct InlineRangeKey {
    length: u8,
    bytes: [u8; MAX_KEY_BYTES],
}

impl InlineRangeKey {
    fn from_validated(key: &[u8]) -> Self {
        let mut bytes = [0_u8; MAX_KEY_BYTES];
        bytes[..key.len()].copy_from_slice(key);
        Self {
            length: u8::try_from(key.len()).unwrap_or(u8::MAX),
            bytes,
        }
    }

    fn as_slice(&self) -> &[u8] {
        &self.bytes[..usize::from(self.length)]
    }
}

#[derive(Debug)]
struct MutableRangeFieldBounds {
    field_id: u16,
    value_type: u8,
    minimum_key: InlineRangeKey,
    maximum_key: InlineRangeKey,
}

impl MutableRangeFieldBounds {
    fn overlaps(&self, term: &RangeTerm) -> bool {
        !term.lower.as_ref().is_some_and(|bound| {
            self.maximum_key.as_slice() < bound.key.as_slice()
                || (!bound.inclusive && self.maximum_key.as_slice() == bound.key)
        }) && !term.upper.as_ref().is_some_and(|bound| {
            self.minimum_key.as_slice() > bound.key.as_slice()
                || (!bound.inclusive && self.minimum_key.as_slice() == bound.key)
        })
    }
}

#[derive(Debug)]
struct MutableRangeBlock {
    start: usize,
    end: usize,
    fields: Vec<MutableRangeFieldBounds>,
}

impl MutableRangeBlock {
    fn matching_field(&self, term: &RangeTerm) -> Option<&MutableRangeFieldBounds> {
        self.fields
            .binary_search_by_key(&(term.field_id, term.value_type), |field| {
                (field.field_id, field.value_type)
            })
            .ok()
            .map(|ordinal| &self.fields[ordinal])
    }
}

#[derive(Debug)]
struct MutableRangeOperation {
    document_id: u64,
    ordinal: usize,
    present: bool,
}

#[derive(Debug)]
struct MutableRangeEntryRef<'a> {
    field_id: u16,
    value_type: u8,
    key: &'a [u8],
    document_id: u64,
    operation: u8,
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
            blocks: Vec::new(),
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
            let ordinal = self.entry_count;
            self.mapping.write(
                MUTABLE_HEADER_OFFSET + MUTABLE_HEADER_LEN + ordinal * ENTRY_LEN,
                &encode_mutable_entry(entry, operation)?,
            )?;
            self.update_block_summary(entry, ordinal);
            self.entry_count = self.entry_count.saturating_add(1);
        }
        self.write_header()?;
        Ok(())
    }

    /// Seeks through bounded active-range block summaries and returns candidates.
    pub fn lookup(&self, term: &RangeTerm) -> Result<Vec<u64>, RangeError> {
        self.lookup_with_scan_count(term)
            .map(|(documents, _)| documents)
    }

    /// Upper-bound matching block span without decoding mapped entries.
    pub fn estimated_cardinality(&self, term: &RangeTerm) -> Result<u64, RangeError> {
        u64::try_from(self.scanned_capacity(term)?).map_err(|_| RangeError::Capacity)
    }

    fn lookup_with_scan_count(&self, term: &RangeTerm) -> Result<(Vec<u64>, usize), RangeError> {
        let scanned_capacity = self.scanned_capacity(term)?;
        let mut operations = Vec::new();
        operations
            .try_reserve_exact(scanned_capacity)
            .map_err(|_| RangeError::Capacity)?;
        let mut scanned_entries = 0_usize;
        for block in &self.blocks {
            if !block
                .matching_field(term)
                .is_some_and(|field| field.overlaps(term))
            {
                continue;
            }
            for ordinal in block.start..block.end {
                scanned_entries = scanned_entries.saturating_add(1);
                let entry = decode_mutable_entry_ref(self.entry_bytes(ordinal)?)?;
                if (entry.field_id, entry.value_type) == (term.field_id, term.value_type)
                    && matches_term(entry.key, term)
                {
                    operations.push(MutableRangeOperation {
                        document_id: entry.document_id,
                        ordinal,
                        present: entry.operation == 1,
                    });
                }
            }
        }
        operations.sort_unstable_by(|left, right| {
            left.document_id
                .cmp(&right.document_id)
                .then_with(|| right.ordinal.cmp(&left.ordinal))
        });
        let mut documents = Vec::new();
        documents
            .try_reserve_exact(operations.len())
            .map_err(|_| RangeError::Capacity)?;
        let mut prior_document_id = 0_u64;
        for operation in operations {
            if operation.document_id == prior_document_id {
                continue;
            }
            prior_document_id = operation.document_id;
            if operation.present {
                documents.push(operation.document_id);
            }
        }
        Ok((documents, scanned_entries))
    }

    fn scanned_capacity(&self, term: &RangeTerm) -> Result<usize, RangeError> {
        validate_term(term)?;
        self.blocks.iter().try_fold(0_usize, |total, block| {
            if block
                .matching_field(term)
                .is_some_and(|field| field.overlaps(term))
            {
                total
                    .checked_add(block.end.saturating_sub(block.start))
                    .ok_or(RangeError::Capacity)
            } else {
                Ok(total)
            }
        })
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

    fn update_block_summary(&mut self, entry: &RangeEntry, ordinal: usize) {
        if ordinal.is_multiple_of(MUTABLE_RANGE_BLOCK_ENTRIES) {
            self.blocks.push(MutableRangeBlock {
                start: ordinal,
                end: ordinal,
                fields: Vec::new(),
            });
        }
        let block = self
            .blocks
            .last_mut()
            .expect("an append always has an active range block");
        block.end = ordinal.saturating_add(1);
        let identity = (entry.field_id, entry.value_type);
        let key = InlineRangeKey::from_validated(&entry.key);
        match block
            .fields
            .binary_search_by_key(&identity, |field| (field.field_id, field.value_type))
        {
            Ok(field_ordinal) => {
                let field = &mut block.fields[field_ordinal];
                if key.as_slice() < field.minimum_key.as_slice() {
                    field.minimum_key = key;
                }
                if key.as_slice() > field.maximum_key.as_slice() {
                    field.maximum_key = key;
                }
            }
            Err(field_ordinal) => block.fields.insert(
                field_ordinal,
                MutableRangeFieldBounds {
                    field_id: entry.field_id,
                    value_type: entry.value_type,
                    minimum_key: key,
                    maximum_key: key,
                },
            ),
        }
    }

    fn entry_bytes(&self, ordinal: usize) -> Result<&[u8], RangeError> {
        if ordinal >= self.entry_count {
            return Err(RangeError::Corrupt("mutable entry ordinal"));
        }
        let relative = ordinal
            .checked_mul(ENTRY_LEN)
            .and_then(|value| value.checked_add(MUTABLE_HEADER_OFFSET + MUTABLE_HEADER_LEN))
            .ok_or(RangeError::Corrupt("mutable entry offset"))?;
        Ok(self.mapping.read(relative, ENTRY_LEN)?)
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

fn decode_mutable_entry_ref(bytes: &[u8]) -> Result<MutableRangeEntryRef<'_>, RangeError> {
    if bytes.len() != ENTRY_LEN
        || !matches!(bytes[36], 1 | 2)
        || bytes[37..].iter().any(|byte| *byte != 0)
        || read_u32(bytes, 32)? != crc32c::crc32c(&bytes[0..32])
    {
        return Err(RangeError::Corrupt("mutable entry operation"));
    }
    let key_length = usize::from(bytes[3]);
    if key_length == 0
        || key_length > MAX_KEY_BYTES
        || bytes[4 + key_length..24].iter().any(|byte| *byte != 0)
    {
        return Err(RangeError::Corrupt("entry key"));
    }
    let value_type = bytes[2];
    let document_id = read_u64(bytes, 24)?;
    if value_type == 0 || document_id == 0 {
        return Err(RangeError::Corrupt("entry identity"));
    }
    Ok(MutableRangeEntryRef {
        field_id: read_u16(bytes, 0)?,
        value_type,
        key: &bytes[4..4 + key_length],
        document_id,
        operation: bytes[36],
    })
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

    #[test]
    fn immutable_range_prunes_fields_and_estimates_entry_span_without_materializing() {
        let root = tempdir().expect("root");
        let mut builder = RangeBuilder::default();
        for (field_id, key, document_id) in
            [(2, 1, 10), (2, 2, 20), (2, 3, 20), (2, 4, 30), (3, 2, 40)]
        {
            builder
                .add(RangeEntry {
                    field_id,
                    value_type: 2,
                    key: vec![key],
                    document_id,
                })
                .expect("builder add");
        }
        let (_, index) = builder
            .publish(&root.path().join("range.srt"), [3; 16], 1, 1)
            .expect("publish");
        let term = RangeTerm {
            field_id: 2,
            value_type: 2,
            lower: Some(RangeBound {
                key: vec![2],
                inclusive: true,
            }),
            upper: Some(RangeBound {
                key: vec![3],
                inclusive: true,
            }),
        };
        assert_eq!(index.lookup(&term).expect("lookup"), vec![20]);
        assert_eq!(index.estimated_cardinality(&term).expect("estimate"), 2);

        let exclusive = RangeTerm {
            lower: Some(RangeBound {
                key: vec![2],
                inclusive: false,
            }),
            upper: Some(RangeBound {
                key: vec![4],
                inclusive: false,
            }),
            ..term.clone()
        };
        assert_eq!(index.lookup(&exclusive).expect("exclusive"), vec![20]);

        let disjoint = RangeTerm {
            lower: Some(RangeBound {
                key: vec![9],
                inclusive: true,
            }),
            upper: None,
            ..term.clone()
        };
        assert!(index.lookup(&disjoint).expect("disjoint").is_empty());

        let absent_field = RangeTerm {
            field_id: 4,
            lower: None,
            upper: None,
            ..term
        };
        assert!(
            index
                .lookup(&absent_field)
                .expect("absent field")
                .is_empty()
        );
    }

    #[test]
    fn mutable_range_prunes_disjoint_blocks_and_applies_latest_matching_operation() {
        let root = tempdir().expect("root");
        let mut delta = MutableRangeDelta::create(
            &root.path().join("delta-blocks.srt"),
            [4; 16],
            1,
            1,
            128 * 1024,
        )
        .expect("delta");
        for value in 0_u64..1_536 {
            delta
                .add_document(&[RangeEntry {
                    field_id: 2,
                    value_type: 2,
                    key: value.to_be_bytes().to_vec(),
                    document_id: value + 1,
                }])
                .expect("add");
        }

        let exact = RangeTerm {
            field_id: 2,
            value_type: 2,
            lower: Some(RangeBound {
                key: 600_u64.to_be_bytes().to_vec(),
                inclusive: true,
            }),
            upper: Some(RangeBound {
                key: 600_u64.to_be_bytes().to_vec(),
                inclusive: true,
            }),
        };
        let (documents, scanned_entries) = delta
            .lookup_with_scan_count(&exact)
            .expect("selective lookup");
        assert_eq!(documents, vec![601]);
        assert_eq!(scanned_entries, MUTABLE_RANGE_BLOCK_ENTRIES);

        let entry = RangeEntry {
            field_id: 2,
            value_type: 2,
            key: 600_u64.to_be_bytes().to_vec(),
            document_id: 601,
        };
        delta.remove_document(&[entry.clone()]).expect("remove");
        let (documents, scanned_entries) = delta
            .lookup_with_scan_count(&exact)
            .expect("removed lookup");
        assert!(documents.is_empty());
        assert_eq!(scanned_entries, MUTABLE_RANGE_BLOCK_ENTRIES + 1);

        delta.add_document(&[entry]).expect("replace");
        assert_eq!(delta.lookup(&exact).expect("replaced lookup"), vec![601]);

        let disjoint = RangeTerm {
            lower: Some(RangeBound {
                key: 2_000_u64.to_be_bytes().to_vec(),
                inclusive: true,
            }),
            upper: None,
            ..exact
        };
        let (documents, scanned_entries) = delta
            .lookup_with_scan_count(&disjoint)
            .expect("disjoint lookup");
        assert!(documents.is_empty());
        assert_eq!(scanned_entries, 0);
    }
}
