//! Mmap-native immutable sorted range runs and active append deltas.

use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap};
use std::path::Path;

use srotara_storage::{
    BLOCK_HEADER_LEN, COMMON_HEADER_LEN, FileKind, ImmutableFileBuilder, MappedFile,
    MutableMappedFile, PublishedFile, StorageError, checked_slice, read_u16, read_u32, read_u64,
};

const RANGE_BLOCK_KIND: u16 = 8;
const IMMUTABLE_V1_HEADER_LEN: usize = 32;
const IMMUTABLE_V2_HEADER_LEN: usize = 64;
const IMMUTABLE_V1_MAGIC: &[u8; 8] = b"SRTRRNG1";
const IMMUTABLE_V2_MAGIC: &[u8; 8] = b"SRTRRNG2";
const VALUE_BLOCK_DIRECTORY_LEN: usize = 48;
const IMMUTABLE_VALUE_BLOCK_ENTRIES: usize = 512;
const MAX_HEAP_CURSOR_BLOCKS: usize = 4_096;
const POSTING_ABSOLUTE_U64: u8 = 0;
const POSTING_BASE_DELTA_U32: u8 = 1;
const MUTABLE_HEADER_OFFSET: usize = 64;
const MUTABLE_HEADER_LEN: usize = 64;
const ENTRY_LEN: usize = 40;
const MAX_KEY_BYTES: usize = 16;
const MUTABLE_RANGE_BLOCK_ENTRIES: usize = 512;
const MAX_MUTABLE_CURSOR_BATCH: usize = 4_096;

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
        let entries = self.entries.into_iter().collect::<Vec<_>>();
        let entry_bytes = entries
            .len()
            .checked_mul(ENTRY_LEN)
            .ok_or(RangeError::Capacity)?;
        let value_blocks = build_value_block_metadata(&entries)?;
        let directory_bytes = value_blocks
            .len()
            .checked_mul(VALUE_BLOCK_DIRECTORY_LEN)
            .ok_or(RangeError::Capacity)?;
        let posting_bytes = value_blocks.iter().try_fold(0_usize, |total, block| {
            total
                .checked_add(block.posting_length()?)
                .ok_or(RangeError::Capacity)
        })?;
        let entries_offset = IMMUTABLE_V2_HEADER_LEN;
        let directory_offset = entries_offset
            .checked_add(entry_bytes)
            .ok_or(RangeError::Capacity)?;
        let postings_offset = directory_offset
            .checked_add(directory_bytes)
            .ok_or(RangeError::Capacity)?;
        let payload_length = postings_offset
            .checked_add(posting_bytes)
            .ok_or(RangeError::Capacity)?;
        let mut builder = ImmutableFileBuilder::create(
            path,
            FileKind::Range,
            collection_id,
            schema_version,
            generation,
            payload_length,
        )?;
        let mut header = [0_u8; IMMUTABLE_V2_HEADER_LEN];
        header[0..8].copy_from_slice(IMMUTABLE_V2_MAGIC);
        header[8..16].copy_from_slice(
            &u64::try_from(entries.len())
                .map_err(|_| RangeError::Capacity)?
                .to_le_bytes(),
        );
        header[16..24].copy_from_slice(
            &u64::try_from(entries_offset)
                .map_err(|_| RangeError::Capacity)?
                .to_le_bytes(),
        );
        header[24..32].copy_from_slice(
            &u64::try_from(entry_bytes)
                .map_err(|_| RangeError::Capacity)?
                .to_le_bytes(),
        );
        header[32..40].copy_from_slice(
            &u64::try_from(value_blocks.len())
                .map_err(|_| RangeError::Capacity)?
                .to_le_bytes(),
        );
        header[40..48].copy_from_slice(
            &u64::try_from(directory_offset)
                .map_err(|_| RangeError::Capacity)?
                .to_le_bytes(),
        );
        header[48..56].copy_from_slice(
            &u64::try_from(directory_bytes)
                .map_err(|_| RangeError::Capacity)?
                .to_le_bytes(),
        );
        header[56..64].copy_from_slice(
            &u64::try_from(postings_offset)
                .map_err(|_| RangeError::Capacity)?
                .to_le_bytes(),
        );
        builder.write_payload(0, &header)?;
        for (ordinal, entry) in entries.iter().enumerate() {
            builder.write_payload(entries_offset + ordinal * ENTRY_LEN, &encode_entry(entry)?)?;
        }

        let mut posting_offset = postings_offset;
        for (block_ordinal, block) in value_blocks.iter().enumerate() {
            let documents = value_block_documents(&entries, block)?;
            let posting = encode_value_block_posting(&documents, block.posting_encoding)?;
            let posting_length = posting.len();
            if documents.len() != block.posting_count
                || crc32c::crc32c(&posting) != block.posting_checksum
            {
                return Err(RangeError::Corrupt("range value block build"));
            }
            builder.write_payload(posting_offset, &posting)?;
            builder.write_payload(
                directory_offset + block_ordinal * VALUE_BLOCK_DIRECTORY_LEN,
                &encode_value_block_directory(block, posting_offset, posting_length)?,
            )?;
            posting_offset = posting_offset
                .checked_add(posting_length)
                .ok_or(RangeError::Capacity)?;
        }
        if posting_offset != payload_length {
            return Err(RangeError::Corrupt("range posting length"));
        }
        let published = builder.publish(RANGE_BLOCK_KIND, 0)?;
        let index = RangeIndex::open(path)?;
        Ok((published, index))
    }
}

#[derive(Debug)]
struct RangeBuildBlock {
    field_id: u16,
    value_type: u8,
    start: usize,
    entry_count: usize,
    posting_count: usize,
    posting_encoding: u8,
    posting_checksum: u32,
}

impl RangeBuildBlock {
    fn posting_length(&self) -> Result<usize, RangeError> {
        posting_length(self.posting_count, self.posting_encoding)
    }
}

fn build_value_block_metadata(entries: &[RangeEntry]) -> Result<Vec<RangeBuildBlock>, RangeError> {
    let mut blocks = Vec::new();
    let mut field_start = 0_usize;
    while field_start < entries.len() {
        let identity = (
            entries[field_start].field_id,
            entries[field_start].value_type,
        );
        let mut field_end = field_start + 1;
        while field_end < entries.len()
            && (entries[field_end].field_id, entries[field_end].value_type) == identity
        {
            field_end += 1;
        }
        let mut start = field_start;
        while start < field_end {
            let end = start
                .saturating_add(IMMUTABLE_VALUE_BLOCK_ENTRIES)
                .min(field_end);
            let mut documents = entries[start..end]
                .iter()
                .map(|entry| entry.document_id)
                .collect::<Vec<_>>();
            documents.sort_unstable();
            documents.dedup();
            let posting_encoding =
                if documents
                    .first()
                    .zip(documents.last())
                    .is_some_and(|(minimum, maximum)| {
                        maximum.saturating_sub(*minimum) <= u64::from(u32::MAX)
                    })
                {
                    POSTING_BASE_DELTA_U32
                } else {
                    POSTING_ABSOLUTE_U64
                };
            let posting = encode_value_block_posting(&documents, posting_encoding)?;
            blocks.push(RangeBuildBlock {
                field_id: identity.0,
                value_type: identity.1,
                start,
                entry_count: end - start,
                posting_count: documents.len(),
                posting_encoding,
                posting_checksum: crc32c::crc32c(&posting),
            });
            start = end;
        }
        field_start = field_end;
    }
    Ok(blocks)
}

fn value_block_documents(
    entries: &[RangeEntry],
    block: &RangeBuildBlock,
) -> Result<Vec<u64>, RangeError> {
    let end = block
        .start
        .checked_add(block.entry_count)
        .ok_or(RangeError::Capacity)?;
    let mut documents = entries
        .get(block.start..end)
        .ok_or(RangeError::Corrupt("range value block entries"))?
        .iter()
        .map(|entry| entry.document_id)
        .collect::<Vec<_>>();
    documents.sort_unstable();
    documents.dedup();
    Ok(documents)
}

fn posting_length(posting_count: usize, posting_encoding: u8) -> Result<usize, RangeError> {
    match posting_encoding {
        POSTING_ABSOLUTE_U64 => posting_count
            .checked_mul(size_of::<u64>())
            .ok_or(RangeError::Capacity),
        POSTING_BASE_DELTA_U32 if posting_count > 0 => posting_count
            .saturating_sub(1)
            .checked_mul(size_of::<u32>())
            .and_then(|bytes| bytes.checked_add(size_of::<u64>()))
            .ok_or(RangeError::Capacity),
        _ => Err(RangeError::Corrupt("range value block posting encoding")),
    }
}

fn encode_value_block_posting(
    documents: &[u64],
    posting_encoding: u8,
) -> Result<Vec<u8>, RangeError> {
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(posting_length(documents.len(), posting_encoding)?)
        .map_err(|_| RangeError::Capacity)?;
    match posting_encoding {
        POSTING_ABSOLUTE_U64 => {
            for document_id in documents {
                bytes.extend_from_slice(&document_id.to_le_bytes());
            }
        }
        POSTING_BASE_DELTA_U32 => {
            let base = documents
                .first()
                .copied()
                .ok_or(RangeError::Corrupt("empty range value block posting"))?;
            bytes.extend_from_slice(&base.to_le_bytes());
            for document_id in documents.iter().skip(1) {
                let delta = document_id
                    .checked_sub(base)
                    .and_then(|value| u32::try_from(value).ok())
                    .ok_or(RangeError::Capacity)?;
                bytes.extend_from_slice(&delta.to_le_bytes());
            }
        }
        _ => return Err(RangeError::Corrupt("range value block posting encoding")),
    }
    Ok(bytes)
}

fn encode_value_block_directory(
    block: &RangeBuildBlock,
    posting_offset: usize,
    posting_length: usize,
) -> Result<[u8; VALUE_BLOCK_DIRECTORY_LEN], RangeError> {
    let mut bytes = [0_u8; VALUE_BLOCK_DIRECTORY_LEN];
    bytes[0..2].copy_from_slice(&block.field_id.to_le_bytes());
    bytes[2] = block.value_type;
    bytes[3] = block.posting_encoding;
    bytes[4..8].copy_from_slice(
        &u32::try_from(block.entry_count)
            .map_err(|_| RangeError::Capacity)?
            .to_le_bytes(),
    );
    bytes[8..16].copy_from_slice(
        &u64::try_from(block.start)
            .map_err(|_| RangeError::Capacity)?
            .to_le_bytes(),
    );
    bytes[16..20].copy_from_slice(
        &u32::try_from(block.posting_count)
            .map_err(|_| RangeError::Capacity)?
            .to_le_bytes(),
    );
    bytes[24..32].copy_from_slice(
        &u64::try_from(posting_offset)
            .map_err(|_| RangeError::Capacity)?
            .to_le_bytes(),
    );
    bytes[32..40].copy_from_slice(
        &u64::try_from(posting_length)
            .map_err(|_| RangeError::Capacity)?
            .to_le_bytes(),
    );
    bytes[40..44].copy_from_slice(&block.posting_checksum.to_le_bytes());
    let checksum = crc32c::crc32c(&bytes[0..44]);
    bytes[44..48].copy_from_slice(&checksum.to_le_bytes());
    Ok(bytes)
}

/// Mmap-backed sorted range run.
#[derive(Debug)]
pub struct RangeIndex {
    mapping: MappedFile,
    payload_length: usize,
    entry_count: usize,
    entries_offset: usize,
    value_block_count: usize,
    value_blocks_offset: usize,
    postings_offset: usize,
    field_runs: Vec<RangeFieldRun>,
}

#[derive(Debug)]
struct RangeFieldRun {
    field_id: u16,
    value_type: u8,
    start: usize,
    end: usize,
    value_block_start: usize,
    value_block_end: usize,
    minimum_key: Vec<u8>,
    maximum_key: Vec<u8>,
}

#[derive(Clone, Copy, Debug)]
struct RangeValueBlock {
    field_id: u16,
    value_type: u8,
    posting_encoding: u8,
    start: usize,
    entry_count: usize,
    posting_count: usize,
    posting_offset: usize,
    posting_length: usize,
}

/// Ordered cursor over one immutable range without materializing all matching identities.
#[derive(Debug)]
pub struct RangePostingCursor<'a> {
    index: &'a RangeIndex,
    estimate: u64,
    boundary_ids: Vec<u64>,
    full_block_start: usize,
    full_block_end: usize,
    mode: ImmutableRangeCursorMode,
    current: Option<u64>,
    last_work: usize,
}

#[derive(Debug)]
enum ImmutableRangeCursorMode {
    Heap {
        positions: Vec<usize>,
        candidates: BinaryHeap<Reverse<(u64, usize)>>,
        initialized: bool,
    },
    Probe,
}

impl RangePostingCursor<'_> {
    /// Upper-bound matching entry count used by the planner.
    pub fn estimated_cardinality(&self) -> u64 {
        self.estimate
    }

    /// Returns the first candidate identity greater than or equal to `target`.
    pub fn next_at_or_after(&mut self, target: u64) -> Result<Option<u64>, RangeError> {
        self.last_work = 0;
        if self.current.is_some_and(|current| current >= target) {
            return Ok(self.current);
        }
        let boundary = self
            .boundary_ids
            .get(
                self.boundary_ids
                    .partition_point(|document_id| *document_id < target),
            )
            .copied();
        let block_candidate = match &mut self.mode {
            ImmutableRangeCursorMode::Heap {
                positions,
                candidates,
                initialized,
            } => {
                if !*initialized {
                    let block_count = self.full_block_end.saturating_sub(self.full_block_start);
                    positions.resize(block_count, 0);
                    for (local_block, position_slot) in positions.iter_mut().enumerate() {
                        self.last_work = self.last_work.saturating_add(1);
                        let block_ordinal = self.full_block_start + local_block;
                        if let Some((document_id, position)) =
                            self.index.value_block_seek(block_ordinal, target, 0)?
                        {
                            *position_slot = position;
                            candidates.push(Reverse((document_id, local_block)));
                        }
                    }
                    *initialized = true;
                } else {
                    while candidates
                        .peek()
                        .is_some_and(|Reverse((document_id, _))| *document_id < target)
                    {
                        let Some(Reverse((_, local_block))) = candidates.pop() else {
                            break;
                        };
                        self.last_work = self.last_work.saturating_add(1);
                        let block_ordinal = self.full_block_start + local_block;
                        let start = positions[local_block].saturating_add(1);
                        if let Some((document_id, position)) =
                            self.index.value_block_seek(block_ordinal, target, start)?
                        {
                            positions[local_block] = position;
                            candidates.push(Reverse((document_id, local_block)));
                        }
                    }
                }
                candidates
                    .peek()
                    .map(|Reverse((document_id, _))| *document_id)
            }
            ImmutableRangeCursorMode::Probe => {
                let mut candidate = None;
                for block_ordinal in self.full_block_start..self.full_block_end {
                    self.last_work = self.last_work.saturating_add(1);
                    if let Some((document_id, _)) =
                        self.index.value_block_seek(block_ordinal, target, 0)?
                    {
                        candidate = Some(
                            candidate.map_or(document_id, |current: u64| current.min(document_id)),
                        );
                    }
                }
                candidate
            }
        };
        self.current = match (boundary, block_candidate) {
            (Some(left), Some(right)) => Some(left.min(right)),
            (Some(value), None) | (None, Some(value)) => Some(value),
            (None, None) => None,
        };
        Ok(self.current)
    }

    /// Returns and clears mapped block probes performed by the last seek.
    pub fn take_last_work(&mut self) -> usize {
        std::mem::take(&mut self.last_work)
    }
}

impl RangeIndex {
    /// Opens and validates ordering and every fixed entry.
    pub fn open(path: &Path) -> Result<Self, RangeError> {
        let mapping = MappedFile::open(path, FileKind::Range, None)?;
        let payload = mapping.first_block(RANGE_BLOCK_KIND)?.payload;
        if payload.len() < IMMUTABLE_V1_HEADER_LEN
            || !matches!(&payload[0..8], value if value == IMMUTABLE_V1_MAGIC || value == IMMUTABLE_V2_MAGIC)
        {
            return Err(RangeError::Corrupt("immutable header"));
        }
        let version_two = &payload[0..8] == IMMUTABLE_V2_MAGIC;
        if version_two && payload.len() < IMMUTABLE_V2_HEADER_LEN {
            return Err(RangeError::Corrupt("immutable v2 header"));
        }
        let entry_count = usize_from_u64(read_u64(payload, 8)?)?;
        let entries_offset = usize_from_u64(read_u64(payload, 16)?)?;
        let entries_length = usize_from_u64(read_u64(payload, 24)?)?;
        if entries_length != entry_count.saturating_mul(ENTRY_LEN)
            || entries_offset
                < if version_two {
                    IMMUTABLE_V2_HEADER_LEN
                } else {
                    IMMUTABLE_V1_HEADER_LEN
                }
        {
            return Err(RangeError::Corrupt("immutable count"));
        }
        checked_slice(payload, entries_offset, entries_length)?;
        let (value_block_count, value_blocks_offset, postings_offset) = if version_two {
            let count = usize_from_u64(read_u64(payload, 32)?)?;
            let offset = usize_from_u64(read_u64(payload, 40)?)?;
            let length = usize_from_u64(read_u64(payload, 48)?)?;
            let postings = usize_from_u64(read_u64(payload, 56)?)?;
            if length != count.saturating_mul(VALUE_BLOCK_DIRECTORY_LEN)
                || offset != entries_offset.saturating_add(entries_length)
                || postings != offset.saturating_add(length)
            {
                return Err(RangeError::Corrupt("range value block directory"));
            }
            checked_slice(payload, offset, length)?;
            (count, offset, postings)
        } else {
            (0, 0, payload.len())
        };
        let mut index = Self {
            payload_length: payload.len(),
            mapping,
            entry_count,
            entries_offset,
            value_block_count,
            value_blocks_offset,
            postings_offset,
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
                    value_block_start: 0,
                    value_block_end: 0,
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
                value_block_start: 0,
                value_block_end: 0,
                minimum_key: run_minimum_key,
                maximum_key: previous.key,
            });
        }
        if version_two {
            index.validate_and_attach_value_blocks()?;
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

    /// Opens an ordered direct-seek cursor when this run contains V2 value-block postings.
    pub fn posting_cursor(
        &self,
        term: &RangeTerm,
    ) -> Result<Option<RangePostingCursor<'_>>, RangeError> {
        if self.value_block_count == 0 {
            return Ok(None);
        }
        let (low, high) = self.matching_ordinals(term)?;
        let Ok(run_ordinal) = self
            .field_runs
            .binary_search_by_key(&(term.field_id, term.value_type), |run| {
                (run.field_id, run.value_type)
            })
        else {
            return Ok(Some(self.empty_posting_cursor()));
        };
        let run = &self.field_runs[run_ordinal];
        if low == high {
            return Ok(Some(self.empty_posting_cursor()));
        }
        let run_length = run.end.saturating_sub(run.start);
        let run_block_count = run.value_block_end.saturating_sub(run.value_block_start);
        if run_length == 0 || run_block_count == 0 || low < run.start || high > run.end {
            return Err(RangeError::Corrupt("range cursor run"));
        }
        let low_relative = low - run.start;
        let high_relative = high - run.start;
        let first_full_relative = low_relative.div_ceil(IMMUTABLE_VALUE_BLOCK_ENTRIES);
        let full_end_relative = if high_relative == run_length {
            run_block_count
        } else {
            high_relative / IMMUTABLE_VALUE_BLOCK_ENTRIES
        };
        let (full_block_start, full_block_end, mut boundary_ids) =
            if first_full_relative < full_end_relative {
                let prefix_end = run
                    .start
                    .saturating_add(first_full_relative * IMMUTABLE_VALUE_BLOCK_ENTRIES)
                    .min(high);
                let suffix_start = if full_end_relative == run_block_count {
                    run.end
                } else {
                    run.start
                        .saturating_add(full_end_relative * IMMUTABLE_VALUE_BLOCK_ENTRIES)
                }
                .max(low);
                let mut boundary = self.collect_entry_documents(low, prefix_end)?;
                boundary.extend(self.collect_entry_documents(suffix_start, high)?);
                (
                    run.value_block_start + first_full_relative,
                    run.value_block_start + full_end_relative,
                    boundary,
                )
            } else {
                (
                    run.value_block_start,
                    run.value_block_start,
                    self.collect_entry_documents(low, high)?,
                )
            };
        boundary_ids.sort_unstable();
        boundary_ids.dedup();
        let block_count = full_block_end.saturating_sub(full_block_start);
        let mode = if block_count <= MAX_HEAP_CURSOR_BLOCKS {
            ImmutableRangeCursorMode::Heap {
                positions: Vec::new(),
                candidates: BinaryHeap::new(),
                initialized: false,
            }
        } else {
            ImmutableRangeCursorMode::Probe
        };
        Ok(Some(RangePostingCursor {
            index: self,
            estimate: u64::try_from(high.saturating_sub(low)).unwrap_or(u64::MAX),
            boundary_ids,
            full_block_start,
            full_block_end,
            mode,
            current: None,
            last_work: 0,
        }))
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

    fn empty_posting_cursor(&self) -> RangePostingCursor<'_> {
        RangePostingCursor {
            index: self,
            estimate: 0,
            boundary_ids: Vec::new(),
            full_block_start: 0,
            full_block_end: 0,
            mode: ImmutableRangeCursorMode::Heap {
                positions: Vec::new(),
                candidates: BinaryHeap::new(),
                initialized: false,
            },
            current: None,
            last_work: 0,
        }
    }

    fn collect_entry_documents(&self, start: usize, end: usize) -> Result<Vec<u64>, RangeError> {
        let mut documents = Vec::new();
        documents
            .try_reserve_exact(end.saturating_sub(start))
            .map_err(|_| RangeError::Capacity)?;
        for ordinal in start..end {
            documents.push(self.entry_document_id(ordinal)?);
        }
        Ok(documents)
    }

    fn validate_and_attach_value_blocks(&mut self) -> Result<(), RangeError> {
        if self.entry_count == 0 {
            if self.value_block_count != 0 || self.postings_offset != self.payload_length {
                return Err(RangeError::Corrupt("empty range value blocks"));
            }
            return Ok(());
        }
        if self.value_block_count == 0 {
            return Err(RangeError::Corrupt("missing range value blocks"));
        }
        let mut expected_entry_start = 0_usize;
        let mut expected_posting_offset = self.postings_offset;
        let mut block_field_runs = Vec::new();
        let mut active_identity = None;
        let mut active_start = 0_usize;
        for block_ordinal in 0..self.value_block_count {
            let block = self.value_block(block_ordinal)?;
            if block.entry_count == 0
                || block.entry_count > IMMUTABLE_VALUE_BLOCK_ENTRIES
                || block.start != expected_entry_start
                || block.posting_count == 0
                || block.posting_count > block.entry_count
                || block.posting_length
                    != posting_length(block.posting_count, block.posting_encoding)?
                || block.posting_offset != expected_posting_offset
            {
                return Err(RangeError::Corrupt("range value block bounds"));
            }
            let entry_end = block
                .start
                .checked_add(block.entry_count)
                .ok_or(RangeError::Corrupt("range value block entries"))?;
            if entry_end > self.entry_count {
                return Err(RangeError::Corrupt("range value block entries"));
            }
            let first = self.entry(block.start)?;
            let last = self.entry(entry_end - 1)?;
            let identity = (block.field_id, block.value_type);
            if (first.field_id, first.value_type) != identity
                || (last.field_id, last.value_type) != identity
            {
                return Err(RangeError::Corrupt("range value block field"));
            }
            let expected_documents = (block.start..entry_end)
                .map(|ordinal| self.entry_document_id(ordinal))
                .collect::<Result<BTreeSet<_>, _>>()?;
            if expected_documents.len() != block.posting_count {
                return Err(RangeError::Corrupt("range value block posting count"));
            }
            let mut prior = 0_u64;
            for (posting_ordinal, expected) in expected_documents.into_iter().enumerate() {
                let document_id = self.value_block_document_id(&block, posting_ordinal)?;
                if document_id == 0 || document_id <= prior || document_id != expected {
                    return Err(RangeError::Corrupt("range value block posting order"));
                }
                prior = document_id;
            }
            match active_identity {
                None => active_identity = Some(identity),
                Some(current) if current != identity => {
                    block_field_runs.push((current, active_start, block_ordinal));
                    active_identity = Some(identity);
                    active_start = block_ordinal;
                }
                Some(_) => {}
            }
            expected_entry_start = entry_end;
            expected_posting_offset = block
                .posting_offset
                .checked_add(block.posting_length)
                .ok_or(RangeError::Corrupt("range value block posting"))?;
        }
        if let Some(identity) = active_identity {
            block_field_runs.push((identity, active_start, self.value_block_count));
        }
        if expected_entry_start != self.entry_count
            || expected_posting_offset != self.payload_length
            || block_field_runs.len() != self.field_runs.len()
        {
            return Err(RangeError::Corrupt("range value block coverage"));
        }
        for (run, (identity, block_start, block_end)) in
            self.field_runs.iter_mut().zip(block_field_runs)
        {
            if (run.field_id, run.value_type) != identity {
                return Err(RangeError::Corrupt("range value block run"));
            }
            run.value_block_start = block_start;
            run.value_block_end = block_end;
        }
        Ok(())
    }

    fn value_block(&self, ordinal: usize) -> Result<RangeValueBlock, RangeError> {
        if ordinal >= self.value_block_count {
            return Err(RangeError::Corrupt("range value block ordinal"));
        }
        let relative = ordinal
            .checked_mul(VALUE_BLOCK_DIRECTORY_LEN)
            .and_then(|value| self.value_blocks_offset.checked_add(value))
            .ok_or(RangeError::Corrupt("range value block directory"))?;
        let bytes = checked_slice(self.payload()?, relative, VALUE_BLOCK_DIRECTORY_LEN)?;
        if !matches!(bytes[3], POSTING_ABSOLUTE_U64 | POSTING_BASE_DELTA_U32)
            || bytes[20..24].iter().any(|byte| *byte != 0)
            || read_u32(bytes, 44)? != crc32c::crc32c(&bytes[0..44])
        {
            return Err(RangeError::Corrupt("range value block directory checksum"));
        }
        let posting_offset = usize_from_u64(read_u64(bytes, 24)?)?;
        let posting_length = usize_from_u64(read_u64(bytes, 32)?)?;
        let posting = checked_slice(self.payload()?, posting_offset, posting_length)?;
        if read_u32(bytes, 40)? != crc32c::crc32c(posting) {
            return Err(RangeError::Corrupt("range value block posting checksum"));
        }
        Ok(RangeValueBlock {
            field_id: read_u16(bytes, 0)?,
            value_type: bytes[2],
            posting_encoding: bytes[3],
            start: usize_from_u64(read_u64(bytes, 8)?)?,
            entry_count: usize::try_from(read_u32(bytes, 4)?)
                .map_err(|_| RangeError::Corrupt("range value block entry count"))?,
            posting_count: usize::try_from(read_u32(bytes, 16)?)
                .map_err(|_| RangeError::Corrupt("range value block posting count"))?,
            posting_offset,
            posting_length,
        })
    }

    fn value_block_document_id(
        &self,
        block: &RangeValueBlock,
        ordinal: usize,
    ) -> Result<u64, RangeError> {
        if ordinal >= block.posting_count {
            return Err(RangeError::Corrupt("range value block posting ordinal"));
        }
        match block.posting_encoding {
            POSTING_ABSOLUTE_U64 => {
                let relative = ordinal
                    .checked_mul(size_of::<u64>())
                    .and_then(|value| block.posting_offset.checked_add(value))
                    .ok_or(RangeError::Corrupt("range value block posting offset"))?;
                read_u64(self.payload()?, relative).map_err(Into::into)
            }
            POSTING_BASE_DELTA_U32 => {
                let base = read_u64(self.payload()?, block.posting_offset)?;
                if ordinal == 0 {
                    return Ok(base);
                }
                let relative = ordinal
                    .saturating_sub(1)
                    .checked_mul(size_of::<u32>())
                    .and_then(|value| value.checked_add(size_of::<u64>()))
                    .and_then(|value| block.posting_offset.checked_add(value))
                    .ok_or(RangeError::Corrupt("range value block posting offset"))?;
                base.checked_add(u64::from(read_u32(self.payload()?, relative)?))
                    .ok_or(RangeError::Corrupt("range value block posting delta"))
            }
            _ => Err(RangeError::Corrupt("range value block posting encoding")),
        }
    }

    fn value_block_seek(
        &self,
        block_ordinal: usize,
        target: u64,
        start: usize,
    ) -> Result<Option<(u64, usize)>, RangeError> {
        let block = self.value_block(block_ordinal)?;
        let mut low = start.min(block.posting_count);
        let mut high = block.posting_count;
        while low < high {
            let middle = low + (high - low) / 2;
            if self.value_block_document_id(&block, middle)? < target {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        if low == block.posting_count {
            Ok(None)
        } else {
            Ok(Some((self.value_block_document_id(&block, low)?, low)))
        }
    }

    fn payload(&self) -> Result<&[u8], RangeError> {
        let payload_offset = COMMON_HEADER_LEN
            .checked_add(BLOCK_HEADER_LEN)
            .ok_or(RangeError::Corrupt("payload offset"))?;
        Ok(checked_slice(
            self.mapping.bytes(),
            payload_offset,
            self.payload_length,
        )?)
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
        let relative = ordinal
            .checked_mul(ENTRY_LEN)
            .and_then(|value| self.entries_offset.checked_add(value))
            .ok_or(RangeError::Corrupt("entry offset"))?;
        Ok(checked_slice(self.payload()?, relative, ENTRY_LEN)?)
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

/// Ordered bounded-memory cursor over active range additions.
///
/// Removal markers are deliberately left to current-record validation. That keeps this cursor a
/// safe candidate superset without reconstructing a candidate-sized operation table.
#[derive(Debug)]
pub struct MutableRangePostingCursor<'a> {
    delta: &'a MutableRangeDelta,
    term: RangeTerm,
    batch_capacity: usize,
    batch: Vec<u64>,
    position: usize,
    exhausted: bool,
    current: Option<u64>,
    last_work: usize,
}

impl MutableRangePostingCursor<'_> {
    /// Returns the first active addition identity greater than or equal to `target`.
    pub fn next_at_or_after(&mut self, target: u64) -> Result<Option<u64>, RangeError> {
        self.last_work = 0;
        if self.current.is_some_and(|current| current >= target) {
            return Ok(self.current);
        }
        let remaining = &self.batch[self.position..];
        self.position = self
            .position
            .saturating_add(remaining.partition_point(|document_id| *document_id < target));
        if let Some(document_id) = self.batch.get(self.position).copied() {
            self.current = Some(document_id);
            return Ok(self.current);
        }
        if self.exhausted {
            self.current = None;
            return Ok(None);
        }
        self.refill(target)?;
        self.current = self.batch.first().copied();
        Ok(self.current)
    }

    /// Returns and clears mapped entry probes performed by the last refill.
    pub fn take_last_work(&mut self) -> usize {
        std::mem::take(&mut self.last_work)
    }

    fn refill(&mut self, target: u64) -> Result<(), RangeError> {
        let mut selected = BinaryHeap::with_capacity(self.batch_capacity);
        let mut overflow = false;
        for block in &self.delta.blocks {
            if !block
                .matching_field(&self.term)
                .is_some_and(|field| field.overlaps(&self.term))
            {
                continue;
            }
            for ordinal in block.start..block.end {
                self.last_work = self.last_work.saturating_add(1);
                let entry = decode_mutable_entry_ref(self.delta.entry_bytes(ordinal)?)?;
                if entry.operation != 1
                    || entry.document_id < target
                    || (entry.field_id, entry.value_type)
                        != (self.term.field_id, self.term.value_type)
                    || !matches_term(entry.key, &self.term)
                {
                    continue;
                }
                if selected.len() < self.batch_capacity {
                    selected.push(entry.document_id);
                } else {
                    overflow = true;
                    if selected
                        .peek()
                        .is_some_and(|maximum| entry.document_id < *maximum)
                    {
                        selected.pop();
                        selected.push(entry.document_id);
                    }
                }
            }
        }
        self.batch = selected.into_vec();
        self.batch.sort_unstable();
        self.batch.dedup();
        self.position = 0;
        self.exhausted = !overflow;
        Ok(())
    }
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

    /// Opens an ordered cursor with bounded candidate memory.
    pub fn posting_cursor(
        &self,
        term: &RangeTerm,
        requested_batch: usize,
    ) -> Result<MutableRangePostingCursor<'_>, RangeError> {
        validate_term(term)?;
        Ok(MutableRangePostingCursor {
            delta: self,
            term: term.clone(),
            batch_capacity: requested_batch.clamp(1, MAX_MUTABLE_CURSOR_BATCH),
            batch: Vec::new(),
            position: 0,
            exhausted: false,
            current: None,
            last_work: 0,
        })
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
        let mut mutable_cursor = delta.posting_cursor(&term, 2).expect("mutable cursor");
        let mut mutable_candidates = Vec::new();
        let mut target = 1_u64;
        while let Some(document_id) = mutable_cursor
            .next_at_or_after(target)
            .expect("mutable cursor seek")
        {
            mutable_candidates.push(document_id);
            target = document_id.saturating_add(1);
        }
        assert_eq!(
            mutable_candidates,
            vec![4, 5, 6, 7],
            "the lazy mutable cursor is a safe superset; current-record validation rejects 4"
        );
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

    #[test]
    fn immutable_range_cursor_merges_direct_seek_blocks_and_bounded_boundaries() {
        let root = tempdir().expect("root");
        let mut builder = RangeBuilder::default();
        for value in 0_u64..1_536 {
            builder
                .add(RangeEntry {
                    field_id: 2,
                    value_type: 2,
                    key: value.to_be_bytes().to_vec(),
                    document_id: 1_536 - value,
                })
                .expect("builder add");
        }
        let (_, index) = builder
            .publish(&root.path().join("direct-seek-range.srt"), [6; 16], 1, 1)
            .expect("publish");
        let term = RangeTerm {
            field_id: 2,
            value_type: 2,
            lower: Some(RangeBound {
                key: 100_u64.to_be_bytes().to_vec(),
                inclusive: true,
            }),
            upper: Some(RangeBound {
                key: 1_399_u64.to_be_bytes().to_vec(),
                inclusive: true,
            }),
        };
        let expected = index.lookup(&term).expect("reference lookup");
        let mut cursor = index
            .posting_cursor(&term)
            .expect("cursor")
            .expect("v2 cursor");
        let mut actual = Vec::new();
        let mut target = 1_u64;
        while let Some(document_id) = cursor.next_at_or_after(target).expect("seek") {
            actual.push(document_id);
            target = document_id.saturating_add(1);
        }
        assert_eq!(actual, expected);
        assert_eq!(actual.len(), 1_300);
    }

    #[test]
    fn immutable_v1_range_remains_readable_through_owned_compatibility_lookup() {
        let root = tempdir().expect("root");
        let path = root.path().join("legacy-range.srt");
        let entries = [
            RangeEntry {
                field_id: 2,
                value_type: 2,
                key: vec![1],
                document_id: 10,
            },
            RangeEntry {
                field_id: 2,
                value_type: 2,
                key: vec![2],
                document_id: 20,
            },
        ];
        let entry_bytes = entries.len() * ENTRY_LEN;
        let mut builder = ImmutableFileBuilder::create(
            &path,
            FileKind::Range,
            [8; 16],
            1,
            1,
            IMMUTABLE_V1_HEADER_LEN + entry_bytes,
        )
        .expect("legacy builder");
        let mut header = [0_u8; IMMUTABLE_V1_HEADER_LEN];
        header[0..8].copy_from_slice(IMMUTABLE_V1_MAGIC);
        header[8..16].copy_from_slice(
            &u64::try_from(entries.len())
                .expect("entry count")
                .to_le_bytes(),
        );
        header[16..24].copy_from_slice(
            &u64::try_from(IMMUTABLE_V1_HEADER_LEN)
                .expect("header length")
                .to_le_bytes(),
        );
        header[24..32].copy_from_slice(
            &u64::try_from(entry_bytes)
                .expect("entry bytes")
                .to_le_bytes(),
        );
        builder.write_payload(0, &header).expect("legacy header");
        for (ordinal, entry) in entries.iter().enumerate() {
            builder
                .write_payload(
                    IMMUTABLE_V1_HEADER_LEN + ordinal * ENTRY_LEN,
                    &encode_entry(entry).expect("legacy entry"),
                )
                .expect("legacy write");
        }
        builder
            .publish(RANGE_BLOCK_KIND, 0)
            .expect("legacy publish");

        let index = RangeIndex::open(&path).expect("legacy open");
        let term = RangeTerm {
            field_id: 2,
            value_type: 2,
            lower: None,
            upper: None,
        };
        assert!(
            index
                .posting_cursor(&term)
                .expect("cursor support")
                .is_none()
        );
        assert_eq!(index.lookup(&term).expect("legacy lookup"), vec![10, 20]);
    }
}
