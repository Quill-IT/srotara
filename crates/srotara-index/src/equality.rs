//! Immutable mmap-native exact dictionaries and adaptive equality postings.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use srotara_storage::{
    BLOCK_HEADER_LEN, COMMON_HEADER_LEN, FileKind, ImmutableFileBuilder, MappedFile, PublishedFile,
    StorageError, checked_slice, read_u16, read_u32, read_u64,
};

use crate::PrimaryError;
const DICTIONARY_BLOCK_KIND: u16 = 6;
const POSTING_BLOCK_KIND: u16 = 7;
const DICTIONARY_HEADER_LEN: usize = 64;
const TERM_ENTRY_LEN: usize = 48;
const POSTING_HEADER_LEN: usize = 32;
const DEFAULT_BUILD_BUDGET: usize = 128 * 1024 * 1024;

/// Stable posting representation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum PostingRepresentation {
    /// Up to four literal IDs.
    Inline = 1,
    /// Sorted unsigned delta varints.
    SparseDelta = 2,
    /// Portable high-48/low-16 array/bitmap containers.
    Roaring = 3,
    /// Base-relative dense bitmap.
    Dense = 4,
}

impl TryFrom<u8> for PostingRepresentation {
    type Error = EqualityError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Inline),
            2 => Ok(Self::SparseDelta),
            3 => Ok(Self::Roaring),
            4 => Ok(Self::Dense),
            _ => Err(EqualityError::Corrupt("posting representation")),
        }
    }
}

/// Exact term identity.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct EqualityTerm {
    /// Stable field ID.
    pub field_id: u16,
    /// Storage value-type tag.
    pub value_type: u8,
    /// Whole-value null marker.
    pub is_null: bool,
    /// Canonical scalar bytes; empty only for null or empty bytes/string.
    pub value: Vec<u8>,
}

/// Equality index failure.
#[derive(Debug, thiserror::Error)]
pub enum EqualityError {
    /// Checked storage failure.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// Primary/index shared storage boundary failure.
    #[error(transparent)]
    Primary(#[from] PrimaryError),
    /// Builder exceeded its configured heap budget.
    #[error("equality builder memory budget exhausted")]
    Budget,
    /// Invalid or corrupt exact index.
    #[error("equality index corruption: {0}")]
    Corrupt(&'static str),
}

/// Published dictionary/posting pair.
#[derive(Clone, Debug)]
pub struct PublishedEquality {
    /// Dictionary file.
    pub dictionary: PublishedFile,
    /// Posting file.
    pub postings: PublishedFile,
}

/// Bounded generation builder.
#[derive(Debug)]
pub struct EqualityBuilder {
    terms: BTreeMap<EqualityTerm, BTreeSet<u64>>,
    accounted_bytes: usize,
    budget_bytes: usize,
}

impl Default for EqualityBuilder {
    fn default() -> Self {
        Self::new(DEFAULT_BUILD_BUDGET)
    }
}

impl EqualityBuilder {
    /// Creates a builder with an explicit memory admission limit.
    pub fn new(budget_bytes: usize) -> Self {
        Self {
            terms: BTreeMap::new(),
            accounted_bytes: 0,
            budget_bytes,
        }
    }

    /// Adds one exact term/document pair. Duplicate array values collapse naturally.
    pub fn add(&mut self, term: EqualityTerm, document_id: u64) -> Result<(), EqualityError> {
        if document_id == 0
            || term.value_type == 0
            || (!term.is_null && term.value.len() > u32::MAX as usize)
        {
            return Err(EqualityError::Corrupt("term identity"));
        }
        let new_term = !self.terms.contains_key(&term);
        let term_bytes = if new_term {
            TERM_ENTRY_LEN.saturating_add(term.value.len())
        } else {
            0
        };
        let set = self.terms.entry(term).or_default();
        let new_document = set.insert(document_id);
        let addition = term_bytes.saturating_add(if new_document { 16 } else { 0 });
        self.accounted_bytes = self
            .accounted_bytes
            .checked_add(addition)
            .ok_or(EqualityError::Budget)?;
        if self.accounted_bytes > self.budget_bytes {
            return Err(EqualityError::Budget);
        }
        Ok(())
    }

    /// Number of distinct dictionary terms.
    pub fn term_count(&self) -> usize {
        self.terms.len()
    }

    /// Publishes exact dictionary and posting mappings.
    #[allow(clippy::too_many_arguments)]
    pub fn publish(
        self,
        dictionary_path: &Path,
        posting_path: &Path,
        collection_id: [u8; 16],
        schema_version: u32,
        generation: u64,
    ) -> Result<(PublishedEquality, EqualityIndex), EqualityError> {
        let mut posting_data = Vec::new();
        let mut entries = Vec::with_capacity(self.terms.len());
        let mut values = Vec::new();
        for (term, documents) in self.terms {
            let ids = documents.into_iter().collect::<Vec<_>>();
            let representation = choose_representation(&ids)?;
            let encoded = encode_posting(representation, &ids)?;
            let posting_offset = POSTING_HEADER_LEN
                .checked_add(posting_data.len())
                .ok_or(EqualityError::Budget)?;
            posting_data.extend_from_slice(&encoded);
            pad8(&mut posting_data);
            let value_offset = values.len();
            values.extend_from_slice(&term.value);
            entries.push(BuilderEntry {
                term,
                value_offset,
                posting_offset,
                posting_length: encoded.len(),
                representation,
                cardinality: ids.len(),
                minimum_document_id: ids[0],
            });
        }

        let posting_payload_length = POSTING_HEADER_LEN
            .checked_add(posting_data.len())
            .ok_or(EqualityError::Budget)?;
        let mut posting_builder = ImmutableFileBuilder::create(
            posting_path,
            FileKind::Posting,
            collection_id,
            schema_version,
            generation,
            posting_payload_length,
        )?;
        let mut posting_header = [0_u8; POSTING_HEADER_LEN];
        posting_header[0..8].copy_from_slice(b"SRTRPST1");
        posting_header[8..16].copy_from_slice(
            &u64::try_from(entries.len())
                .map_err(|_| EqualityError::Budget)?
                .to_le_bytes(),
        );
        posting_header[16..24].copy_from_slice(
            &u64::try_from(POSTING_HEADER_LEN)
                .map_err(|_| EqualityError::Budget)?
                .to_le_bytes(),
        );
        posting_header[24..32].copy_from_slice(
            &u64::try_from(posting_data.len())
                .map_err(|_| EqualityError::Budget)?
                .to_le_bytes(),
        );
        posting_builder.write_payload(0, &posting_header)?;
        posting_builder.write_payload(POSTING_HEADER_LEN, &posting_data)?;
        let published_postings = posting_builder.publish(POSTING_BLOCK_KIND, 0)?;

        let directory_length = entries
            .len()
            .checked_mul(TERM_ENTRY_LEN)
            .ok_or(EqualityError::Budget)?;
        let value_offset = DICTIONARY_HEADER_LEN
            .checked_add(directory_length)
            .ok_or(EqualityError::Budget)?;
        let dictionary_payload_length = value_offset
            .checked_add(values.len())
            .ok_or(EqualityError::Budget)?;
        let mut dictionary_builder = ImmutableFileBuilder::create(
            dictionary_path,
            FileKind::Dictionary,
            collection_id,
            schema_version,
            generation,
            dictionary_payload_length,
        )?;
        let mut dictionary_header = [0_u8; DICTIONARY_HEADER_LEN];
        dictionary_header[0..8].copy_from_slice(b"SRTRDCT1");
        dictionary_header[8..16].copy_from_slice(
            &u64::try_from(entries.len())
                .map_err(|_| EqualityError::Budget)?
                .to_le_bytes(),
        );
        dictionary_header[16..24].copy_from_slice(
            &u64::try_from(DICTIONARY_HEADER_LEN)
                .map_err(|_| EqualityError::Budget)?
                .to_le_bytes(),
        );
        dictionary_header[24..32].copy_from_slice(
            &u64::try_from(directory_length)
                .map_err(|_| EqualityError::Budget)?
                .to_le_bytes(),
        );
        dictionary_header[32..40].copy_from_slice(
            &u64::try_from(value_offset)
                .map_err(|_| EqualityError::Budget)?
                .to_le_bytes(),
        );
        dictionary_header[40..48].copy_from_slice(
            &u64::try_from(values.len())
                .map_err(|_| EqualityError::Budget)?
                .to_le_bytes(),
        );
        dictionary_builder.write_payload(0, &dictionary_header)?;
        for (ordinal, entry) in entries.iter().enumerate() {
            let mut bytes = [0_u8; TERM_ENTRY_LEN];
            bytes[0..2].copy_from_slice(&entry.term.field_id.to_le_bytes());
            bytes[2] = entry.term.value_type;
            bytes[3] = u8::from(entry.term.is_null);
            bytes[4..12].copy_from_slice(
                &u64::try_from(entry.value_offset)
                    .map_err(|_| EqualityError::Budget)?
                    .to_le_bytes(),
            );
            bytes[12..16].copy_from_slice(
                &u32::try_from(entry.term.value.len())
                    .map_err(|_| EqualityError::Budget)?
                    .to_le_bytes(),
            );
            bytes[16] = entry.representation as u8;
            bytes[24..32].copy_from_slice(
                &u64::try_from(entry.posting_offset)
                    .map_err(|_| EqualityError::Budget)?
                    .to_le_bytes(),
            );
            bytes[32..36].copy_from_slice(
                &u32::try_from(entry.posting_length)
                    .map_err(|_| EqualityError::Budget)?
                    .to_le_bytes(),
            );
            bytes[36..40].copy_from_slice(
                &u32::try_from(entry.cardinality)
                    .map_err(|_| EqualityError::Budget)?
                    .to_le_bytes(),
            );
            bytes[40..48].copy_from_slice(&entry.minimum_document_id.to_le_bytes());
            dictionary_builder
                .write_payload(DICTIONARY_HEADER_LEN + ordinal * TERM_ENTRY_LEN, &bytes)?;
        }
        dictionary_builder.write_payload(value_offset, &values)?;
        let published_dictionary = dictionary_builder.publish(DICTIONARY_BLOCK_KIND, 0)?;
        let index = EqualityIndex::open(dictionary_path, posting_path)?;
        Ok((
            PublishedEquality {
                dictionary: published_dictionary,
                postings: published_postings,
            },
            index,
        ))
    }
}

#[derive(Debug)]
struct BuilderEntry {
    term: EqualityTerm,
    value_offset: usize,
    posting_offset: usize,
    posting_length: usize,
    representation: PostingRepresentation,
    cardinality: usize,
    minimum_document_id: u64,
}

/// Mmap-backed exact dictionary and posting reader.
#[derive(Debug)]
pub struct EqualityIndex {
    dictionary: MappedFile,
    postings: MappedFile,
    dictionary_payload_length: usize,
    posting_payload_length: usize,
    term_count: usize,
    directory_offset: usize,
    value_offset: usize,
    value_length: usize,
}

/// Ordered cursor over one immutable equality posting.
#[derive(Debug)]
pub struct EqualityPostingCursor<'a> {
    inner: EqualityPostingCursorInner<'a>,
    current: Option<u64>,
}

#[derive(Debug)]
enum EqualityPostingCursorInner<'a> {
    Dense {
        bytes: &'a [u8],
        base: u64,
        span: u64,
    },
    Owned {
        ids: Vec<u64>,
        position: usize,
    },
}

impl EqualityPostingCursor<'_> {
    /// Returns the first posting identity greater than or equal to `target`.
    pub fn next_at_or_after(&mut self, target: u64) -> Result<Option<u64>, EqualityError> {
        if self.current.is_some_and(|current| current >= target) {
            return Ok(self.current);
        }
        self.current = match &mut self.inner {
            EqualityPostingCursorInner::Dense { bytes, base, span } => {
                dense_next_at_or_after(bytes, *base, *span, target)?
            }
            EqualityPostingCursorInner::Owned { ids, position } => {
                let remaining = &ids[*position..];
                *position = position.saturating_add(remaining.partition_point(|id| *id < target));
                ids.get(*position).copied()
            }
        };
        Ok(self.current)
    }
}

impl EqualityIndex {
    /// Opens and validates both files and every dictionary reference.
    pub fn open(dictionary_path: &Path, posting_path: &Path) -> Result<Self, EqualityError> {
        let dictionary = MappedFile::open(dictionary_path, FileKind::Dictionary, None)?;
        let postings = MappedFile::open(posting_path, FileKind::Posting, None)?;
        if dictionary.header().collection_id != postings.header().collection_id
            || dictionary.header().schema_version != postings.header().schema_version
            || dictionary.header().creation_sequence != postings.header().creation_sequence
        {
            return Err(EqualityError::Corrupt("dictionary/posting identity"));
        }
        let dictionary_payload = dictionary.first_block(DICTIONARY_BLOCK_KIND)?.payload;
        let posting_payload = postings.first_block(POSTING_BLOCK_KIND)?.payload;
        if dictionary_payload.len() < DICTIONARY_HEADER_LEN
            || posting_payload.len() < POSTING_HEADER_LEN
            || &dictionary_payload[0..8] != b"SRTRDCT1"
            || &posting_payload[0..8] != b"SRTRPST1"
        {
            return Err(EqualityError::Corrupt("equality header"));
        }
        let term_count = usize_from_u64(read_u64(dictionary_payload, 8)?)?;
        let directory_offset = usize_from_u64(read_u64(dictionary_payload, 16)?)?;
        let directory_length = usize_from_u64(read_u64(dictionary_payload, 24)?)?;
        let value_offset = usize_from_u64(read_u64(dictionary_payload, 32)?)?;
        let value_length = usize_from_u64(read_u64(dictionary_payload, 40)?)?;
        if directory_length != term_count.saturating_mul(TERM_ENTRY_LEN)
            || read_u64(posting_payload, 8)?
                != u64::try_from(term_count).map_err(|_| EqualityError::Corrupt("term count"))?
        {
            return Err(EqualityError::Corrupt("equality counts"));
        }
        checked_slice(dictionary_payload, directory_offset, directory_length)?;
        checked_slice(dictionary_payload, value_offset, value_length)?;
        let dictionary_payload_length = dictionary_payload.len();
        let posting_payload_length = posting_payload.len();
        let index = Self {
            dictionary,
            postings,
            dictionary_payload_length,
            posting_payload_length,
            term_count,
            directory_offset,
            value_offset,
            value_length,
        };
        let mut prior: Option<EqualityTerm> = None;
        for ordinal in 0..term_count {
            let term = index.term(ordinal)?;
            if prior.as_ref().is_some_and(|value| value >= &term) {
                return Err(EqualityError::Corrupt("dictionary ordering"));
            }
            index.decode_entry(ordinal)?;
            prior = Some(term);
        }
        Ok(index)
    }

    /// Returns exact posting IDs and representation, or an empty result.
    pub fn lookup(
        &self,
        term: &EqualityTerm,
    ) -> Result<Option<(PostingRepresentation, Vec<u64>)>, EqualityError> {
        let mut low = 0_usize;
        let mut high = self.term_count;
        while low < high {
            let middle = low + (high - low) / 2;
            match self.compare_term(middle, term)? {
                std::cmp::Ordering::Less => low = middle + 1,
                std::cmp::Ordering::Greater => high = middle,
                std::cmp::Ordering::Equal => {
                    let (representation, ids) = self.decode_entry(middle)?;
                    return Ok(Some((representation, ids)));
                }
            }
        }
        Ok(None)
    }

    /// Opens an ordered posting cursor without decoding dense bitmaps to a document-ID vector.
    pub fn posting_cursor(
        &self,
        term: &EqualityTerm,
    ) -> Result<Option<EqualityPostingCursor<'_>>, EqualityError> {
        let Some(ordinal) = self.find_ordinal(term)? else {
            return Ok(None);
        };
        let dictionary = self.dictionary_payload()?;
        let entry = self.entry(dictionary, ordinal)?;
        let representation = PostingRepresentation::try_from(entry[16])?;
        let offset = usize_from_u64(read_u64(entry, 24)?)?;
        let length = usize::try_from(read_u32(entry, 32)?)
            .map_err(|_| EqualityError::Corrupt("posting length"))?;
        let cardinality = usize::try_from(read_u32(entry, 36)?)
            .map_err(|_| EqualityError::Corrupt("posting cardinality"))?;
        let posting = checked_slice(self.posting_payload()?, offset, length)?;
        let inner = if representation == PostingRepresentation::Dense {
            if posting.len() < 16 {
                return Err(EqualityError::Corrupt("dense header"));
            }
            let base = read_u64(posting, 0)?;
            let span = read_u64(posting, 8)?;
            let words = usize::try_from(span.saturating_add(63) / 64)
                .map_err(|_| EqualityError::Corrupt("dense words"))?;
            if posting.len() != 16_usize.saturating_add(words.saturating_mul(8)) {
                return Err(EqualityError::Corrupt("dense length"));
            }
            EqualityPostingCursorInner::Dense {
                bytes: posting,
                base,
                span,
            }
        } else {
            let ids = decode_posting(representation, posting, cardinality)?;
            if ids.len() != cardinality
                || ids.first().copied() != Some(read_u64(entry, 40)?)
                || ids.windows(2).any(|pair| pair[0] >= pair[1])
            {
                return Err(EqualityError::Corrupt("posting content"));
            }
            EqualityPostingCursorInner::Owned { ids, position: 0 }
        };
        Ok(Some(EqualityPostingCursor {
            inner,
            current: None,
        }))
    }

    /// Exact stored cardinality without decoding the posting.
    pub fn cardinality(&self, term: &EqualityTerm) -> Result<u64, EqualityError> {
        let Some(ordinal) = self.find_ordinal(term)? else {
            return Ok(0);
        };
        let payload = self.dictionary_payload()?;
        Ok(u64::from(read_u32(self.entry(payload, ordinal)?, 36)?))
    }

    /// Total mapped bytes.
    pub fn mapped_bytes(&self) -> usize {
        self.dictionary
            .bytes()
            .len()
            .saturating_add(self.postings.bytes().len())
    }

    fn find_ordinal(&self, term: &EqualityTerm) -> Result<Option<usize>, EqualityError> {
        let mut low = 0_usize;
        let mut high = self.term_count;
        while low < high {
            let middle = low + (high - low) / 2;
            match self.compare_term(middle, term)? {
                std::cmp::Ordering::Less => low = middle + 1,
                std::cmp::Ordering::Greater => high = middle,
                std::cmp::Ordering::Equal => return Ok(Some(middle)),
            }
        }
        Ok(None)
    }

    fn compare_term(
        &self,
        ordinal: usize,
        candidate: &EqualityTerm,
    ) -> Result<std::cmp::Ordering, EqualityError> {
        let payload = self.dictionary_payload()?;
        let entry = self.entry(payload, ordinal)?;
        let field = read_u16(entry, 0)?;
        let value_type = entry[2];
        let is_null = entry[3] != 0;
        let value = self.entry_value(payload, entry)?;
        Ok((field, value_type, is_null, value).cmp(&(
            candidate.field_id,
            candidate.value_type,
            candidate.is_null,
            candidate.value.as_slice(),
        )))
    }

    fn term(&self, ordinal: usize) -> Result<EqualityTerm, EqualityError> {
        let payload = self.dictionary_payload()?;
        let entry = self.entry(payload, ordinal)?;
        Ok(EqualityTerm {
            field_id: read_u16(entry, 0)?,
            value_type: entry[2],
            is_null: entry[3] != 0,
            value: self.entry_value(payload, entry)?.to_vec(),
        })
    }

    fn decode_entry(
        &self,
        ordinal: usize,
    ) -> Result<(PostingRepresentation, Vec<u64>), EqualityError> {
        let dictionary = self.dictionary_payload()?;
        let entry = self.entry(dictionary, ordinal)?;
        let representation = PostingRepresentation::try_from(entry[16])?;
        let offset = usize_from_u64(read_u64(entry, 24)?)?;
        let length = usize::try_from(read_u32(entry, 32)?)
            .map_err(|_| EqualityError::Corrupt("posting length"))?;
        let cardinality = usize::try_from(read_u32(entry, 36)?)
            .map_err(|_| EqualityError::Corrupt("posting cardinality"))?;
        let posting = checked_slice(self.posting_payload()?, offset, length)?;
        let ids = decode_posting(representation, posting, cardinality)?;
        if ids.len() != cardinality
            || ids.first().copied() != Some(read_u64(entry, 40)?)
            || ids.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(EqualityError::Corrupt("posting content"));
        }
        Ok((representation, ids))
    }

    fn dictionary_payload(&self) -> Result<&[u8], EqualityError> {
        Ok(checked_slice(
            self.dictionary.bytes(),
            COMMON_HEADER_LEN + BLOCK_HEADER_LEN,
            self.dictionary_payload_length,
        )?)
    }

    fn posting_payload(&self) -> Result<&[u8], EqualityError> {
        Ok(checked_slice(
            self.postings.bytes(),
            COMMON_HEADER_LEN + BLOCK_HEADER_LEN,
            self.posting_payload_length,
        )?)
    }

    fn entry<'a>(&self, payload: &'a [u8], ordinal: usize) -> Result<&'a [u8], EqualityError> {
        if ordinal >= self.term_count {
            return Err(EqualityError::Corrupt("term ordinal"));
        }
        Ok(checked_slice(
            payload,
            self.directory_offset + ordinal * TERM_ENTRY_LEN,
            TERM_ENTRY_LEN,
        )?)
    }

    fn entry_value<'a>(&self, payload: &'a [u8], entry: &[u8]) -> Result<&'a [u8], EqualityError> {
        let relative = usize_from_u64(read_u64(entry, 4)?)?;
        let length = usize::try_from(read_u32(entry, 12)?)
            .map_err(|_| EqualityError::Corrupt("term length"))?;
        if relative
            .checked_add(length)
            .is_none_or(|end| end > self.value_length)
        {
            return Err(EqualityError::Corrupt("term bounds"));
        }
        Ok(checked_slice(
            payload,
            self.value_offset + relative,
            length,
        )?)
    }
}

fn dense_next_at_or_after(
    bytes: &[u8],
    base: u64,
    span: u64,
    target: u64,
) -> Result<Option<u64>, EqualityError> {
    let Some(mut relative) = target.max(base).checked_sub(base) else {
        return Ok(None);
    };
    if relative >= span {
        return Ok(None);
    }
    let word_count = span.saturating_add(63) / 64;
    let mut word_ordinal = relative / 64;
    while word_ordinal < word_count {
        let word_offset = 16_usize
            .checked_add(
                usize::try_from(word_ordinal)
                    .map_err(|_| EqualityError::Corrupt("dense word offset"))?
                    .saturating_mul(8),
            )
            .ok_or(EqualityError::Corrupt("dense word offset"))?;
        let mut word = read_u64(bytes, word_offset)?;
        let first_bit =
            u32::try_from(relative % 64).map_err(|_| EqualityError::Corrupt("dense bit offset"))?;
        word &= u64::MAX.checked_shl(first_bit).unwrap_or(0);
        if word != 0 {
            let candidate = word_ordinal
                .saturating_mul(64)
                .saturating_add(u64::from(word.trailing_zeros()));
            if candidate < span {
                return base
                    .checked_add(candidate)
                    .map(Some)
                    .ok_or(EqualityError::Corrupt("dense document identity"));
            }
            return Ok(None);
        }
        word_ordinal = word_ordinal.saturating_add(1);
        relative = word_ordinal.saturating_mul(64);
    }
    Ok(None)
}

fn choose_representation(ids: &[u64]) -> Result<PostingRepresentation, EqualityError> {
    if ids.is_empty() {
        return Err(EqualityError::Corrupt("empty posting"));
    }
    if ids.len() <= 4 {
        return Ok(PostingRepresentation::Inline);
    }
    let span = ids
        .last()
        .and_then(|last| last.checked_sub(ids[0]))
        .and_then(|value| value.checked_add(1))
        .ok_or(EqualityError::Corrupt("posting span"))?;
    if u64::try_from(ids.len())
        .map_err(|_| EqualityError::Budget)?
        .saturating_mul(8)
        >= span
    {
        Ok(PostingRepresentation::Dense)
    } else if ids.len() >= 4_096 {
        Ok(PostingRepresentation::Roaring)
    } else {
        Ok(PostingRepresentation::SparseDelta)
    }
}

fn encode_posting(
    representation: PostingRepresentation,
    ids: &[u64],
) -> Result<Vec<u8>, EqualityError> {
    match representation {
        PostingRepresentation::Inline => {
            let mut bytes = Vec::with_capacity(ids.len() * 8);
            for id in ids {
                bytes.extend_from_slice(&id.to_le_bytes());
            }
            Ok(bytes)
        }
        PostingRepresentation::SparseDelta => {
            let mut bytes = Vec::new();
            let mut prior = 0_u64;
            for id in ids {
                put_varint(id.saturating_sub(prior), &mut bytes);
                prior = *id;
            }
            Ok(bytes)
        }
        PostingRepresentation::Dense => {
            let base = ids[0];
            let span = ids
                .last()
                .and_then(|last| last.checked_sub(base))
                .and_then(|value| value.checked_add(1))
                .ok_or(EqualityError::Corrupt("dense span"))?;
            let word_count =
                usize::try_from(span.saturating_add(63) / 64).map_err(|_| EqualityError::Budget)?;
            let mut bytes = vec![0_u8; 16 + word_count * 8];
            bytes[0..8].copy_from_slice(&base.to_le_bytes());
            bytes[8..16].copy_from_slice(&span.to_le_bytes());
            for id in ids {
                let relative = id.saturating_sub(base);
                let word = usize::try_from(relative / 64).map_err(|_| EqualityError::Budget)?;
                let bit = relative % 64;
                let offset = 16 + word * 8;
                let current = read_u64(&bytes, offset)?;
                bytes[offset..offset + 8].copy_from_slice(&(current | (1 << bit)).to_le_bytes());
            }
            Ok(bytes)
        }
        PostingRepresentation::Roaring => encode_roaring(ids),
    }
}

fn decode_posting(
    representation: PostingRepresentation,
    bytes: &[u8],
    expected: usize,
) -> Result<Vec<u64>, EqualityError> {
    match representation {
        PostingRepresentation::Inline => {
            if bytes.len() != expected.saturating_mul(8) || expected > 4 {
                return Err(EqualityError::Corrupt("inline length"));
            }
            (0..expected)
                .map(|index| Ok(read_u64(bytes, index * 8)?))
                .collect()
        }
        PostingRepresentation::SparseDelta => {
            let mut ids = Vec::with_capacity(expected);
            let mut offset = 0_usize;
            let mut prior = 0_u64;
            while offset < bytes.len() {
                let delta = take_varint(bytes, &mut offset)?;
                prior = prior
                    .checked_add(delta)
                    .ok_or(EqualityError::Corrupt("delta overflow"))?;
                ids.push(prior);
            }
            Ok(ids)
        }
        PostingRepresentation::Dense => decode_dense(bytes, expected),
        PostingRepresentation::Roaring => decode_roaring(bytes, expected),
    }
}

fn encode_roaring(ids: &[u64]) -> Result<Vec<u8>, EqualityError> {
    let mut containers: BTreeMap<u64, Vec<u16>> = BTreeMap::new();
    for id in ids {
        containers
            .entry(id >> 16)
            .or_default()
            .push((*id & 0xffff) as u16);
    }
    let header_length = 8_usize
        .checked_add(containers.len().saturating_mul(24))
        .ok_or(EqualityError::Budget)?;
    let mut bytes = vec![0_u8; header_length];
    bytes[0..4].copy_from_slice(
        &u32::try_from(containers.len())
            .map_err(|_| EqualityError::Budget)?
            .to_le_bytes(),
    );
    let mut data = Vec::new();
    for (ordinal, (high, lows)) in containers.into_iter().enumerate() {
        let dense = lows.len() > 4_096;
        let relative = data.len();
        if dense {
            data.resize(relative + 8_192, 0);
            for low in &lows {
                let word = usize::from(*low / 64);
                let bit = u32::from(*low % 64);
                let offset = relative + word * 8;
                let current = read_u64(&data, offset)?;
                data[offset..offset + 8].copy_from_slice(&(current | (1_u64 << bit)).to_le_bytes());
            }
        } else {
            for low in &lows {
                data.extend_from_slice(&low.to_le_bytes());
            }
        }
        let entry = 8 + ordinal * 24;
        bytes[entry..entry + 8].copy_from_slice(&high.to_le_bytes());
        bytes[entry + 8..entry + 12].copy_from_slice(
            &u32::try_from(lows.len())
                .map_err(|_| EqualityError::Budget)?
                .to_le_bytes(),
        );
        bytes[entry + 12] = if dense { 2 } else { 1 };
        bytes[entry + 16..entry + 20].copy_from_slice(
            &u32::try_from(relative)
                .map_err(|_| EqualityError::Budget)?
                .to_le_bytes(),
        );
        bytes[entry + 20..entry + 24].copy_from_slice(
            &u32::try_from(data.len() - relative)
                .map_err(|_| EqualityError::Budget)?
                .to_le_bytes(),
        );
    }
    bytes.extend_from_slice(&data);
    Ok(bytes)
}

fn decode_roaring(bytes: &[u8], expected: usize) -> Result<Vec<u64>, EqualityError> {
    if bytes.len() < 8 {
        return Err(EqualityError::Corrupt("roaring header"));
    }
    let count = usize::try_from(read_u32(bytes, 0)?)
        .map_err(|_| EqualityError::Corrupt("container count"))?;
    let data_offset = 8_usize
        .checked_add(count.saturating_mul(24))
        .ok_or(EqualityError::Corrupt("container directory"))?;
    checked_slice(bytes, 0, data_offset)?;
    let mut ids = Vec::with_capacity(expected);
    let mut prior_high = None;
    for ordinal in 0..count {
        let entry = checked_slice(bytes, 8 + ordinal * 24, 24)?;
        let high = read_u64(entry, 0)?;
        if prior_high.is_some_and(|prior| prior >= high) {
            return Err(EqualityError::Corrupt("container ordering"));
        }
        prior_high = Some(high);
        let cardinality = usize::try_from(read_u32(entry, 8)?)
            .map_err(|_| EqualityError::Corrupt("container cardinality"))?;
        let kind = entry[12];
        let relative = usize::try_from(read_u32(entry, 16)?)
            .map_err(|_| EqualityError::Corrupt("container offset"))?;
        let length = usize::try_from(read_u32(entry, 20)?)
            .map_err(|_| EqualityError::Corrupt("container length"))?;
        let data = checked_slice(bytes, data_offset + relative, length)?;
        match kind {
            1 if length == cardinality.saturating_mul(2) => {
                let mut prior = None;
                for index in 0..cardinality {
                    let low = read_u16(data, index * 2)?;
                    if prior.is_some_and(|value| value >= low) {
                        return Err(EqualityError::Corrupt("array container ordering"));
                    }
                    prior = Some(low);
                    ids.push((high << 16) | u64::from(low));
                }
            }
            2 if length == 8_192 => {
                let before = ids.len();
                for low in 0..65_536_u64 {
                    if read_u64(data, usize::try_from(low / 64).unwrap_or(0) * 8)?
                        & (1_u64 << (low % 64))
                        != 0
                    {
                        ids.push((high << 16) | low);
                    }
                }
                if ids.len() - before != cardinality {
                    return Err(EqualityError::Corrupt("bitmap cardinality"));
                }
            }
            _ => return Err(EqualityError::Corrupt("container kind/length")),
        }
    }
    Ok(ids)
}

fn decode_dense(bytes: &[u8], expected: usize) -> Result<Vec<u64>, EqualityError> {
    if bytes.len() < 16 {
        return Err(EqualityError::Corrupt("dense header"));
    }
    let base = read_u64(bytes, 0)?;
    let span = read_u64(bytes, 8)?;
    let words = usize::try_from(span.saturating_add(63) / 64)
        .map_err(|_| EqualityError::Corrupt("dense words"))?;
    if bytes.len() != 16 + words.saturating_mul(8) {
        return Err(EqualityError::Corrupt("dense length"));
    }
    let mut ids = Vec::with_capacity(expected);
    for relative in 0..span {
        if read_u64(
            bytes,
            16 + usize::try_from(relative / 64)
                .map_err(|_| EqualityError::Corrupt("dense offset"))?
                * 8,
        )? & (1_u64 << (relative % 64))
            != 0
        {
            ids.push(base + relative);
        }
    }
    Ok(ids)
}

fn put_varint(mut value: u64, bytes: &mut Vec<u8>) {
    while value >= 0x80 {
        bytes.push((value as u8) | 0x80);
        value >>= 7;
    }
    bytes.push(value as u8);
}

fn take_varint(bytes: &[u8], offset: &mut usize) -> Result<u64, EqualityError> {
    let mut value = 0_u64;
    for shift in (0..=63).step_by(7) {
        let byte = *bytes
            .get(*offset)
            .ok_or(EqualityError::Corrupt("truncated varint"))?;
        *offset += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(EqualityError::Corrupt("varint overflow"))
}

fn pad8(bytes: &mut Vec<u8>) {
    let length = bytes.len().saturating_add(7) & !7;
    bytes.resize(length, 0);
}

fn usize_from_u64(value: u64) -> Result<usize, EqualityError> {
    usize::try_from(value).map_err(|_| EqualityError::Corrupt("usize conversion"))
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;
    use std::io::{Read, Seek, SeekFrom, Write};

    use tempfile::tempdir;

    use super::*;

    #[test]
    fn every_posting_representation_round_trips_through_mmaps() {
        let root = tempdir().expect("root");
        let mut builder = EqualityBuilder::default();
        let cases = [
            ("inline", vec![1, 7, 9]),
            ("sparse", (0..100).map(|value| value * 1_000 + 1).collect()),
            (
                "roaring",
                (0..5_000).map(|value| value * 1_000 + 1).collect(),
            ),
            ("dense", (1..=10_000).collect()),
        ];
        for (name, ids) in &cases {
            for id in ids {
                builder
                    .add(
                        EqualityTerm {
                            field_id: 1,
                            value_type: 1,
                            is_null: false,
                            value: name.as_bytes().to_vec(),
                        },
                        *id,
                    )
                    .expect("add");
            }
        }
        let dictionary = root.path().join("dictionary.srt");
        let postings = root.path().join("postings.srt");
        let (_, index) = builder
            .publish(&dictionary, &postings, [7; 16], 1, 1)
            .expect("publish");
        for (name, expected) in cases {
            let term = EqualityTerm {
                field_id: 1,
                value_type: 1,
                is_null: false,
                value: name.as_bytes().to_vec(),
            };
            let (representation, actual) = index.lookup(&term).expect("lookup").expect("term");
            assert_eq!(actual, expected);
            assert_eq!(
                representation,
                match name {
                    "inline" => PostingRepresentation::Inline,
                    "sparse" => PostingRepresentation::SparseDelta,
                    "roaring" => PostingRepresentation::Roaring,
                    "dense" => PostingRepresentation::Dense,
                    _ => unreachable!(),
                }
            );
            let mut cursor = index
                .posting_cursor(&term)
                .expect("cursor")
                .expect("posting");
            let mut cursor_ids = Vec::new();
            let mut target = 1_u64;
            while let Some(document_id) = cursor.next_at_or_after(target).expect("cursor next") {
                cursor_ids.push(document_id);
                target = document_id.saturating_add(1);
            }
            assert_eq!(cursor_ids, expected);
        }
    }

    #[test]
    fn dictionary_checksum_corruption_fails_closed() {
        let root = tempdir().expect("root");
        let dictionary = root.path().join("dictionary.srt");
        let postings = root.path().join("postings.srt");
        let mut builder = EqualityBuilder::default();
        builder
            .add(
                EqualityTerm {
                    field_id: 1,
                    value_type: 1,
                    is_null: false,
                    value: b"termterm".to_vec(),
                },
                1,
            )
            .expect("add");
        let (published, index) = builder
            .publish(&dictionary, &postings, [5; 16], 1, 1)
            .expect("publish");
        drop(index);
        drop(published);

        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&dictionary)
            .expect("open");
        let offset = u64::try_from(COMMON_HEADER_LEN + BLOCK_HEADER_LEN + DICTIONARY_HEADER_LEN)
            .expect("offset");
        file.seek(SeekFrom::Start(offset)).expect("seek");
        let mut byte = [0_u8; 1];
        file.read_exact(&mut byte).expect("read");
        byte[0] ^= 0x80;
        file.seek(SeekFrom::Start(offset)).expect("seek");
        file.write_all(&byte).expect("corrupt");
        file.sync_all().expect("sync");
        assert!(EqualityIndex::open(&dictionary, &postings).is_err());
    }

    #[test]
    fn empty_generation_is_a_valid_mapped_index() {
        let root = tempdir().expect("root");
        let dictionary = root.path().join("empty-dictionary.srt");
        let postings = root.path().join("empty-postings.srt");
        let (_, index) = EqualityBuilder::default()
            .publish(&dictionary, &postings, [6; 16], 1, 2)
            .expect("publish empty");
        assert_eq!(
            index
                .lookup(&EqualityTerm {
                    field_id: 1,
                    value_type: 1,
                    is_null: false,
                    value: b"missing".to_vec(),
                })
                .expect("lookup"),
            None
        );
    }
}
