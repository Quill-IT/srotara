//! Bounded mmap-native mutable exact dictionary and adaptive postings.

use std::collections::BTreeSet;
use std::path::Path;

use srotara_storage::{FileKind, MutableMappedFile, read_u16, read_u32, read_u64};
use xxhash_rust::xxh3::xxh3_64_with_seed;

use crate::{EqualityError, EqualityTerm, primary_seed};

const HEADER_OFFSET: usize = 64;
const HEADER_LEN: usize = 128;
const HEADER_MAGIC: &[u8; 8] = b"SRTREDL1";
const SLOT_LEN: usize = 64;
const NODE_LEN: usize = 24;
const OCCUPIED: u8 = 1;
const IS_NULL: u8 = 2;
const BITMAP_POSTING: u8 = 4;
const MAX_PROBES: usize = 64;
const MAX_LOAD_NUMERATOR: u64 = 7;
const MAX_LOAD_DENOMINATOR: u64 = 10;
const BITMAP_PROMOTION_THRESHOLD: u64 = 4_096;
const BITMAP_HEADER_LEN: usize = 32;
const BITMAP_WORD_LEN: usize = 16;
const BITMAP_MAGIC: &[u8; 8] = b"SRTMBM1\0";

/// Current-generation mmap dictionary with append-only posting chains.
#[derive(Debug)]
pub struct MutableEqualityDelta {
    mapping: MutableMappedFile,
    seed: u64,
    slot_count: usize,
    entry_count: u64,
    arena_tail: usize,
    node_count: u64,
}

/// Ordered cursor over one active-generation equality posting.
#[derive(Debug)]
pub struct MutableEqualityPostingCursor<'a> {
    inner: MutableEqualityPostingCursorInner<'a>,
    current: Option<u64>,
}

#[derive(Debug)]
enum MutableEqualityPostingCursorInner<'a> {
    Bitmap {
        delta: &'a MutableEqualityDelta,
        offset: usize,
        base_document_id: u64,
        capacity_bits: u64,
    },
    Owned {
        ids: Vec<u64>,
        position: usize,
    },
}

impl MutableEqualityPostingCursor<'_> {
    /// Returns the first posting identity greater than or equal to `target`.
    pub fn next_at_or_after(&mut self, target: u64) -> Result<Option<u64>, EqualityError> {
        if self.current.is_some_and(|current| current >= target) {
            return Ok(self.current);
        }
        self.current = match &mut self.inner {
            MutableEqualityPostingCursorInner::Bitmap {
                delta,
                offset,
                base_document_id,
                capacity_bits,
            } => {
                delta.bitmap_next_at_or_after(*offset, *base_document_id, *capacity_bits, target)?
            }
            MutableEqualityPostingCursorInner::Owned { ids, position } => {
                let remaining = &ids[*position..];
                *position = position.saturating_add(remaining.partition_point(|id| *id < target));
                ids.get(*position).copied()
            }
        };
        Ok(self.current)
    }
}

impl MutableEqualityDelta {
    /// Creates an empty bounded delta.
    pub fn create(
        path: &Path,
        collection_id: [u8; 16],
        schema_version: u32,
        generation: u64,
        capacity: usize,
    ) -> Result<Self, EqualityError> {
        if capacity < 64 * 1024 {
            return Err(EqualityError::Budget);
        }
        let available = capacity
            .checked_sub(HEADER_OFFSET + HEADER_LEN)
            .ok_or(EqualityError::Budget)?;
        let target_slots = (available / 8) / SLOT_LEN;
        let slot_count = floor_power_of_two(target_slots).max(64);
        let arena_tail = HEADER_OFFSET + HEADER_LEN + slot_count * SLOT_LEN;
        if arena_tail >= capacity {
            return Err(EqualityError::Budget);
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
            seed: primary_seed(collection_id) ^ 0x4551_5541_4c49_5459,
            slot_count,
            entry_count: 0,
            arena_tail,
            node_count: 0,
        };
        delta.write_header()?;
        delta.mapping.flush()?;
        Ok(delta)
    }

    /// Preflights all terms from one document without mutation.
    pub fn can_add(&self, terms: &[EqualityTerm], document_id: u64) -> Result<(), EqualityError> {
        if document_id == 0 {
            return Err(EqualityError::Corrupt("mutable document identity"));
        }
        let distinct = terms.iter().collect::<BTreeSet<_>>();
        let mut new_terms = 0_u64;
        let mut bytes = 0_usize;
        for term in distinct {
            validate_term(term)?;
            match self.find_slot(term)? {
                SlotSearch::Found(index) => {
                    let slot = self.slot(index)?;
                    bytes = bytes
                        .checked_add(if slot[23] & BITMAP_POSTING != 0 {
                            self.bitmap_growth_bytes(slot, document_id)?
                        } else {
                            NODE_LEN
                        })
                        .ok_or(EqualityError::Budget)?;
                }
                SlotSearch::Empty(_, _) => {
                    new_terms = new_terms.checked_add(1).ok_or(EqualityError::Budget)?;
                    bytes = bytes
                        .checked_add(NODE_LEN)
                        .ok_or(EqualityError::Budget)?
                        .checked_add(align8(term.value.len()))
                        .ok_or(EqualityError::Budget)?;
                }
            }
        }
        let next_entries = self
            .entry_count
            .checked_add(new_terms)
            .ok_or(EqualityError::Budget)?;
        if next_entries * MAX_LOAD_DENOMINATOR
            > u64::try_from(self.slot_count).map_err(|_| EqualityError::Budget)?
                * MAX_LOAD_NUMERATOR
            || self
                .arena_tail
                .checked_add(bytes)
                .is_none_or(|end| end > self.mapping.len())
        {
            return Err(EqualityError::Budget);
        }
        Ok(())
    }

    /// Adds one document to each distinct term posting.
    pub fn add_document(
        &mut self,
        terms: &[EqualityTerm],
        document_id: u64,
    ) -> Result<(), EqualityError> {
        if document_id == 0 {
            return Err(EqualityError::Corrupt("mutable document identity"));
        }
        self.can_add(terms, document_id)?;
        for term in terms.iter().collect::<BTreeSet<_>>() {
            self.add(term, document_id)?;
        }
        self.write_header()?;
        Ok(())
    }

    /// Looks up deduplicated candidate document IDs.
    pub fn lookup(&self, term: &EqualityTerm) -> Result<Vec<u64>, EqualityError> {
        let Some(mut cursor) = self.posting_cursor(term)? else {
            return Ok(Vec::new());
        };
        let mut documents = Vec::new();
        let mut target = 1_u64;
        while let Some(document_id) = cursor.next_at_or_after(target)? {
            documents.push(document_id);
            let Some(next) = document_id.checked_add(1) else {
                break;
            };
            target = next;
        }
        Ok(documents)
    }

    /// Opens an ordered posting cursor, borrowing promoted mapped bitmaps directly.
    pub fn posting_cursor(
        &self,
        term: &EqualityTerm,
    ) -> Result<Option<MutableEqualityPostingCursor<'_>>, EqualityError> {
        let SlotSearch::Found(index) = self.find_slot(term)? else {
            return Ok(None);
        };
        let slot = self.slot(index)?;
        validate_slot(slot)?;
        let posting_count = read_u64(slot, 32)?;
        if posting_count == 0 || (slot[23] & BITMAP_POSTING == 0 && posting_count > self.node_count)
        {
            return Err(EqualityError::Corrupt("mutable posting count"));
        }
        let inner = if slot[23] & BITMAP_POSTING != 0 {
            let offset = usize_from_u64(read_u64(slot, 24)?)?;
            let (base_document_id, capacity_bits) = self.validate_bitmap_header(offset)?;
            MutableEqualityPostingCursorInner::Bitmap {
                delta: self,
                offset,
                base_document_id,
                capacity_bits,
            }
        } else {
            MutableEqualityPostingCursorInner::Owned {
                ids: self.chain_lookup_from_slot(slot, posting_count)?,
                position: 0,
            }
        };
        Ok(Some(MutableEqualityPostingCursor {
            inner,
            current: None,
        }))
    }

    fn chain_lookup_from_slot(
        &self,
        slot: &[u8],
        posting_count: u64,
    ) -> Result<Vec<u64>, EqualityError> {
        let mut offset = usize_from_u64(read_u64(slot, 24)?)?;
        let mut visited = 0_u64;
        let mut documents = Vec::new();
        documents
            .try_reserve_exact(usize_from_u64(posting_count)?)
            .map_err(|_| EqualityError::Budget)?;
        let mut descending = true;
        let mut previous_document_id = u64::MAX;
        while offset != 0 {
            if visited >= posting_count {
                return Err(EqualityError::Corrupt("mutable posting cycle"));
            }
            let node = self.mapping.read(offset, NODE_LEN)?;
            if read_u32(node, 16)? != crc32c::crc32c(&node[0..16])
                || node[20..].iter().any(|byte| *byte != 0)
            {
                return Err(EqualityError::Corrupt("mutable posting checksum"));
            }
            let document_id = read_u64(node, 0)?;
            if document_id == 0 {
                return Err(EqualityError::Corrupt("mutable posting identity"));
            }
            descending &= previous_document_id >= document_id;
            previous_document_id = document_id;
            documents.push(document_id);
            offset = usize_from_u64(read_u64(node, 8)?)?;
            visited = visited.saturating_add(1);
        }
        if visited != posting_count {
            return Err(EqualityError::Corrupt("mutable posting count"));
        }
        if descending {
            documents.reverse();
        } else {
            documents.sort_unstable();
        }
        documents.dedup();
        Ok(documents)
    }

    /// Upper-bound posting cardinality without traversing mapped nodes.
    pub fn cardinality(&self, term: &EqualityTerm) -> Result<u64, EqualityError> {
        let SlotSearch::Found(index) = self.find_slot(term)? else {
            return Ok(0);
        };
        let slot = self.slot(index)?;
        validate_slot(slot)?;
        let posting_count = read_u64(slot, 32)?;
        if posting_count == 0 || (slot[23] & BITMAP_POSTING == 0 && posting_count > self.node_count)
        {
            return Err(EqualityError::Corrupt("mutable posting count"));
        }
        Ok(posting_count)
    }

    /// Mapped capacity.
    pub fn mapped_bytes(&self) -> usize {
        self.mapping.len()
    }

    /// Flushes dictionary and posting changes.
    pub fn flush(&self) -> Result<(), EqualityError> {
        self.mapping.flush()?;
        Ok(())
    }

    fn add(&mut self, term: &EqualityTerm, document_id: u64) -> Result<(), EqualityError> {
        match self.find_slot(term)? {
            SlotSearch::Found(index) => {
                let mut updated = [0_u8; SLOT_LEN];
                updated.copy_from_slice(self.slot(index)?);
                let count = read_u64(&updated, 32)?
                    .checked_add(1)
                    .ok_or(EqualityError::Budget)?;
                let posting_offset = if updated[23] & BITMAP_POSTING != 0 {
                    self.bitmap_insert_prevalidated(
                        usize_from_u64(read_u64(&updated, 24)?)?,
                        document_id,
                    )?
                } else {
                    self.append_node(document_id, read_u64(&updated, 24)?)?
                };
                updated[24..32].copy_from_slice(
                    &u64::try_from(posting_offset)
                        .map_err(|_| EqualityError::Budget)?
                        .to_le_bytes(),
                );
                updated[32..40].copy_from_slice(&count.to_le_bytes());
                if updated[23] & BITMAP_POSTING == 0 {
                    self.maybe_promote_bitmap(&mut updated)?;
                }
                write_slot_checksum(&mut updated);
                self.write_slot(index, &updated)?;
            }
            SlotSearch::Empty(index, distance) => {
                let value_offset = self.arena_tail;
                self.mapping.write(value_offset, &term.value)?;
                self.arena_tail = value_offset
                    .checked_add(align8(term.value.len()))
                    .ok_or(EqualityError::Budget)?;
                let node = self.append_node(document_id, 0)?;
                let mut slot = [0_u8; SLOT_LEN];
                slot[0..8].copy_from_slice(&term_fingerprint(term, self.seed).to_le_bytes());
                slot[8..16].copy_from_slice(
                    &u64::try_from(value_offset)
                        .map_err(|_| EqualityError::Budget)?
                        .to_le_bytes(),
                );
                slot[16..20].copy_from_slice(
                    &u32::try_from(term.value.len())
                        .map_err(|_| EqualityError::Budget)?
                        .to_le_bytes(),
                );
                slot[20..22].copy_from_slice(&term.field_id.to_le_bytes());
                slot[22] = term.value_type;
                slot[23] = OCCUPIED | if term.is_null { IS_NULL } else { 0 };
                slot[24..32].copy_from_slice(
                    &u64::try_from(node)
                        .map_err(|_| EqualityError::Budget)?
                        .to_le_bytes(),
                );
                slot[32..40].copy_from_slice(&1_u64.to_le_bytes());
                slot[40..42].copy_from_slice(
                    &u16::try_from(distance)
                        .map_err(|_| EqualityError::Budget)?
                        .to_le_bytes(),
                );
                write_slot_checksum(&mut slot);
                self.write_slot(index, &slot)?;
                self.entry_count = self.entry_count.saturating_add(1);
            }
        }
        Ok(())
    }

    fn append_node(&mut self, document_id: u64, next: u64) -> Result<usize, EqualityError> {
        let offset = self.arena_tail;
        let end = offset.checked_add(NODE_LEN).ok_or(EqualityError::Budget)?;
        if end > self.mapping.len() {
            return Err(EqualityError::Budget);
        }
        let mut node = [0_u8; NODE_LEN];
        node[0..8].copy_from_slice(&document_id.to_le_bytes());
        node[8..16].copy_from_slice(&next.to_le_bytes());
        let checksum = crc32c::crc32c(&node[0..16]);
        node[16..20].copy_from_slice(&checksum.to_le_bytes());
        self.mapping.write(offset, &node)?;
        self.arena_tail = end;
        self.node_count = self.node_count.saturating_add(1);
        Ok(offset)
    }

    fn maybe_promote_bitmap(&mut self, slot: &mut [u8; SLOT_LEN]) -> Result<(), EqualityError> {
        let posting_count = read_u64(slot, 32)?;
        if posting_count < BITMAP_PROMOTION_THRESHOLD || !posting_count.is_power_of_two() {
            return Ok(());
        }
        let documents = self.chain_lookup_from_slot(slot, posting_count)?;
        let Some((&minimum, &maximum)) = documents.first().zip(documents.last()) else {
            return Err(EqualityError::Corrupt("empty mutable posting"));
        };
        let span = maximum
            .checked_sub(minimum)
            .and_then(|value| value.checked_add(1))
            .ok_or(EqualityError::Corrupt("mutable posting span"))?;
        if u64::try_from(documents.len())
            .map_err(|_| EqualityError::Budget)?
            .saturating_mul(8)
            < span
        {
            return Ok(());
        }
        let base_document_id = bitmap_base(minimum);
        let relative_maximum = maximum
            .checked_sub(base_document_id)
            .ok_or(EqualityError::Corrupt("mutable bitmap span"))?;
        let capacity_bits = bitmap_capacity(relative_maximum)?;
        if self
            .arena_tail
            .checked_add(bitmap_block_len(capacity_bits)?)
            .is_none_or(|end| end > self.mapping.len())
        {
            return Ok(());
        }
        let offset = self.append_bitmap(&documents, base_document_id, capacity_bits)?;
        slot[23] |= BITMAP_POSTING;
        slot[24..32].copy_from_slice(
            &u64::try_from(offset)
                .map_err(|_| EqualityError::Budget)?
                .to_le_bytes(),
        );
        Ok(())
    }

    fn bitmap_growth_bytes(&self, slot: &[u8], document_id: u64) -> Result<usize, EqualityError> {
        let offset = usize_from_u64(read_u64(slot, 24)?)?;
        let (base_document_id, capacity_bits) = self.validate_bitmap_header(offset)?;
        let end_document_id = base_document_id
            .checked_add(capacity_bits)
            .ok_or(EqualityError::Corrupt("mutable bitmap bounds"))?;
        if document_id >= base_document_id && document_id < end_document_id {
            Ok(0)
        } else {
            let new_base = bitmap_base(base_document_id.min(document_id));
            let new_maximum = end_document_id.saturating_sub(1).max(document_id);
            let relative_maximum = new_maximum
                .checked_sub(new_base)
                .ok_or(EqualityError::Corrupt("mutable bitmap span"))?;
            bitmap_block_len(bitmap_capacity(relative_maximum)?)
        }
    }

    fn bitmap_insert_prevalidated(
        &mut self,
        offset: usize,
        document_id: u64,
    ) -> Result<usize, EqualityError> {
        // `add_document` performs a complete, mutation-free preflight of every term before
        // entering `add`, so this header was checksummed and bounds-validated moments ago.
        let header = self.mapping.read(offset, BITMAP_HEADER_LEN)?;
        let base_document_id = read_u64(header, 8)?;
        let capacity_bits = read_u64(header, 16)?;
        let end_document_id = base_document_id
            .checked_add(capacity_bits)
            .ok_or(EqualityError::Corrupt("mutable bitmap bounds"))?;
        if document_id >= base_document_id && document_id < end_document_id {
            self.set_bitmap_bit(offset, base_document_id, capacity_bits, document_id)?;
            return Ok(offset);
        }
        let new_base = bitmap_base(base_document_id.min(document_id));
        let relative_maximum = end_document_id
            .saturating_sub(1)
            .max(document_id)
            .checked_sub(new_base)
            .ok_or(EqualityError::Corrupt("mutable bitmap span"))?;
        let new_capacity_bits = bitmap_capacity(relative_maximum)?;
        let new_word_count = usize::try_from(new_capacity_bits.saturating_add(63) / 64)
            .map_err(|_| EqualityError::Budget)?;
        let mut words = Vec::new();
        words
            .try_reserve_exact(new_word_count)
            .map_err(|_| EqualityError::Budget)?;
        words.resize(new_word_count, 0_u64);
        let destination_start = usize::try_from((base_document_id - new_base) / 64)
            .map_err(|_| EqualityError::Budget)?;
        let old_word_count = usize::try_from(capacity_bits.saturating_add(63) / 64)
            .map_err(|_| EqualityError::Budget)?;
        for ordinal in 0..old_word_count {
            words[destination_start + ordinal] = self.bitmap_word(
                offset,
                u64::try_from(ordinal).map_err(|_| EqualityError::Budget)?,
            )?;
        }
        let relative_document_id = document_id
            .checked_sub(new_base)
            .ok_or(EqualityError::Corrupt("mutable bitmap identity"))?;
        let ordinal =
            usize::try_from(relative_document_id / 64).map_err(|_| EqualityError::Budget)?;
        words[ordinal] |= 1_u64 << (relative_document_id % 64);
        self.append_bitmap_words(&words, new_base, new_capacity_bits)
    }

    fn append_bitmap(
        &mut self,
        documents: &[u64],
        base_document_id: u64,
        capacity_bits: u64,
    ) -> Result<usize, EqualityError> {
        let word_count = usize::try_from(capacity_bits.saturating_add(63) / 64)
            .map_err(|_| EqualityError::Budget)?;
        let mut words = Vec::new();
        words
            .try_reserve_exact(word_count)
            .map_err(|_| EqualityError::Budget)?;
        words.resize(word_count, 0_u64);
        for document_id in documents {
            let relative_document_id = document_id
                .checked_sub(base_document_id)
                .ok_or(EqualityError::Corrupt("mutable bitmap identity"))?;
            if *document_id == 0 || relative_document_id >= capacity_bits {
                return Err(EqualityError::Corrupt("mutable bitmap identity"));
            }
            let ordinal =
                usize::try_from(relative_document_id / 64).map_err(|_| EqualityError::Budget)?;
            words[ordinal] |= 1_u64 << (relative_document_id % 64);
        }
        self.append_bitmap_words(&words, base_document_id, capacity_bits)
    }

    fn append_bitmap_words(
        &mut self,
        words: &[u64],
        base_document_id: u64,
        capacity_bits: u64,
    ) -> Result<usize, EqualityError> {
        let block_length = bitmap_block_len(capacity_bits)?;
        let offset = self.arena_tail;
        if offset
            .checked_add(block_length)
            .is_none_or(|end| end > self.mapping.len())
        {
            return Err(EqualityError::Budget);
        }
        let word_count = usize::try_from(capacity_bits.saturating_add(63) / 64)
            .map_err(|_| EqualityError::Budget)?;
        if words.len() != word_count {
            return Err(EqualityError::Corrupt("mutable bitmap word count"));
        }
        let mut header = [0_u8; BITMAP_HEADER_LEN];
        header[0..8].copy_from_slice(BITMAP_MAGIC);
        header[8..16].copy_from_slice(&base_document_id.to_le_bytes());
        header[16..24].copy_from_slice(&capacity_bits.to_le_bytes());
        let checksum = crc32c::crc32c(&header[0..24]);
        header[24..28].copy_from_slice(&checksum.to_le_bytes());
        self.mapping.write(offset, &header)?;
        for (ordinal, word) in words.iter().enumerate() {
            self.mapping.write(
                offset + BITMAP_HEADER_LEN + ordinal * BITMAP_WORD_LEN,
                &bitmap_word_bytes(*word),
            )?;
        }
        self.arena_tail = offset
            .checked_add(block_length)
            .ok_or(EqualityError::Budget)?;
        Ok(offset)
    }

    fn validate_bitmap_header(&self, offset: usize) -> Result<(u64, u64), EqualityError> {
        let header = self.mapping.read(offset, BITMAP_HEADER_LEN)?;
        if &header[0..8] != BITMAP_MAGIC
            || read_u32(header, 24)? != crc32c::crc32c(&header[0..24])
            || header[28..].iter().any(|byte| *byte != 0)
        {
            return Err(EqualityError::Corrupt("mutable bitmap header"));
        }
        let base_document_id = read_u64(header, 8)?;
        let capacity_bits = read_u64(header, 16)?;
        if capacity_bits < BITMAP_PROMOTION_THRESHOLD
            || !capacity_bits.is_power_of_two()
            || base_document_id % 64 != 0
            || base_document_id.checked_add(capacity_bits).is_none()
            || offset
                .checked_add(bitmap_block_len(capacity_bits)?)
                .is_none_or(|end| end > self.arena_tail)
        {
            return Err(EqualityError::Corrupt("mutable bitmap bounds"));
        }
        Ok((base_document_id, capacity_bits))
    }

    fn bitmap_word(&self, offset: usize, ordinal: u64) -> Result<u64, EqualityError> {
        let ordinal =
            usize::try_from(ordinal).map_err(|_| EqualityError::Corrupt("mutable bitmap word"))?;
        let word = self.mapping.read(
            offset + BITMAP_HEADER_LEN + ordinal * BITMAP_WORD_LEN,
            BITMAP_WORD_LEN,
        )?;
        if read_u32(word, 8)? != crc32c::crc32c(&word[0..8])
            || word[12..].iter().any(|byte| *byte != 0)
        {
            return Err(EqualityError::Corrupt("mutable bitmap word"));
        }
        Ok(read_u64(word, 0)?)
    }

    fn set_bitmap_bit(
        &mut self,
        offset: usize,
        base_document_id: u64,
        capacity_bits: u64,
        document_id: u64,
    ) -> Result<(), EqualityError> {
        let relative_document_id = document_id
            .checked_sub(base_document_id)
            .ok_or(EqualityError::Corrupt("mutable bitmap identity"))?;
        if document_id == 0 || relative_document_id >= capacity_bits {
            return Err(EqualityError::Corrupt("mutable bitmap identity"));
        }
        let ordinal = relative_document_id / 64;
        let word = self.bitmap_word(offset, ordinal)? | (1_u64 << (relative_document_id % 64));
        let ordinal = usize::try_from(ordinal).map_err(|_| EqualityError::Budget)?;
        self.mapping.write(
            offset + BITMAP_HEADER_LEN + ordinal * BITMAP_WORD_LEN,
            &bitmap_word_bytes(word),
        )?;
        Ok(())
    }

    fn bitmap_next_at_or_after(
        &self,
        offset: usize,
        base_document_id: u64,
        capacity_bits: u64,
        target: u64,
    ) -> Result<Option<u64>, EqualityError> {
        let end_document_id = base_document_id
            .checked_add(capacity_bits)
            .ok_or(EqualityError::Corrupt("mutable bitmap bounds"))?;
        if target >= end_document_id {
            return Ok(None);
        }
        let relative_target = target.saturating_sub(base_document_id);
        let mut ordinal = relative_target / 64;
        let word_count = capacity_bits.saturating_add(63) / 64;
        while ordinal < word_count {
            let mut word = self.bitmap_word(offset, ordinal)?;
            let first_bit = u32::try_from(if ordinal == relative_target / 64 {
                relative_target % 64
            } else {
                0
            })
            .map_err(|_| EqualityError::Corrupt("mutable bitmap bit"))?;
            word &= u64::MAX.checked_shl(first_bit).unwrap_or(0);
            if word != 0 {
                let relative_candidate = ordinal
                    .saturating_mul(64)
                    .saturating_add(u64::from(word.trailing_zeros()));
                let candidate = base_document_id
                    .checked_add(relative_candidate)
                    .ok_or(EqualityError::Corrupt("mutable bitmap identity"))?;
                return Ok((candidate < end_document_id).then_some(candidate));
            }
            ordinal = ordinal.saturating_add(1);
        }
        Ok(None)
    }

    fn find_slot(&self, term: &EqualityTerm) -> Result<SlotSearch, EqualityError> {
        validate_term(term)?;
        let fingerprint = term_fingerprint(term, self.seed);
        let initial = usize::try_from(fingerprint & (self.slot_count as u64 - 1))
            .map_err(|_| EqualityError::Corrupt("mutable slot conversion"))?;
        for distance in 0..MAX_PROBES.min(self.slot_count) {
            let index = (initial + distance) & (self.slot_count - 1);
            let slot = self.slot(index)?;
            if slot[23] & OCCUPIED == 0 {
                return Ok(SlotSearch::Empty(index, distance));
            }
            validate_slot(slot)?;
            if read_u64(slot, 0)? == fingerprint && self.slot_matches(slot, term)? {
                return Ok(SlotSearch::Found(index));
            }
        }
        Err(EqualityError::Budget)
    }

    fn slot_matches(&self, slot: &[u8], term: &EqualityTerm) -> Result<bool, EqualityError> {
        let value = self.mapping.read(
            usize_from_u64(read_u64(slot, 8)?)?,
            usize::try_from(read_u32(slot, 16)?)
                .map_err(|_| EqualityError::Corrupt("mutable value length"))?,
        )?;
        Ok(read_u16(slot, 20)? == term.field_id
            && slot[22] == term.value_type
            && (slot[23] & IS_NULL != 0) == term.is_null
            && value == term.value)
    }

    fn slot(&self, index: usize) -> Result<&[u8], EqualityError> {
        Ok(self
            .mapping
            .read(HEADER_OFFSET + HEADER_LEN + index * SLOT_LEN, SLOT_LEN)?)
    }

    fn write_slot(&mut self, index: usize, slot: &[u8; SLOT_LEN]) -> Result<(), EqualityError> {
        self.mapping
            .write(HEADER_OFFSET + HEADER_LEN + index * SLOT_LEN, slot)?;
        Ok(())
    }

    fn write_header(&mut self) -> Result<(), EqualityError> {
        let mut header = [0_u8; HEADER_LEN];
        header[0..8].copy_from_slice(HEADER_MAGIC);
        header[8..16].copy_from_slice(&self.seed.to_le_bytes());
        header[16..24].copy_from_slice(
            &u64::try_from(self.slot_count)
                .map_err(|_| EqualityError::Budget)?
                .to_le_bytes(),
        );
        header[24..32].copy_from_slice(&self.entry_count.to_le_bytes());
        header[32..40].copy_from_slice(
            &u64::try_from(self.arena_tail)
                .map_err(|_| EqualityError::Budget)?
                .to_le_bytes(),
        );
        header[40..48].copy_from_slice(&self.node_count.to_le_bytes());
        let checksum = crc32c::crc32c(&header[0..48]);
        header[48..52].copy_from_slice(&checksum.to_le_bytes());
        self.mapping.write(HEADER_OFFSET, &header)?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
enum SlotSearch {
    Found(usize),
    Empty(usize, usize),
}

fn validate_term(term: &EqualityTerm) -> Result<(), EqualityError> {
    if term.value_type == 0 || (!term.is_null && term.value.len() > u32::MAX as usize) {
        Err(EqualityError::Corrupt("mutable term identity"))
    } else {
        Ok(())
    }
}

fn validate_slot(slot: &[u8]) -> Result<(), EqualityError> {
    if slot[23] & OCCUPIED == 0
        || read_u32(slot, 44)? != crc32c::crc32c(&slot[0..44])
        || slot[42..44].iter().any(|byte| *byte != 0)
        || slot[48..].iter().any(|byte| *byte != 0)
    {
        Err(EqualityError::Corrupt("mutable equality slot"))
    } else {
        Ok(())
    }
}

fn write_slot_checksum(slot: &mut [u8; SLOT_LEN]) {
    let checksum = crc32c::crc32c(&slot[0..44]);
    slot[44..48].copy_from_slice(&checksum.to_le_bytes());
}

fn term_fingerprint(term: &EqualityTerm, seed: u64) -> u64 {
    let mut bytes = Vec::with_capacity(4 + term.value.len());
    bytes.extend_from_slice(&term.field_id.to_le_bytes());
    bytes.push(term.value_type);
    bytes.push(u8::from(term.is_null));
    bytes.extend_from_slice(&term.value);
    xxh3_64_with_seed(&bytes, seed)
}

fn floor_power_of_two(value: usize) -> usize {
    if value == 0 {
        0
    } else {
        1_usize << (usize::BITS - 1 - value.leading_zeros())
    }
}

fn align8(value: usize) -> usize {
    value.saturating_add(7) & !7
}

fn bitmap_capacity(document_id: u64) -> Result<u64, EqualityError> {
    document_id
        .checked_add(1)
        .and_then(u64::checked_next_power_of_two)
        .map(|capacity| capacity.max(BITMAP_PROMOTION_THRESHOLD))
        .ok_or(EqualityError::Budget)
}

fn bitmap_base(document_id: u64) -> u64 {
    document_id & !63
}

fn bitmap_block_len(capacity_bits: u64) -> Result<usize, EqualityError> {
    usize::try_from(capacity_bits.saturating_add(63) / 64)
        .map_err(|_| EqualityError::Budget)?
        .checked_mul(BITMAP_WORD_LEN)
        .and_then(|bytes| BITMAP_HEADER_LEN.checked_add(bytes))
        .ok_or(EqualityError::Budget)
}

fn bitmap_word_bytes(value: u64) -> [u8; BITMAP_WORD_LEN] {
    let mut bytes = [0_u8; BITMAP_WORD_LEN];
    bytes[0..8].copy_from_slice(&value.to_le_bytes());
    let checksum = crc32c::crc32c(&bytes[0..8]);
    bytes[8..12].copy_from_slice(&checksum.to_le_bytes());
    bytes
}

fn usize_from_u64(value: u64) -> Result<usize, EqualityError> {
    usize::try_from(value).map_err(|_| EqualityError::Corrupt("mutable usize conversion"))
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn mutable_dictionary_deduplicates_terms_and_document_candidates() {
        let root = tempdir().expect("root");
        let mut delta = MutableEqualityDelta::create(
            &root.path().join("equality-delta.srt"),
            [9; 16],
            1,
            1,
            64 * 1024,
        )
        .expect("create");
        let term = EqualityTerm {
            field_id: 4,
            value_type: 1,
            is_null: false,
            value: b"ready".to_vec(),
        };
        delta
            .add_document(&[term.clone(), term.clone()], 10)
            .expect("first");
        delta
            .add_document(std::slice::from_ref(&term), 10)
            .expect("stale replacement");
        delta
            .add_document(std::slice::from_ref(&term), 11)
            .expect("second");
        assert_eq!(delta.lookup(&term).expect("lookup"), vec![10, 11]);
        delta.flush().expect("flush");
    }

    #[test]
    fn mutable_dictionary_sorts_non_monotonic_posting_history() {
        let root = tempdir().expect("root");
        let mut delta = MutableEqualityDelta::create(
            &root.path().join("equality-non-monotonic.srt"),
            [8; 16],
            1,
            1,
            64 * 1024,
        )
        .expect("create");
        let term = EqualityTerm {
            field_id: 3,
            value_type: 1,
            is_null: false,
            value: b"dense".to_vec(),
        };
        for document_id in [100, 10, 50, 10] {
            delta
                .add_document(std::slice::from_ref(&term), document_id)
                .expect("add");
        }
        assert_eq!(delta.lookup(&term).expect("lookup"), vec![10, 50, 100]);
    }

    #[test]
    fn dense_mutable_posting_promotes_to_ordered_mapped_bitmap() {
        let root = tempdir().expect("root");
        let mut delta = MutableEqualityDelta::create(
            &root.path().join("equality-dense-bitmap.srt"),
            [7; 16],
            1,
            1,
            1024 * 1024,
        )
        .expect("create");
        let term = EqualityTerm {
            field_id: 2,
            value_type: 1,
            is_null: false,
            value: b"all".to_vec(),
        };
        for document_id in 1..=5_000 {
            delta
                .add_document(std::slice::from_ref(&term), document_id)
                .expect("append dense posting");
        }
        delta
            .add_document(std::slice::from_ref(&term), 10)
            .expect("duplicate mapped bit");

        let SlotSearch::Found(slot_index) = delta.find_slot(&term).expect("slot") else {
            panic!("dense term must exist");
        };
        assert_ne!(
            delta.slot(slot_index).expect("slot bytes")[23] & BITMAP_POSTING,
            0
        );
        assert_eq!(delta.cardinality(&term).expect("cardinality"), 5_001);

        let mut cursor = delta
            .posting_cursor(&term)
            .expect("cursor")
            .expect("posting");
        assert_eq!(cursor.next_at_or_after(1).expect("first"), Some(1));
        assert_eq!(cursor.next_at_or_after(2_500).expect("middle"), Some(2_500));
        assert_eq!(cursor.next_at_or_after(5_001).expect("end"), None);
        assert_eq!(
            delta.lookup(&term).expect("materialized compatibility"),
            (1..=5_000).collect::<Vec<_>>()
        );
    }

    #[test]
    fn dense_bitmap_is_base_relative_and_grows_for_out_of_order_ids() {
        let root = tempdir().expect("root");
        let mut delta = MutableEqualityDelta::create(
            &root.path().join("equality-high-id-bitmap.srt"),
            [6; 16],
            1,
            1,
            1024 * 1024,
        )
        .expect("create");
        let term = EqualityTerm {
            field_id: 2,
            value_type: 1,
            is_null: false,
            value: b"high".to_vec(),
        };
        for document_id in 1_000_000..1_004_096 {
            delta
                .add_document(std::slice::from_ref(&term), document_id)
                .expect("append high dense posting");
        }
        delta
            .add_document(std::slice::from_ref(&term), 999_999)
            .expect("grow below mapped base");
        delta
            .add_document(std::slice::from_ref(&term), 1_010_000)
            .expect("grow above mapped end");

        let SlotSearch::Found(slot_index) = delta.find_slot(&term).expect("slot") else {
            panic!("dense term must exist");
        };
        let slot = delta.slot(slot_index).expect("slot bytes");
        assert_ne!(slot[23] & BITMAP_POSTING, 0);
        let offset = usize_from_u64(read_u64(slot, 24).expect("offset")).expect("usize");
        let (base, capacity) = delta.validate_bitmap_header(offset).expect("header");
        assert!(base <= 999_999);
        assert!(base + capacity > 1_010_000);

        let mut cursor = delta
            .posting_cursor(&term)
            .expect("cursor")
            .expect("posting");
        assert_eq!(cursor.next_at_or_after(1).expect("first"), Some(999_999));
        assert_eq!(
            cursor.next_at_or_after(1_004_096).expect("grown tail"),
            Some(1_010_000)
        );
        assert_eq!(cursor.next_at_or_after(1_010_001).expect("end"), None);
    }
}
