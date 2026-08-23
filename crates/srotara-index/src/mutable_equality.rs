//! Bounded mmap-native mutable exact dictionary and posting chains.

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
const MAX_PROBES: usize = 64;
const MAX_LOAD_NUMERATOR: u64 = 7;
const MAX_LOAD_DENOMINATOR: u64 = 10;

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
    pub fn can_add(&self, terms: &[EqualityTerm]) -> Result<(), EqualityError> {
        let distinct = terms.iter().collect::<BTreeSet<_>>();
        let mut new_terms = 0_u64;
        let mut bytes = distinct
            .len()
            .checked_mul(NODE_LEN)
            .ok_or(EqualityError::Budget)?;
        for term in distinct {
            validate_term(term)?;
            match self.find_slot(term)? {
                SlotSearch::Found(_) => {}
                SlotSearch::Empty(_, _) => {
                    new_terms = new_terms.checked_add(1).ok_or(EqualityError::Budget)?;
                    bytes = bytes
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
        self.can_add(terms)?;
        for term in terms.iter().collect::<BTreeSet<_>>() {
            self.add(term, document_id)?;
        }
        self.write_header()?;
        Ok(())
    }

    /// Looks up deduplicated candidate document IDs.
    pub fn lookup(&self, term: &EqualityTerm) -> Result<Vec<u64>, EqualityError> {
        let SlotSearch::Found(index) = self.find_slot(term)? else {
            return Ok(Vec::new());
        };
        let slot = self.slot(index)?;
        validate_slot(slot)?;
        let mut offset = usize_from_u64(read_u64(slot, 24)?)?;
        let posting_count = read_u64(slot, 32)?;
        if posting_count == 0 || posting_count > self.node_count {
            return Err(EqualityError::Corrupt("mutable posting count"));
        }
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
        if posting_count == 0 || posting_count > self.node_count {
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
                let head = read_u64(self.slot(index)?, 24)?;
                let node = self.append_node(document_id, head)?;
                let slot = self.slot(index)?;
                let mut updated = [0_u8; SLOT_LEN];
                updated.copy_from_slice(slot);
                updated[24..32].copy_from_slice(
                    &u64::try_from(node)
                        .map_err(|_| EqualityError::Budget)?
                        .to_le_bytes(),
                );
                let count = read_u64(slot, 32)?
                    .checked_add(1)
                    .ok_or(EqualityError::Budget)?;
                updated[32..40].copy_from_slice(&count.to_le_bytes());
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
}
