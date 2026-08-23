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
const BITMAP_HEADER_LEN: usize = 32;
const BITMAP_WORD_LEN: usize = 16;
const BITMAP_MAGIC: &[u8; 8] = b"SRTDBM1\0";
const MINIMUM_BITMAP_BITS: u64 = 4_096;

/// Bounded open-addressed lookup from stable document ID to current recovery reference.
#[derive(Debug)]
pub struct MutableDocumentDelta {
    mapping: MutableMappedFile,
    slot_count: usize,
    entry_count: u64,
    arena_tail: usize,
    bitmap_offset: usize,
    bitmap_base_document_id: u64,
    bitmap_capacity_bits: u64,
    cached_bitmap_word: Option<(usize, u64, u64)>,
}

/// Ordered mmap-native cursor over document identities present in the active generation.
#[derive(Debug)]
pub struct MutableDocumentPostingCursor<'a> {
    delta: &'a MutableDocumentDelta,
    offset: usize,
    base_document_id: u64,
    capacity_bits: u64,
    current: Option<u64>,
    last_work: usize,
}

impl MutableDocumentPostingCursor<'_> {
    /// Returns the first active-generation identity greater than or equal to `target`.
    pub fn next_at_or_after(&mut self, target: u64) -> Result<Option<u64>, PrimaryError> {
        self.last_work = 0;
        if self.current.is_some_and(|current| current >= target) {
            return Ok(self.current);
        }
        let (current, work) = self.delta.bitmap_next_at_or_after(
            self.offset,
            self.base_document_id,
            self.capacity_bits,
            target,
        )?;
        self.current = current;
        self.last_work = work;
        Ok(self.current)
    }

    /// Returns and clears mapped bitmap-word probes performed by the last seek.
    pub fn take_last_work(&mut self) -> usize {
        std::mem::take(&mut self.last_work)
    }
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
        let arena_tail = HEADER_OFFSET + HEADER_LEN + slot_count * SLOT_LEN;
        if arena_tail >= capacity {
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
            arena_tail,
            bitmap_offset: 0,
            bitmap_base_document_id: 0,
            bitmap_capacity_bits: 0,
            cached_bitmap_word: None,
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
                    || self
                        .arena_tail
                        .checked_add(self.bitmap_growth_bytes(document_id)?)
                        .is_none_or(|end| end > self.mapping.len())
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
            self.bitmap_offset = self.bitmap_insert_prevalidated(entry.document_id)?;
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

    /// Opens an ordered cursor over all occupied active-generation document identities.
    pub fn posting_cursor(&self) -> Result<Option<MutableDocumentPostingCursor<'_>>, PrimaryError> {
        if self.bitmap_offset == 0 {
            if self.entry_count != 0 {
                return Err(PrimaryError::Corrupt("document bitmap missing"));
            }
            return Ok(None);
        }
        let (base_document_id, capacity_bits) = self.validate_bitmap_header(self.bitmap_offset)?;
        if (base_document_id, capacity_bits)
            != (self.bitmap_base_document_id, self.bitmap_capacity_bits)
        {
            return Err(PrimaryError::Corrupt("document bitmap runtime metadata"));
        }
        Ok(Some(MutableDocumentPostingCursor {
            delta: self,
            offset: self.bitmap_offset,
            base_document_id,
            capacity_bits,
            current: None,
            last_work: 0,
        }))
    }

    /// Upper-bound active-generation document count.
    pub fn cardinality(&self) -> u64 {
        self.entry_count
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

    fn bitmap_growth_bytes(&self, document_id: u64) -> Result<usize, PrimaryError> {
        if self.bitmap_offset == 0 {
            let base_document_id = bitmap_base(document_id);
            let relative = document_id
                .checked_sub(base_document_id)
                .ok_or(PrimaryError::Corrupt("document bitmap identity"))?;
            return bitmap_block_len(bitmap_capacity(relative)?);
        }
        let base_document_id = self.bitmap_base_document_id;
        let capacity_bits = self.bitmap_capacity_bits;
        let end_document_id = base_document_id
            .checked_add(capacity_bits)
            .ok_or(PrimaryError::Corrupt("document bitmap bounds"))?;
        if document_id >= base_document_id && document_id < end_document_id {
            Ok(0)
        } else {
            let new_base = bitmap_base(base_document_id.min(document_id));
            let new_maximum = end_document_id.saturating_sub(1).max(document_id);
            let relative_maximum = new_maximum
                .checked_sub(new_base)
                .ok_or(PrimaryError::Corrupt("document bitmap span"))?;
            bitmap_block_len(bitmap_capacity(relative_maximum)?)
        }
    }

    fn bitmap_insert_prevalidated(&mut self, document_id: u64) -> Result<usize, PrimaryError> {
        if self.bitmap_offset == 0 {
            let base_document_id = bitmap_base(document_id);
            let relative = document_id
                .checked_sub(base_document_id)
                .ok_or(PrimaryError::Corrupt("document bitmap identity"))?;
            let capacity_bits = bitmap_capacity(relative)?;
            let word_count = usize::try_from(capacity_bits.saturating_add(63) / 64)
                .map_err(|_| PrimaryError::Capacity)?;
            let mut words = vec![0_u64; word_count];
            let ordinal = usize::try_from(relative / 64).map_err(|_| PrimaryError::Capacity)?;
            words[ordinal] |= 1_u64 << (relative % 64);
            return self.append_bitmap_words(&words, base_document_id, capacity_bits);
        }
        let offset = self.bitmap_offset;
        let base_document_id = self.bitmap_base_document_id;
        let capacity_bits = self.bitmap_capacity_bits;
        let end_document_id = base_document_id
            .checked_add(capacity_bits)
            .ok_or(PrimaryError::Corrupt("document bitmap bounds"))?;
        if document_id >= base_document_id && document_id < end_document_id {
            self.set_bitmap_bit(offset, base_document_id, capacity_bits, document_id)?;
            return Ok(offset);
        }
        let new_base = bitmap_base(base_document_id.min(document_id));
        let relative_maximum = end_document_id
            .saturating_sub(1)
            .max(document_id)
            .checked_sub(new_base)
            .ok_or(PrimaryError::Corrupt("document bitmap span"))?;
        let new_capacity_bits = bitmap_capacity(relative_maximum)?;
        let new_word_count = usize::try_from(new_capacity_bits.saturating_add(63) / 64)
            .map_err(|_| PrimaryError::Capacity)?;
        let mut words = vec![0_u64; new_word_count];
        let destination_start = usize::try_from((base_document_id - new_base) / 64)
            .map_err(|_| PrimaryError::Capacity)?;
        let old_word_count = usize::try_from(capacity_bits.saturating_add(63) / 64)
            .map_err(|_| PrimaryError::Capacity)?;
        for ordinal in 0..old_word_count {
            words[destination_start + ordinal] = self.bitmap_word(
                offset,
                u64::try_from(ordinal).map_err(|_| PrimaryError::Capacity)?,
            )?;
        }
        let relative_document_id = document_id
            .checked_sub(new_base)
            .ok_or(PrimaryError::Corrupt("document bitmap identity"))?;
        let ordinal =
            usize::try_from(relative_document_id / 64).map_err(|_| PrimaryError::Capacity)?;
        words[ordinal] |= 1_u64 << (relative_document_id % 64);
        self.append_bitmap_words(&words, new_base, new_capacity_bits)
    }

    fn append_bitmap_words(
        &mut self,
        words: &[u64],
        base_document_id: u64,
        capacity_bits: u64,
    ) -> Result<usize, PrimaryError> {
        let block_length = bitmap_block_len(capacity_bits)?;
        let offset = self.arena_tail;
        if offset
            .checked_add(block_length)
            .is_none_or(|end| end > self.mapping.len())
        {
            return Err(PrimaryError::Capacity);
        }
        let word_count = usize::try_from(capacity_bits.saturating_add(63) / 64)
            .map_err(|_| PrimaryError::Capacity)?;
        if words.len() != word_count {
            return Err(PrimaryError::Corrupt("document bitmap word count"));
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
            .ok_or(PrimaryError::Capacity)?;
        self.bitmap_base_document_id = base_document_id;
        self.bitmap_capacity_bits = capacity_bits;
        self.cached_bitmap_word = None;
        Ok(offset)
    }

    fn validate_bitmap_header(&self, offset: usize) -> Result<(u64, u64), PrimaryError> {
        let header = self.mapping.read(offset, BITMAP_HEADER_LEN)?;
        if &header[0..8] != BITMAP_MAGIC
            || read_u32(header, 24)? != crc32c::crc32c(&header[0..24])
            || header[28..].iter().any(|byte| *byte != 0)
        {
            return Err(PrimaryError::Corrupt("document bitmap header"));
        }
        let base_document_id = read_u64(header, 8)?;
        let capacity_bits = read_u64(header, 16)?;
        if capacity_bits < MINIMUM_BITMAP_BITS
            || !capacity_bits.is_power_of_two()
            || base_document_id % 64 != 0
            || base_document_id.checked_add(capacity_bits).is_none()
            || offset
                .checked_add(bitmap_block_len(capacity_bits)?)
                .is_none_or(|end| end > self.arena_tail)
        {
            return Err(PrimaryError::Corrupt("document bitmap bounds"));
        }
        Ok((base_document_id, capacity_bits))
    }

    fn bitmap_word(&self, offset: usize, ordinal: u64) -> Result<u64, PrimaryError> {
        let ordinal =
            usize::try_from(ordinal).map_err(|_| PrimaryError::Corrupt("document bitmap word"))?;
        let word = self.mapping.read(
            offset + BITMAP_HEADER_LEN + ordinal * BITMAP_WORD_LEN,
            BITMAP_WORD_LEN,
        )?;
        if read_u32(word, 8)? != crc32c::crc32c(&word[0..8])
            || word[12..].iter().any(|byte| *byte != 0)
        {
            return Err(PrimaryError::Corrupt("document bitmap word"));
        }
        Ok(read_u64(word, 0)?)
    }

    fn set_bitmap_bit(
        &mut self,
        offset: usize,
        base_document_id: u64,
        capacity_bits: u64,
        document_id: u64,
    ) -> Result<(), PrimaryError> {
        let relative_document_id = document_id
            .checked_sub(base_document_id)
            .ok_or(PrimaryError::Corrupt("document bitmap identity"))?;
        if document_id == 0 || relative_document_id >= capacity_bits {
            return Err(PrimaryError::Corrupt("document bitmap identity"));
        }
        let ordinal = relative_document_id / 64;
        let word = if let Some((cached_offset, cached_ordinal, cached_word)) =
            self.cached_bitmap_word
            && (cached_offset, cached_ordinal) == (offset, ordinal)
        {
            cached_word
        } else {
            self.bitmap_word(offset, ordinal)?
        } | (1_u64 << (relative_document_id % 64));
        let word_ordinal = ordinal;
        let ordinal = usize::try_from(word_ordinal).map_err(|_| PrimaryError::Capacity)?;
        self.mapping.write(
            offset + BITMAP_HEADER_LEN + ordinal * BITMAP_WORD_LEN,
            &bitmap_word_bytes(word),
        )?;
        self.cached_bitmap_word = Some((offset, word_ordinal, word));
        Ok(())
    }

    fn bitmap_next_at_or_after(
        &self,
        offset: usize,
        base_document_id: u64,
        capacity_bits: u64,
        target: u64,
    ) -> Result<(Option<u64>, usize), PrimaryError> {
        let end_document_id = base_document_id
            .checked_add(capacity_bits)
            .ok_or(PrimaryError::Corrupt("document bitmap bounds"))?;
        if target >= end_document_id {
            return Ok((None, 0));
        }
        let relative_target = target.saturating_sub(base_document_id);
        let mut ordinal = relative_target / 64;
        let word_count = capacity_bits.saturating_add(63) / 64;
        let mut work = 0_usize;
        while ordinal < word_count {
            work = work.saturating_add(1);
            let mut word = self.bitmap_word(offset, ordinal)?;
            let first_bit = u32::try_from(if ordinal == relative_target / 64 {
                relative_target % 64
            } else {
                0
            })
            .map_err(|_| PrimaryError::Corrupt("document bitmap bit"))?;
            word &= u64::MAX.checked_shl(first_bit).unwrap_or(0);
            if word != 0 {
                let relative_candidate = ordinal
                    .saturating_mul(64)
                    .saturating_add(u64::from(word.trailing_zeros()));
                let candidate = base_document_id
                    .checked_add(relative_candidate)
                    .ok_or(PrimaryError::Corrupt("document bitmap identity"))?;
                return Ok(((candidate < end_document_id).then_some(candidate), work));
            }
            ordinal = ordinal.saturating_add(1);
        }
        Ok((None, work))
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
        header[24..32].copy_from_slice(
            &u64::try_from(self.arena_tail)
                .map_err(|_| PrimaryError::Capacity)?
                .to_le_bytes(),
        );
        header[32..40].copy_from_slice(
            &u64::try_from(self.bitmap_offset)
                .map_err(|_| PrimaryError::Capacity)?
                .to_le_bytes(),
        );
        let checksum = crc32c::crc32c(&header[0..40]);
        header[40..44].copy_from_slice(&checksum.to_le_bytes());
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

fn bitmap_capacity(relative_document_id: u64) -> Result<u64, PrimaryError> {
    relative_document_id
        .checked_add(1)
        .and_then(u64::checked_next_power_of_two)
        .map(|capacity| capacity.max(MINIMUM_BITMAP_BITS))
        .ok_or(PrimaryError::Capacity)
}

fn bitmap_base(document_id: u64) -> u64 {
    document_id & !63
}

fn bitmap_block_len(capacity_bits: u64) -> Result<usize, PrimaryError> {
    usize::try_from(capacity_bits.saturating_add(63) / 64)
        .map_err(|_| PrimaryError::Capacity)?
        .checked_mul(BITMAP_WORD_LEN)
        .and_then(|bytes| BITMAP_HEADER_LEN.checked_add(bytes))
        .ok_or(PrimaryError::Capacity)
}

fn bitmap_word_bytes(value: u64) -> [u8; BITMAP_WORD_LEN] {
    let mut bytes = [0_u8; BITMAP_WORD_LEN];
    bytes[0..8].copy_from_slice(&value.to_le_bytes());
    let checksum = crc32c::crc32c(&bytes[0..8]);
    bytes[8..12].copy_from_slice(&checksum.to_le_bytes());
    bytes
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

    #[test]
    fn ordered_document_cursor_seeks_across_bitmap_growth_without_duplicate_replacements() {
        let root = tempdir().expect("root");
        let mut delta = MutableDocumentDelta::create(
            &root.path().join("ordered-documents.srt"),
            [5; 16],
            1,
            1,
            64 * 1024,
        )
        .expect("create");
        delta.upsert(entry(9_000, 1)).expect("high insert");
        delta.upsert(entry(42, 1)).expect("low insert grows bitmap");
        delta.upsert(entry(2_500, 1)).expect("middle insert");
        delta.upsert(entry(2_500, 2)).expect("middle replace");
        assert_eq!(delta.cardinality(), 3);

        let mut cursor = delta
            .posting_cursor()
            .expect("cursor")
            .expect("non-empty cursor");
        assert_eq!(cursor.next_at_or_after(1).expect("first"), Some(42));
        assert_eq!(cursor.next_at_or_after(43).expect("middle"), Some(2_500));
        assert_eq!(cursor.next_at_or_after(2_501).expect("high"), Some(9_000));
        assert_eq!(cursor.next_at_or_after(9_001).expect("end"), None);
    }

    #[test]
    fn ordered_document_cursor_fails_closed_on_bitmap_word_corruption() {
        let root = tempdir().expect("root");
        let mut delta = MutableDocumentDelta::create(
            &root.path().join("corrupt-documents.srt"),
            [7; 16],
            1,
            1,
            64 * 1024,
        )
        .expect("create");
        delta.upsert(entry(42, 1)).expect("insert");
        delta
            .mapping
            .write(delta.bitmap_offset + BITMAP_HEADER_LEN + 8, &[0, 0, 0, 0])
            .expect("corrupt word checksum");
        let mut cursor = delta
            .posting_cursor()
            .expect("cursor header")
            .expect("non-empty cursor");
        assert!(matches!(
            cursor.next_at_or_after(1),
            Err(PrimaryError::Corrupt("document bitmap word"))
        ));
    }
}
