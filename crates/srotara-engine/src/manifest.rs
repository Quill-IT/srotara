//! Mmap-native per-collection storage-manifest codec.

use std::fs;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use srotara_storage::{
    FileImageSpec, FileKind, MappedFile, StorageError, build_file_image, partition_id_from_path,
    publish_atomic, read_u32, read_u64,
};

const MANIFEST_BLOCK_KIND: u16 = 1;
const MANIFEST_MAGIC: [u8; 8] = *b"SRTSMF1\0";
const HEADER_LEN: usize = 32;
const ENTRY_LEN: usize = 80;

/// One immutable generation bundle selected by a storage manifest.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ManifestGeneration {
    pub(crate) generation: u64,
    pub(crate) has_equality: bool,
    pub(crate) has_range: bool,
    pub(crate) core_digest: [u8; 32],
    pub(crate) secondary_digest: [u8; 32],
}

/// Validated active storage-manifest contents.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StorageManifest {
    pub(crate) generation: u64,
    pub(crate) active_recovery_generation: u64,
    pub(crate) sealed: Vec<ManifestGeneration>,
}

impl StorageManifest {
    pub(crate) fn publish(
        directory: &Path,
        collection_id: [u8; 16],
        schema_version: u32,
        generation: u64,
        active_recovery_generation: u64,
        sealed: &[ManifestGeneration],
    ) -> Result<Self, StorageError> {
        if generation == 0 || active_recovery_generation == 0 {
            return Err(StorageError::InvalidRange);
        }
        let payload_len = HEADER_LEN
            .checked_add(
                ENTRY_LEN
                    .checked_mul(sealed.len())
                    .ok_or(StorageError::InvalidRange)?,
            )
            .ok_or(StorageError::InvalidRange)?;
        let mut payload = vec![0_u8; payload_len];
        payload[0..8].copy_from_slice(&MANIFEST_MAGIC);
        payload[8..16].copy_from_slice(&generation.to_le_bytes());
        payload[16..24].copy_from_slice(&active_recovery_generation.to_le_bytes());
        payload[24..28].copy_from_slice(
            &u32::try_from(sealed.len())
                .map_err(|_| StorageError::InvalidRange)?
                .to_le_bytes(),
        );
        for (index, entry) in sealed.iter().enumerate() {
            let offset = HEADER_LEN
                .checked_add(
                    index
                        .checked_mul(ENTRY_LEN)
                        .ok_or(StorageError::InvalidRange)?,
                )
                .ok_or(StorageError::InvalidRange)?;
            payload[offset..offset + 8].copy_from_slice(&entry.generation.to_le_bytes());
            let flags = u32::from(entry.has_equality) | (u32::from(entry.has_range) << 1);
            payload[offset + 8..offset + 12].copy_from_slice(&flags.to_le_bytes());
            payload[offset + 16..offset + 48].copy_from_slice(&entry.core_digest);
            payload[offset + 48..offset + 80].copy_from_slice(&entry.secondary_digest);
        }
        let image = build_file_image(FileImageSpec {
            kind: FileKind::Manifest,
            collection_id,
            partition_id: partition_id_from_path(directory).unwrap_or(0),
            schema_version,
            creation_sequence: generation,
            required_flags: 0,
            block_kind: MANIFEST_BLOCK_KIND,
            block_flags: 0,
            payload: &payload,
        })?;
        publish_atomic(&manifest_path(directory, generation), &image)?;
        Self::open_path(
            &manifest_path(directory, generation),
            collection_id,
            schema_version,
        )
    }

    pub(crate) fn open_latest(
        directory: &Path,
        collection_id: [u8; 16],
        schema_version: u32,
    ) -> Result<Option<Self>, StorageError> {
        let Some((_, path)) = manifest_files(directory)?.pop() else {
            return Ok(None);
        };
        Self::open_path(&path, collection_id, schema_version).map(Some)
    }

    fn open_path(
        path: &Path,
        collection_id: [u8; 16],
        schema_version: u32,
    ) -> Result<Self, StorageError> {
        let mapped = MappedFile::open(path, FileKind::Manifest, Some(collection_id))?;
        let header = mapped.header();
        if header.schema_version != schema_version {
            return Err(StorageError::InvalidRange);
        }
        let block = mapped.first_block(MANIFEST_BLOCK_KIND)?;
        let payload = block.payload;
        if payload.len() < HEADER_LEN || payload[0..8] != MANIFEST_MAGIC {
            return Err(StorageError::InvalidRange);
        }
        let generation = read_u64(payload, 8)?;
        let active_recovery_generation = read_u64(payload, 16)?;
        let count =
            usize::try_from(read_u32(payload, 24)?).map_err(|_| StorageError::InvalidRange)?;
        let expected = HEADER_LEN
            .checked_add(
                ENTRY_LEN
                    .checked_mul(count)
                    .ok_or(StorageError::InvalidRange)?,
            )
            .ok_or(StorageError::InvalidRange)?;
        if generation == 0
            || active_recovery_generation == 0
            || generation != header.creation_sequence
            || payload.len() != expected
        {
            return Err(StorageError::InvalidRange);
        }
        let mut sealed = Vec::with_capacity(count);
        for index in 0..count {
            let offset = HEADER_LEN + index * ENTRY_LEN;
            let entry_generation = read_u64(payload, offset)?;
            let flags = read_u32(payload, offset + 8)?;
            if entry_generation == 0 || flags & !0b11 != 0 || read_u32(payload, offset + 12)? != 0 {
                return Err(StorageError::InvalidRange);
            }
            let mut core_digest = [0_u8; 32];
            core_digest.copy_from_slice(&payload[offset + 16..offset + 48]);
            let mut secondary_digest = [0_u8; 32];
            secondary_digest.copy_from_slice(&payload[offset + 48..offset + 80]);
            sealed.push(ManifestGeneration {
                generation: entry_generation,
                has_equality: flags & 1 != 0,
                has_range: flags & 2 != 0,
                core_digest,
                secondary_digest,
            });
        }
        if sealed
            .windows(2)
            .any(|pair| pair[0].generation >= pair[1].generation)
        {
            return Err(StorageError::InvalidRange);
        }
        Ok(Self {
            generation,
            active_recovery_generation,
            sealed,
        })
    }
}

pub(crate) fn core_bundle_digest(
    directory: &Path,
    collection_id: [u8; 16],
    generation: u64,
) -> Result<[u8; 32], StorageError> {
    let mut digest = Sha256::new();
    digest.update(b"srotara-generation-core-bundle-v1");
    digest.update(generation.to_le_bytes());
    for (kind, label) in [
        (FileKind::Record, "records"),
        (FileKind::PrimaryIndex, "primary"),
        (FileKind::DocumentTable, "documents"),
    ] {
        let path = immutable_path(directory, label, generation);
        let mapped = MappedFile::open(&path, kind, Some(collection_id))?;
        digest.update(label.as_bytes());
        digest.update(mapped.header().file_length.to_le_bytes());
        digest.update(mapped.sha256());
    }
    Ok(digest.finalize().into())
}

pub(crate) fn secondary_bundle_digest(
    directory: &Path,
    collection_id: [u8; 16],
    generation: u64,
    has_equality: bool,
    has_range: bool,
) -> Result<[u8; 32], StorageError> {
    let mut digest = Sha256::new();
    digest.update(b"srotara-generation-secondary-bundle-v1");
    digest.update(generation.to_le_bytes());
    for (kind, label) in has_equality
        .then_some([
            (FileKind::Dictionary, "dictionary"),
            (FileKind::Posting, "postings"),
        ])
        .into_iter()
        .flatten()
        .chain(
            has_range
                .then_some([(FileKind::Range, "range")])
                .into_iter()
                .flatten(),
        )
    {
        let path = immutable_path(directory, label, generation);
        let mapped = MappedFile::open(&path, kind, Some(collection_id))?;
        digest.update(label.as_bytes());
        digest.update(mapped.header().file_length.to_le_bytes());
        digest.update(mapped.sha256());
    }
    Ok(digest.finalize().into())
}

pub(crate) fn immutable_path(directory: &Path, kind: &str, generation: u64) -> PathBuf {
    directory.join(format!("{kind}-g{generation:020}.srt"))
}

fn manifest_path(directory: &Path, generation: u64) -> PathBuf {
    directory.join(format!("storage-manifest-g{generation:020}.srt"))
}

fn manifest_files(directory: &Path) -> Result<Vec<(u64, PathBuf)>, StorageError> {
    let mut manifests = Vec::new();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(number) = name
            .strip_prefix("storage-manifest-g")
            .and_then(|value| value.strip_suffix(".srt"))
        else {
            continue;
        };
        let generation = number
            .parse::<u64>()
            .map_err(|_| StorageError::InvalidRange)?;
        if generation == 0 {
            return Err(StorageError::InvalidRange);
        }
        manifests.push((generation, entry.path()));
    }
    manifests.sort_unstable_by_key(|entry| entry.0);
    Ok(manifests)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn empty_manifest_round_trips_and_latest_is_selected() {
        let temporary = tempdir().expect("tempdir");
        let collection_id = [7_u8; 16];
        StorageManifest::publish(temporary.path(), collection_id, 3, 1, 1, &[])
            .expect("manifest one");
        StorageManifest::publish(temporary.path(), collection_id, 3, 2, 4, &[])
            .expect("manifest two");
        let latest = StorageManifest::open_latest(temporary.path(), collection_id, 3)
            .expect("open")
            .expect("manifest");
        assert_eq!(latest.generation, 2);
        assert_eq!(latest.active_recovery_generation, 4);
    }
}
