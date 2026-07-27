//! Validated mmap-native storage boundary for Srotara Storage Format V1.
//!
//! Published files are immutable. This crate is the only workspace crate allowed to create
//! read-only memory mappings; consumers receive checked byte slices and decoded headers.

mod builder;
mod mutable;
mod record;
mod recovery;
mod segment;

pub use builder::ImmutableFileBuilder;
pub use mutable::MutableMappedFile;
pub use record::{
    FIELD_DIRECTORY_ENTRY_LEN, FieldView, RECORD_ENCODING_VERSION, RECORD_HEADER_LEN,
    RecordCardinality, RecordError, RecordField, RecordMetadata, RecordValue, RecordValueType,
    RecordView, encode_record, parse_record,
};
pub use recovery::{
    MutationFrame, MutationOperation, RecoveryError, RecoveryFrameView, RecoveryLog,
    RecoveryRecordRef, RecoverySummary,
};
pub use segment::{RecordSegment, RecordSegmentBuilder, RecordSegmentError, SegmentRecordRef};

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};

use memmap2::{Mmap, MmapOptions};
use sha2::{Digest, Sha256};
use thiserror::Error;
use uuid::Uuid;

/// Storage Format V1 common header length.
pub const COMMON_HEADER_LEN: usize = 64;
/// Storage Format V1 generic block header length.
pub const BLOCK_HEADER_LEN: usize = 16;
/// Storage Format V1 major version.
pub const FORMAT_MAJOR: u16 = 1;
/// Storage Format V1 minor version.
pub const FORMAT_MINOR: u16 = 0;
/// V1 section alignment.
pub const ALIGNMENT: usize = 8;
/// Common magic shared by every V1 file.
pub const FILE_MAGIC: [u8; 8] = *b"SRTRV1\r\n";

/// Stable file-kind numbers. Values are persisted and must never be reused.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u16)]
pub enum FileKind {
    /// Server-wide collection catalog snapshot.
    Catalog = 1,
    /// Per-collection active-file manifest.
    Manifest = 2,
    /// Canonical document record segment.
    Record = 3,
    /// Immutable primary-key hash segment.
    PrimaryIndex = 4,
    /// Dense document-ID to record-reference table.
    DocumentTable = 5,
    /// Exact-value secondary dictionary.
    Dictionary = 6,
    /// Equality posting segment.
    Posting = 7,
    /// Numeric/date/timestamp sorted range run.
    Range = 8,
    /// Null, tombstone, visibility, or expiration bitmap/table.
    Visibility = 9,
    /// Recovery-log segment.
    RecoveryLog = 10,
    /// Mutable record or index delta.
    MutableDelta = 11,
    /// Registered WebAssembly module bytes and metadata.
    Function = 12,
}

/// Every file kind reserved by Storage Format V1.
pub const ALL_FILE_KINDS: [FileKind; 12] = [
    FileKind::Catalog,
    FileKind::Manifest,
    FileKind::Record,
    FileKind::PrimaryIndex,
    FileKind::DocumentTable,
    FileKind::Dictionary,
    FileKind::Posting,
    FileKind::Range,
    FileKind::Visibility,
    FileKind::RecoveryLog,
    FileKind::MutableDelta,
    FileKind::Function,
];

impl FileKind {
    /// Stable lowercase filename label.
    pub const fn label(self) -> &'static str {
        match self {
            Self::Catalog => "catalog",
            Self::Manifest => "manifest",
            Self::Record => "record",
            Self::PrimaryIndex => "primary-index",
            Self::DocumentTable => "document-table",
            Self::Dictionary => "dictionary",
            Self::Posting => "posting",
            Self::Range => "range",
            Self::Visibility => "visibility",
            Self::RecoveryLog => "recovery-log",
            Self::MutableDelta => "mutable-delta",
            Self::Function => "function",
        }
    }
}

impl TryFrom<u16> for FileKind {
    type Error = StorageError;

    fn try_from(value: u16) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Catalog),
            2 => Ok(Self::Manifest),
            3 => Ok(Self::Record),
            4 => Ok(Self::PrimaryIndex),
            5 => Ok(Self::DocumentTable),
            6 => Ok(Self::Dictionary),
            7 => Ok(Self::Posting),
            8 => Ok(Self::Range),
            9 => Ok(Self::Visibility),
            10 => Ok(Self::RecoveryLog),
            11 => Ok(Self::MutableDelta),
            12 => Ok(Self::Function),
            other => Err(StorageError::UnknownFileKind(other)),
        }
    }
}

/// Decoded and validated common file header.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CommonHeader {
    /// Logical kind of the file.
    pub kind: FileKind,
    /// Format major version.
    pub format_major: u16,
    /// Format minor version.
    pub format_minor: u16,
    /// Collection identity; all zeroes for server-global files.
    pub collection_id: [u8; 16],
    /// Partition identity; zero in single-server mode.
    pub partition_id: u32,
    /// Schema version associated with the file.
    pub schema_version: u32,
    /// Creation sequence or generation.
    pub creation_sequence: u64,
    /// Exact file byte length.
    pub file_length: u64,
    /// Required feature flags. Unknown bits fail closed.
    pub required_flags: u32,
}

/// One validated block within a mapped file.
#[derive(Clone, Debug)]
pub struct ValidatedBlock<'a> {
    /// File-kind-specific block type.
    pub kind: u16,
    /// Block flags.
    pub flags: u16,
    /// CRC-validated payload.
    pub payload: &'a [u8],
    /// Complete byte range occupied by the block including padding.
    pub range: Range<usize>,
}

/// Immutable file mapping that owns its underlying file handle.
pub struct MappedFile {
    path: PathBuf,
    #[allow(dead_code)]
    file: File,
    map: Mmap,
    header: CommonHeader,
}

impl std::fmt::Debug for MappedFile {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MappedFile")
            .field("path", &self.path)
            .field("header", &self.header)
            .finish_non_exhaustive()
    }
}

/// Result of publishing one immutable file.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublishedFile {
    /// Final path.
    pub path: PathBuf,
    /// SHA-256 of the exact published bytes.
    pub sha256: [u8; 32],
    /// Exact published byte length.
    pub length: u64,
}

/// Complete logical inputs for one single-block V1 file image.
#[derive(Clone, Copy, Debug)]
pub struct FileImageSpec<'a> {
    /// Stable file kind.
    pub kind: FileKind,
    /// Collection UUID bytes, or zero for global files.
    pub collection_id: [u8; 16],
    /// Virtual partition identity; zero for global and single-server files.
    pub partition_id: u32,
    /// Collection schema version.
    pub schema_version: u32,
    /// Immutable creation sequence or generation.
    pub creation_sequence: u64,
    /// Required feature bits.
    pub required_flags: u32,
    /// File-kind-specific first block kind.
    pub block_kind: u16,
    /// File-kind-specific first block flags.
    pub block_flags: u16,
    /// First block payload.
    pub payload: &'a [u8],
}

/// Storage-format, mapping, and publication failure.
#[derive(Debug, Error)]
pub enum StorageError {
    /// Filesystem operation failed.
    #[error("storage I/O operation failed: {0}")]
    Io(#[from] io::Error),
    /// File is too short for the common header or declared block.
    #[error("mapped file is truncated")]
    Truncated,
    /// Common magic is not a Srotara V1 magic.
    #[error("mapped file has invalid magic")]
    InvalidMagic,
    /// File kind is not recognized.
    #[error("mapped file has unknown file kind {0}")]
    UnknownFileKind(u16),
    /// File kind is recognized but does not match the requested reader.
    #[error("mapped file kind mismatch: expected {expected:?}, found {actual:?}")]
    WrongFileKind {
        /// Required file kind.
        expected: FileKind,
        /// Actual file kind.
        actual: FileKind,
    },
    /// Block kind does not match the file-kind-specific reader.
    #[error("mapped block kind mismatch: expected {expected}, found {actual}")]
    WrongBlockKind {
        /// Required block kind.
        expected: u16,
        /// Actual block kind.
        actual: u16,
    },
    /// Format major/minor is not supported.
    #[error("storage format version unsupported: {major}.{minor}")]
    UnsupportedVersion {
        /// Supplied major version.
        major: u16,
        /// Supplied minor version.
        minor: u16,
    },
    /// Header length is not the V1 value.
    #[error("mapped file common header length is invalid")]
    InvalidHeaderLength,
    /// Header-declared file length differs from the mapping.
    #[error("mapped file length does not match its header")]
    LengthMismatch,
    /// Common-header CRC32C does not match.
    #[error("mapped file common header checksum failed")]
    HeaderChecksum,
    /// Block CRC32C does not match.
    #[error("mapped file block checksum failed")]
    BlockChecksum,
    /// A required feature is unknown.
    #[error("mapped file requires unsupported feature flags 0x{0:08x}")]
    UnsupportedRequiredFlags(u32),
    /// Collection identity does not match the caller's boundary.
    #[error("mapped file collection identity mismatch")]
    WrongCollection,
    /// File partition identity disagrees with its partition directory.
    #[error("mapped file belongs to the wrong partition")]
    WrongPartition,
    /// Checked offset/length arithmetic failed.
    #[error("mapped file offset or length is invalid")]
    InvalidRange,
    /// Target generation already exists and immutable publication refused overwrite.
    #[error("immutable target already exists")]
    TargetExists,
    /// Alignment bytes must remain zero in V1.
    #[error("mapped file contains non-zero alignment padding")]
    NonZeroPadding,
}

impl MappedFile {
    /// Opens and validates a read-only mapping.
    pub fn open(
        path: &Path,
        expected_kind: FileKind,
        expected_collection: Option<[u8; 16]>,
    ) -> Result<Self, StorageError> {
        let file = OpenOptions::new().read(true).open(path)?;
        let metadata = file.metadata()?;
        if metadata.len()
            < u64::try_from(COMMON_HEADER_LEN).map_err(|_| StorageError::InvalidRange)?
        {
            return Err(StorageError::Truncated);
        }
        let map = map_read_only(&file)?;
        let header = validate_common_header(&map)?;
        if header.kind != expected_kind {
            return Err(StorageError::WrongFileKind {
                expected: expected_kind,
                actual: header.kind,
            });
        }
        if let Some(collection_id) = expected_collection
            && header.collection_id != collection_id
        {
            return Err(StorageError::WrongCollection);
        }
        if let Some(partition_id) = partition_id_from_path(path)
            && header.partition_id != partition_id
        {
            return Err(StorageError::WrongPartition);
        }
        Ok(Self {
            path: path.to_path_buf(),
            file,
            map,
            header,
        })
    }

    /// Validated common header.
    pub fn header(&self) -> CommonHeader {
        self.header
    }

    /// Exact immutable mapped bytes.
    pub fn bytes(&self) -> &[u8] {
        &self.map
    }

    /// Final published path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Validates and returns the block at `offset`.
    pub fn block_at(&self, offset: usize) -> Result<ValidatedBlock<'_>, StorageError> {
        checked_block(&self.map, offset)
    }

    /// Validates the first V1 block beginning immediately after the common header.
    pub fn first_block(&self, expected_kind: u16) -> Result<ValidatedBlock<'_>, StorageError> {
        let block = self.block_at(COMMON_HEADER_LEN)?;
        if block.kind != expected_kind {
            return Err(StorageError::WrongBlockKind {
                expected: expected_kind,
                actual: block.kind,
            });
        }
        Ok(block)
    }

    /// SHA-256 of the complete mapped file.
    pub fn sha256(&self) -> [u8; 32] {
        sha256_bytes(&self.map)
    }
}

/// Builds a complete single-block V1 file image.
pub fn build_file_image(spec: FileImageSpec<'_>) -> Result<Vec<u8>, StorageError> {
    if spec.required_flags != 0 {
        return Err(StorageError::UnsupportedRequiredFlags(spec.required_flags));
    }
    let unaligned = COMMON_HEADER_LEN
        .checked_add(BLOCK_HEADER_LEN)
        .and_then(|value| value.checked_add(spec.payload.len()))
        .ok_or(StorageError::InvalidRange)?;
    let file_length = align_up(unaligned, ALIGNMENT)?;
    let file_length_u64 = u64::try_from(file_length).map_err(|_| StorageError::InvalidRange)?;

    let mut bytes = vec![0_u8; file_length];
    bytes[0..8].copy_from_slice(&FILE_MAGIC);
    put_u16(&mut bytes, 8, spec.kind as u16)?;
    put_u16(&mut bytes, 10, FORMAT_MAJOR)?;
    put_u16(&mut bytes, 12, FORMAT_MINOR)?;
    put_u16(
        &mut bytes,
        14,
        u16::try_from(COMMON_HEADER_LEN).map_err(|_| StorageError::InvalidRange)?,
    )?;
    bytes[16..32].copy_from_slice(&spec.collection_id);
    put_u32(&mut bytes, 32, spec.partition_id)?;
    put_u32(&mut bytes, 36, spec.schema_version)?;
    put_u64(&mut bytes, 40, spec.creation_sequence)?;
    put_u64(&mut bytes, 48, file_length_u64)?;
    put_u32(&mut bytes, 56, spec.required_flags)?;
    let header_crc = crc32c::crc32c(&bytes[0..60]);
    put_u32(&mut bytes, 60, header_crc)?;

    let block_offset = COMMON_HEADER_LEN;
    put_u16(&mut bytes, block_offset, spec.block_kind)?;
    put_u16(&mut bytes, block_offset + 2, spec.block_flags)?;
    put_u64(
        &mut bytes,
        block_offset + 4,
        u64::try_from(spec.payload.len()).map_err(|_| StorageError::InvalidRange)?,
    )?;
    put_u32(&mut bytes, block_offset + 12, crc32c::crc32c(spec.payload))?;
    let payload_start = block_offset + BLOCK_HEADER_LEN;
    let payload_end = payload_start
        .checked_add(spec.payload.len())
        .ok_or(StorageError::InvalidRange)?;
    bytes[payload_start..payload_end].copy_from_slice(spec.payload);
    Ok(bytes)
}

/// Extracts the conventional `partitions/<u32>` identity from a storage path.
#[must_use]
pub fn partition_id_from_path(path: &Path) -> Option<u32> {
    let components = path.components().collect::<Vec<_>>();
    components.windows(2).find_map(|pair| {
        (pair[0].as_os_str() == "partitions")
            .then(|| pair[1].as_os_str().to_str()?.parse::<u32>().ok())
            .flatten()
    })
}

/// Publishes immutable bytes via a restrictive temporary file, flush, and same-directory rename.
pub fn publish_atomic(path: &Path, bytes: &[u8]) -> Result<PublishedFile, StorageError> {
    let parent = path.parent().ok_or_else(|| {
        StorageError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "published file has no parent directory",
        ))
    })?;
    fs::create_dir_all(parent)?;
    if path.exists() {
        return Err(StorageError::TargetExists);
    }
    let file_name = path
        .file_name()
        .and_then(|value| value.to_str())
        .ok_or_else(|| {
            StorageError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "published filename is not valid UTF-8",
            ))
        })?;
    let temporary = parent.join(format!(".{file_name}.tmp-{}", Uuid::new_v4()));
    let write_result = (|| -> Result<(), StorageError> {
        let mut file = create_restricted(&temporary)?;
        file.write_all(bytes)?;
        fault_injection(file_name, "before_flush");
        file.sync_data()?;
        fault_injection(file_name, "after_flush");
        drop(file);
        fault_injection(file_name, "before_rename");
        fs::rename(&temporary, path)?;
        fault_injection(file_name, "after_rename");
        sync_parent(parent)?;
        Ok(())
    })();
    if write_result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    write_result?;
    Ok(PublishedFile {
        path: path.to_path_buf(),
        sha256: sha256_bytes(bytes),
        length: u64::try_from(bytes.len()).map_err(|_| StorageError::InvalidRange)?,
    })
}

/// Validates a common header from arbitrary bytes without mapping them.
pub fn validate_common_header(bytes: &[u8]) -> Result<CommonHeader, StorageError> {
    if bytes.len() < COMMON_HEADER_LEN {
        return Err(StorageError::Truncated);
    }
    if bytes[0..8] != FILE_MAGIC {
        return Err(StorageError::InvalidMagic);
    }
    let kind = FileKind::try_from(read_u16(bytes, 8)?)?;
    let format_major = read_u16(bytes, 10)?;
    let format_minor = read_u16(bytes, 12)?;
    if format_major != FORMAT_MAJOR || format_minor > FORMAT_MINOR {
        return Err(StorageError::UnsupportedVersion {
            major: format_major,
            minor: format_minor,
        });
    }
    if usize::from(read_u16(bytes, 14)?) != COMMON_HEADER_LEN {
        return Err(StorageError::InvalidHeaderLength);
    }
    let mut collection_id = [0_u8; 16];
    collection_id.copy_from_slice(&bytes[16..32]);
    let partition_id = read_u32(bytes, 32)?;
    let schema_version = read_u32(bytes, 36)?;
    let creation_sequence = read_u64(bytes, 40)?;
    let file_length = read_u64(bytes, 48)?;
    let actual_length = u64::try_from(bytes.len()).map_err(|_| StorageError::InvalidRange)?;
    if file_length != actual_length {
        return Err(StorageError::LengthMismatch);
    }
    let required_flags = read_u32(bytes, 56)?;
    if required_flags != 0 {
        return Err(StorageError::UnsupportedRequiredFlags(required_flags));
    }
    if read_u32(bytes, 60)? != crc32c::crc32c(&bytes[0..60]) {
        return Err(StorageError::HeaderChecksum);
    }
    Ok(CommonHeader {
        kind,
        format_major,
        format_minor,
        collection_id,
        partition_id,
        schema_version,
        creation_sequence,
        file_length,
        required_flags,
    })
}

/// SHA-256 helper used for manifest references.
pub fn sha256_bytes(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// Checked little-endian u16 reader.
pub fn read_u16(bytes: &[u8], offset: usize) -> Result<u16, StorageError> {
    let slice = checked_slice(bytes, offset, 2)?;
    Ok(u16::from_le_bytes(
        slice.try_into().map_err(|_| StorageError::InvalidRange)?,
    ))
}

/// Checked little-endian u32 reader.
pub fn read_u32(bytes: &[u8], offset: usize) -> Result<u32, StorageError> {
    let slice = checked_slice(bytes, offset, 4)?;
    Ok(u32::from_le_bytes(
        slice.try_into().map_err(|_| StorageError::InvalidRange)?,
    ))
}

/// Checked little-endian u64 reader.
pub fn read_u64(bytes: &[u8], offset: usize) -> Result<u64, StorageError> {
    let slice = checked_slice(bytes, offset, 8)?;
    Ok(u64::from_le_bytes(
        slice.try_into().map_err(|_| StorageError::InvalidRange)?,
    ))
}

/// Checked immutable slice.
pub fn checked_slice(bytes: &[u8], offset: usize, length: usize) -> Result<&[u8], StorageError> {
    let end = offset
        .checked_add(length)
        .ok_or(StorageError::InvalidRange)?;
    bytes.get(offset..end).ok_or(StorageError::Truncated)
}

fn checked_block(bytes: &[u8], offset: usize) -> Result<ValidatedBlock<'_>, StorageError> {
    let header = checked_slice(bytes, offset, BLOCK_HEADER_LEN)?;
    let kind = read_u16(header, 0)?;
    let flags = read_u16(header, 2)?;
    let payload_length =
        usize::try_from(read_u64(header, 4)?).map_err(|_| StorageError::InvalidRange)?;
    let expected_crc = read_u32(header, 12)?;
    let payload_start = offset
        .checked_add(BLOCK_HEADER_LEN)
        .ok_or(StorageError::InvalidRange)?;
    let payload = checked_slice(bytes, payload_start, payload_length)?;
    if crc32c::crc32c(payload) != expected_crc {
        return Err(StorageError::BlockChecksum);
    }
    let end = align_up(
        payload_start
            .checked_add(payload_length)
            .ok_or(StorageError::InvalidRange)?,
        ALIGNMENT,
    )?;
    if end > bytes.len() {
        return Err(StorageError::Truncated);
    }
    let payload_end = payload_start
        .checked_add(payload_length)
        .ok_or(StorageError::InvalidRange)?;
    if checked_slice(bytes, payload_end, end - payload_end)?
        .iter()
        .any(|byte| *byte != 0)
    {
        return Err(StorageError::NonZeroPadding);
    }
    Ok(ValidatedBlock {
        kind,
        flags,
        payload,
        range: offset..end,
    })
}

fn put_u16(bytes: &mut [u8], offset: usize, value: u16) -> Result<(), StorageError> {
    put_bytes(bytes, offset, &value.to_le_bytes())
}

fn put_u32(bytes: &mut [u8], offset: usize, value: u32) -> Result<(), StorageError> {
    put_bytes(bytes, offset, &value.to_le_bytes())
}

fn put_u64(bytes: &mut [u8], offset: usize, value: u64) -> Result<(), StorageError> {
    put_bytes(bytes, offset, &value.to_le_bytes())
}

fn put_bytes(bytes: &mut [u8], offset: usize, value: &[u8]) -> Result<(), StorageError> {
    let end = offset
        .checked_add(value.len())
        .ok_or(StorageError::InvalidRange)?;
    let destination = bytes.get_mut(offset..end).ok_or(StorageError::Truncated)?;
    destination.copy_from_slice(value);
    Ok(())
}

fn align_up(value: usize, alignment: usize) -> Result<usize, StorageError> {
    let mask = alignment.checked_sub(1).ok_or(StorageError::InvalidRange)?;
    value
        .checked_add(mask)
        .map(|candidate| candidate & !mask)
        .ok_or(StorageError::InvalidRange)
}

fn fault_injection(file_name: &str, boundary: &str) {
    let kind = if file_name.starts_with("catalog-g") {
        "catalog"
    } else if file_name.starts_with("manifest-g") {
        "manifest"
    } else if file_name.starts_with("storage-manifest-g") {
        "storage_manifest"
    } else {
        return;
    };
    let expected = format!("{kind}_{boundary}");
    if std::env::var("SROTARA_FAULT_INJECT").as_deref() == Ok(expected.as_str()) {
        std::process::abort();
    }
}

#[allow(unsafe_code)]
fn map_read_only(file: &File) -> Result<Mmap, StorageError> {
    // SAFETY: the process holds exclusive ownership of the data directory, published files are
    // immutable and never truncated in place, and the returned MappedFile owns `file` for at least
    // as long as the mapping. Consumers receive only checked immutable slices.
    let mapping = unsafe { MmapOptions::new().map(file) }?;
    Ok(mapping)
}

#[cfg(unix)]
fn create_restricted(path: &Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;
    OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(path)
}

#[cfg(not(unix))]
fn create_restricted(path: &Path) -> io::Result<File> {
    OpenOptions::new().create_new(true).write(true).open(path)
}

#[cfg(unix)]
fn sync_parent(parent: &Path) -> io::Result<()> {
    File::open(parent)?.sync_all()
}

#[cfg(not(unix))]
fn sync_parent(_parent: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn image() -> Vec<u8> {
        build_file_image(FileImageSpec {
            kind: FileKind::Catalog,
            collection_id: [0; 16],
            partition_id: 0,
            schema_version: 0,
            creation_sequence: 7,
            required_flags: 0,
            block_kind: 1,
            block_flags: 0,
            payload: b"catalog-payload",
        })
        .expect("build valid file")
    }

    #[test]
    fn round_trips_published_mapping_and_block() {
        let temporary = tempdir().expect("temporary directory");
        let path = temporary.path().join("catalog-g00000000000000000007.srt");
        let bytes = image();
        let published = publish_atomic(&path, &bytes).expect("publish file");
        assert_eq!(published.sha256, sha256_bytes(&bytes));
        let mapped =
            MappedFile::open(&path, FileKind::Catalog, Some([0; 16])).expect("open mapped file");
        assert_eq!(mapped.header().creation_sequence, 7);
        assert_eq!(
            mapped.first_block(1).expect("validated block").payload,
            b"catalog-payload"
        );
    }

    #[test]
    fn partition_directory_binds_mutable_and_immutable_headers() {
        let temporary = tempdir().expect("temporary directory");
        let partition = temporary.path().join("partitions").join("37");
        std::fs::create_dir_all(&partition).expect("partition directory");
        let mutable_path = partition.join("active.srt");
        let mutable = MutableMappedFile::create(
            &mutable_path,
            FileKind::MutableDelta,
            [3; 16],
            1,
            1,
            COMMON_HEADER_LEN + 64,
        )
        .expect("partitioned mutable file");
        assert_eq!(
            validate_common_header(mutable.read(0, mutable.len()).expect("mapped bytes"))
                .expect("valid header")
                .partition_id,
            37,
        );

        let immutable_path = partition.join("immutable.srt");
        let image = build_file_image(FileImageSpec {
            kind: FileKind::Record,
            collection_id: [3; 16],
            partition_id: 37,
            schema_version: 1,
            creation_sequence: 1,
            required_flags: 0,
            block_kind: 1,
            block_flags: 0,
            payload: b"partitioned",
        })
        .expect("partition image");
        publish_atomic(&immutable_path, &image).expect("publish partition image");
        assert_eq!(
            MappedFile::open(&immutable_path, FileKind::Record, Some([3; 16]))
                .expect("open matching partition")
                .header()
                .partition_id,
            37,
        );
        let wrong_path = temporary
            .path()
            .join("partitions")
            .join("38")
            .join("wrong.srt");
        std::fs::create_dir_all(wrong_path.parent().expect("wrong parent"))
            .expect("wrong partition directory");
        std::fs::copy(&immutable_path, &wrong_path).expect("copy wrong partition file");
        assert!(matches!(
            MappedFile::open(&wrong_path, FileKind::Record, Some([3; 16])),
            Err(StorageError::WrongPartition)
        ));
    }

    #[test]
    fn rejects_truncation_header_corruption_and_block_corruption() {
        let bytes = image();
        assert!(matches!(
            validate_common_header(&bytes[..20]),
            Err(StorageError::Truncated)
        ));

        let mut header_corrupt = bytes.clone();
        header_corrupt[40] ^= 0x80;
        assert!(matches!(
            validate_common_header(&header_corrupt),
            Err(StorageError::HeaderChecksum)
        ));

        let temporary = tempdir().expect("temporary directory");
        let path = temporary.path().join("corrupt.srt");
        let mut block_corrupt = bytes;
        block_corrupt[COMMON_HEADER_LEN + BLOCK_HEADER_LEN] ^= 0x40;
        fs::write(&path, block_corrupt).expect("write fixture");
        let mapped =
            MappedFile::open(&path, FileKind::Catalog, None).expect("header remains valid");
        assert!(matches!(
            mapped.first_block(1),
            Err(StorageError::BlockChecksum)
        ));
    }

    #[test]
    fn refuses_unknown_required_flags_and_overwrite() {
        let mut bytes = image();
        put_u32(&mut bytes, 56, 1).expect("set flag");
        let crc = crc32c::crc32c(&bytes[0..60]);
        put_u32(&mut bytes, 60, crc).expect("repair header crc");
        assert!(matches!(
            validate_common_header(&bytes),
            Err(StorageError::UnsupportedRequiredFlags(1))
        ));

        let temporary = tempdir().expect("temporary directory");
        let path = temporary.path().join("immutable.srt");
        let valid = image();
        publish_atomic(&path, &valid).expect("first publication");
        assert!(matches!(
            publish_atomic(&path, &valid),
            Err(StorageError::TargetExists)
        ));
    }

    #[test]
    fn rejects_unsupported_versions_wrong_block_kind_and_non_zero_padding() {
        let mut unsupported = image();
        put_u16(&mut unsupported, 10, 2).expect("set major version");
        let header_crc = crc32c::crc32c(&unsupported[0..60]);
        put_u32(&mut unsupported, 60, header_crc).expect("repair header crc");
        assert!(matches!(
            validate_common_header(&unsupported),
            Err(StorageError::UnsupportedVersion { major: 2, minor: 0 })
        ));

        let temporary = tempdir().expect("temporary directory");
        let path = temporary.path().join("wrong-block.srt");
        let valid = image();
        publish_atomic(&path, &valid).expect("publish");
        let mapped = MappedFile::open(&path, FileKind::Catalog, None).expect("map");
        assert!(matches!(
            mapped.first_block(99),
            Err(StorageError::WrongBlockKind {
                expected: 99,
                actual: 1
            })
        ));

        let padding_path = temporary.path().join("padding.srt");
        let mut padding = build_file_image(FileImageSpec {
            kind: FileKind::Catalog,
            collection_id: [0; 16],
            partition_id: 0,
            schema_version: 0,
            creation_sequence: 8,
            required_flags: 0,
            block_kind: 1,
            block_flags: 0,
            payload: b"x",
        })
        .expect("build padded file");
        *padding.last_mut().expect("padding byte") = 1;
        publish_atomic(&padding_path, &padding).expect("publish");
        let mapped = MappedFile::open(&padding_path, FileKind::Catalog, None).expect("map");
        assert!(matches!(
            mapped.first_block(1),
            Err(StorageError::NonZeroPadding)
        ));
    }
}
