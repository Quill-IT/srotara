use std::collections::HashSet;
use std::path::Path;

use srotara_storage::{
    BLOCK_HEADER_LEN, COMMON_HEADER_LEN, FileImageSpec, FileKind, MappedFile, StorageError,
    build_file_image, checked_slice, read_u16, read_u32, read_u64, sha256_bytes,
};
use thiserror::Error;
use uuid::Uuid;

use crate::model::{
    Cardinality, CollectionDefinition, CollectionDescriptor, DocumentOverride, ExpirationPolicy,
    FieldDefinition, IndexDefinition, IndexType, NormalizedField, SchemaError, ValueType,
    encode_schema, validate_collection_name,
};

pub(crate) const CATALOG_BLOCK_KIND: u16 = 1;
pub(crate) const MANIFEST_BLOCK_KIND: u16 = 2;
const CATALOG_PAYLOAD_HEADER: usize = 72;
const CATALOG_DIRECTORY_ENTRY: usize = 16;
const OPERATION_FIXED: usize = 72;
const DESCRIPTOR_FIXED: usize = 136;
const FIELD_FIXED: usize = 12;
const MANIFEST_PAYLOAD_LENGTH: usize = 104;
const NONE_DURATION: u64 = u64::MAX;

#[derive(Debug, Error)]
pub(crate) enum CodecError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Schema(#[from] SchemaError),
    #[error("invalid UTF-8 in catalog descriptor")]
    Utf8(#[from] std::str::Utf8Error),
    #[error("invalid V1 catalog or manifest: {0}")]
    Invalid(&'static str),
}

#[derive(Debug)]
pub(crate) struct CatalogSnapshot {
    mapping: MappedFile,
    generation: u64,
    count: usize,
    directory_offset: usize,
    payload_offset: usize,
    payload_length: usize,
    operation_count: usize,
    operations_offset: usize,
    operations_length: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PersistedOperationKind {
    UpdateExpiration = 1,
    Delete = 2,
}

impl TryFrom<u8> for PersistedOperationKind {
    type Error = CodecError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::UpdateExpiration),
            2 => Ok(Self::Delete),
            _ => Err(CodecError::Invalid("operation kind")),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PersistedOperationState {
    Completed = 1,
    PendingReclamation = 2,
}

impl TryFrom<u8> for PersistedOperationState {
    type Error = CodecError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Completed),
            2 => Ok(Self::PendingReclamation),
            _ => Err(CodecError::Invalid("operation state")),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PersistedOperation {
    pub(crate) idempotency_key: String,
    pub(crate) operation_id: String,
    pub(crate) collection_name: String,
    pub(crate) prior_create_idempotency_key: String,
    pub(crate) collection_id: Uuid,
    pub(crate) request_digest: [u8; 32],
    pub(crate) kind: PersistedOperationKind,
    pub(crate) state: PersistedOperationState,
    pub(crate) message: String,
}

impl CatalogSnapshot {
    pub(crate) fn open(path: &Path) -> Result<Self, CodecError> {
        let mapping = MappedFile::open(path, FileKind::Catalog, Some([0; 16]))?;
        if mapping.header().partition_id != 0 || mapping.header().schema_version != 0 {
            return Err(CodecError::Invalid("catalog common header identity"));
        }
        let (
            generation,
            count,
            directory_offset,
            payload_length,
            operation_count,
            operations_offset,
            operations_length,
        ) = {
            let block = mapping.first_block(CATALOG_BLOCK_KIND)?;
            let payload = block.payload;
            if payload.len() < CATALOG_PAYLOAD_HEADER || &payload[0..8] != b"SRTRCAT1" {
                return Err(CodecError::Invalid("catalog payload header"));
            }
            let generation = read_u64(payload, 8)?;
            if generation != mapping.header().creation_sequence {
                return Err(CodecError::Invalid("catalog generation mismatch"));
            }
            let count = usize::try_from(read_u32(payload, 16)?)
                .map_err(|_| CodecError::Invalid("count"))?;
            let operation_count = usize::try_from(read_u32(payload, 20)?)
                .map_err(|_| CodecError::Invalid("operation count"))?;
            let directory_offset = to_usize(read_u64(payload, 24)?)?;
            let records_offset = to_usize(read_u64(payload, 32)?)?;
            let records_length = to_usize(read_u64(payload, 40)?)?;
            let operations_offset = to_usize(read_u64(payload, 48)?)?;
            let operations_length = to_usize(read_u64(payload, 56)?)?;
            if read_u64(payload, 64)? != 0 {
                return Err(CodecError::Invalid("catalog reserved field"));
            }
            let directory_length = count
                .checked_mul(CATALOG_DIRECTORY_ENTRY)
                .ok_or(CodecError::Invalid("directory overflow"))?;
            checked_slice(payload, directory_offset, directory_length)?;
            checked_slice(payload, records_offset, records_length)?;
            checked_slice(payload, operations_offset, operations_length)?;
            if directory_offset != CATALOG_PAYLOAD_HEADER
                || records_offset
                    != directory_offset
                        .checked_add(directory_length)
                        .ok_or(CodecError::Invalid("records offset overflow"))?
                || records_offset
                    .checked_add(records_length)
                    .ok_or(CodecError::Invalid("records length overflow"))?
                    != operations_offset
                || operations_offset
                    .checked_add(operations_length)
                    .ok_or(CodecError::Invalid("operations length overflow"))?
                    != payload.len()
            {
                return Err(CodecError::Invalid("catalog section boundaries"));
            }
            (
                generation,
                count,
                directory_offset,
                payload.len(),
                operation_count,
                operations_offset,
                operations_length,
            )
        };

        let snapshot = Self {
            mapping,
            generation,
            count,
            directory_offset,
            payload_offset: COMMON_HEADER_LEN + BLOCK_HEADER_LEN,
            payload_length,
            operation_count,
            operations_offset,
            operations_length,
        };
        let mut previous_name: Option<String> = None;
        let mut collection_ids = HashSet::with_capacity(count);
        let mut create_keys = HashSet::with_capacity(count);
        for index in 0..count {
            let descriptor = snapshot.descriptor(index)?;
            let folded = descriptor.name.to_ascii_lowercase();
            if previous_name
                .as_ref()
                .is_some_and(|previous| previous >= &folded)
            {
                return Err(CodecError::Invalid("catalog names are not strictly sorted"));
            }
            if descriptor.collection_id.is_nil()
                || !collection_ids.insert(descriptor.collection_id)
                || validate_collection_name(&descriptor.name).is_err()
                || !valid_idempotency_key(&descriptor.create_idempotency_key)
                || !create_keys.insert(descriptor.create_idempotency_key.clone())
            {
                return Err(CodecError::Invalid("catalog descriptor identity"));
            }
            previous_name = Some(folded);
        }
        let operations = snapshot.operations()?;
        let mut operation_ids = HashSet::with_capacity(operations.len());
        let mut idempotency_keys = HashSet::with_capacity(operations.len());
        for operation in operations {
            if operation.operation_id.is_empty()
                || operation.collection_name.is_empty()
                || validate_collection_name(&operation.collection_name).is_err()
                || !valid_idempotency_key(&operation.idempotency_key)
                || (operation.kind == PersistedOperationKind::Delete
                    && !valid_idempotency_key(&operation.prior_create_idempotency_key))
                || (operation.kind == PersistedOperationKind::UpdateExpiration
                    && !operation.prior_create_idempotency_key.is_empty())
                || operation.collection_id.is_nil()
                || !operation_ids.insert(operation.operation_id)
                || !idempotency_keys.insert(operation.idempotency_key)
            {
                return Err(CodecError::Invalid("operation receipt identity"));
            }
        }
        Ok(snapshot)
    }

    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    pub(crate) fn count(&self) -> usize {
        self.count
    }

    pub(crate) fn mapped_bytes(&self) -> u64 {
        self.mapping.header().file_length
    }

    pub(crate) fn descriptor(&self, index: usize) -> Result<CollectionDescriptor, CodecError> {
        let payload = checked_slice(
            self.mapping.bytes(),
            self.payload_offset,
            self.payload_length,
        )?;
        let entry_offset = self
            .directory_offset
            .checked_add(
                index
                    .checked_mul(CATALOG_DIRECTORY_ENTRY)
                    .ok_or(CodecError::Invalid("directory index overflow"))?,
            )
            .ok_or(CodecError::Invalid("directory index overflow"))?;
        if index >= self.count {
            return Err(CodecError::Invalid("directory index out of bounds"));
        }
        let record_offset = to_usize(read_u64(payload, entry_offset)?)?;
        let record_length = usize::try_from(read_u32(payload, entry_offset + 8)?)
            .map_err(|_| CodecError::Invalid("record length"))?;
        let expected_crc = read_u32(payload, entry_offset + 12)?;
        let record = checked_slice(payload, record_offset, record_length)?;
        if crc32c::crc32c(record) != expected_crc {
            return Err(StorageError::BlockChecksum.into());
        }
        decode_descriptor(record)
    }

    pub(crate) fn find(&self, name: &str) -> Result<Option<CollectionDescriptor>, CodecError> {
        let target = name.to_ascii_lowercase();
        let mut low = 0_usize;
        let mut high = self.count;
        while low < high {
            let middle = low + (high - low) / 2;
            let descriptor = self.descriptor(middle)?;
            match descriptor.name.to_ascii_lowercase().cmp(&target) {
                std::cmp::Ordering::Less => low = middle + 1,
                std::cmp::Ordering::Greater => high = middle,
                std::cmp::Ordering::Equal => return Ok(Some(descriptor)),
            }
        }
        Ok(None)
    }

    pub(crate) fn page(
        &self,
        start: usize,
        limit: usize,
    ) -> Result<Vec<CollectionDescriptor>, CodecError> {
        let end = start.saturating_add(limit).min(self.count);
        (start..end).map(|index| self.descriptor(index)).collect()
    }

    pub(crate) fn all(&self) -> Result<Vec<CollectionDescriptor>, CodecError> {
        self.page(0, self.count)
    }

    pub(crate) fn operations(&self) -> Result<Vec<PersistedOperation>, CodecError> {
        let payload = checked_slice(
            self.mapping.bytes(),
            self.payload_offset,
            self.payload_length,
        )?;
        let operations = checked_slice(payload, self.operations_offset, self.operations_length)?;
        let mut cursor = 0_usize;
        let mut decoded = Vec::with_capacity(self.operation_count);
        for _ in 0..self.operation_count {
            let fixed = checked_slice(operations, cursor, OPERATION_FIXED)?;
            if read_u16(fixed, 0)? != 1
                || read_u16(fixed, 2)? != 0
                || fixed[6..8].iter().any(|byte| *byte != 0)
                || read_u16(fixed, 22)? != 0
            {
                return Err(CodecError::Invalid("operation fixed header"));
            }
            let total_length = usize::try_from(read_u32(fixed, 8)?)
                .map_err(|_| CodecError::Invalid("operation length"))?;
            let record = checked_slice(operations, cursor, total_length)?;
            let key_length = usize::from(read_u16(fixed, 12)?);
            let id_length = usize::from(read_u16(fixed, 14)?);
            let name_length = usize::from(read_u16(fixed, 16)?);
            let message_length = usize::from(read_u16(fixed, 18)?);
            let prior_create_key_length = usize::from(read_u16(fixed, 20)?);
            let expected_length = OPERATION_FIXED
                .checked_add(key_length)
                .and_then(|value| value.checked_add(id_length))
                .and_then(|value| value.checked_add(name_length))
                .and_then(|value| value.checked_add(message_length))
                .and_then(|value| value.checked_add(prior_create_key_length))
                .ok_or(CodecError::Invalid("operation length overflow"))?;
            if total_length != expected_length {
                return Err(CodecError::Invalid("operation record length"));
            }
            let mut string_cursor = OPERATION_FIXED;
            let idempotency_key = read_string(record, &mut string_cursor, key_length)?.to_owned();
            let operation_id = read_string(record, &mut string_cursor, id_length)?.to_owned();
            let collection_name = read_string(record, &mut string_cursor, name_length)?.to_owned();
            let message = read_string(record, &mut string_cursor, message_length)?.to_owned();
            let prior_create_idempotency_key =
                read_string(record, &mut string_cursor, prior_create_key_length)?.to_owned();
            let mut collection_id = [0_u8; 16];
            collection_id.copy_from_slice(checked_slice(fixed, 24, 16)?);
            let mut request_digest = [0_u8; 32];
            request_digest.copy_from_slice(checked_slice(fixed, 40, 32)?);
            decoded.push(PersistedOperation {
                idempotency_key,
                operation_id,
                collection_name,
                prior_create_idempotency_key,
                collection_id: Uuid::from_bytes(collection_id),
                request_digest,
                kind: PersistedOperationKind::try_from(fixed[4])?,
                state: PersistedOperationState::try_from(fixed[5])?,
                message,
            });
            cursor = cursor
                .checked_add(total_length)
                .ok_or(CodecError::Invalid("operation cursor overflow"))?;
        }
        if cursor != operations.len() {
            return Err(CodecError::Invalid("operation trailing bytes"));
        }
        Ok(decoded)
    }
}

pub(crate) fn build_catalog_image(
    generation: u64,
    descriptors: &[CollectionDescriptor],
    operations: &[PersistedOperation],
) -> Result<Vec<u8>, CodecError> {
    let mut sorted = descriptors.to_vec();
    sorted.sort_unstable_by(|left, right| {
        left.name
            .to_ascii_lowercase()
            .cmp(&right.name.to_ascii_lowercase())
    });

    let directory_length = sorted
        .len()
        .checked_mul(CATALOG_DIRECTORY_ENTRY)
        .ok_or(CodecError::Invalid("directory length overflow"))?;
    let records_offset = CATALOG_PAYLOAD_HEADER
        .checked_add(directory_length)
        .ok_or(CodecError::Invalid("records offset overflow"))?;
    let mut payload = vec![0_u8; records_offset];
    payload[0..8].copy_from_slice(b"SRTRCAT1");
    put_u64(&mut payload, 8, generation)?;
    put_u32(
        &mut payload,
        16,
        u32::try_from(sorted.len()).map_err(|_| CodecError::Invalid("catalog too large"))?,
    )?;
    put_u32(
        &mut payload,
        20,
        u32::try_from(operations.len()).map_err(|_| CodecError::Invalid("too many operations"))?,
    )?;
    put_u64(
        &mut payload,
        24,
        u64::try_from(CATALOG_PAYLOAD_HEADER)
            .map_err(|_| CodecError::Invalid("directory offset"))?,
    )?;
    put_u64(
        &mut payload,
        32,
        u64::try_from(records_offset).map_err(|_| CodecError::Invalid("records offset"))?,
    )?;

    for (index, descriptor) in sorted.iter().enumerate() {
        let record = encode_descriptor(descriptor)?;
        let offset = payload.len();
        payload.extend_from_slice(&record);
        let directory = CATALOG_PAYLOAD_HEADER + index * CATALOG_DIRECTORY_ENTRY;
        put_u64(
            &mut payload,
            directory,
            u64::try_from(offset).map_err(|_| CodecError::Invalid("record offset"))?,
        )?;
        put_u32(
            &mut payload,
            directory + 8,
            u32::try_from(record.len()).map_err(|_| CodecError::Invalid("record length"))?,
        )?;
        put_u32(&mut payload, directory + 12, crc32c::crc32c(&record))?;
    }
    let records_length = payload
        .len()
        .checked_sub(records_offset)
        .ok_or(CodecError::Invalid("records length"))?;
    put_u64(
        &mut payload,
        40,
        u64::try_from(records_length).map_err(|_| CodecError::Invalid("records length"))?,
    )?;
    let operations_offset = payload.len();
    for operation in operations {
        payload.extend_from_slice(&encode_operation(operation)?);
    }
    let operations_length = payload
        .len()
        .checked_sub(operations_offset)
        .ok_or(CodecError::Invalid("operations length"))?;
    put_u64(
        &mut payload,
        48,
        u64::try_from(operations_offset).map_err(|_| CodecError::Invalid("operations offset"))?,
    )?;
    put_u64(
        &mut payload,
        56,
        u64::try_from(operations_length).map_err(|_| CodecError::Invalid("operations length"))?,
    )?;
    put_u64(&mut payload, 64, 0)?;

    Ok(build_file_image(FileImageSpec {
        kind: FileKind::Catalog,
        collection_id: [0; 16],
        partition_id: 0,
        schema_version: 0,
        creation_sequence: generation,
        required_flags: 0,
        block_kind: CATALOG_BLOCK_KIND,
        block_flags: 0,
        payload: &payload,
    })?)
}

fn encode_operation(operation: &PersistedOperation) -> Result<Vec<u8>, CodecError> {
    let lengths = [
        operation.idempotency_key.len(),
        operation.operation_id.len(),
        operation.collection_name.len(),
        operation.message.len(),
        operation.prior_create_idempotency_key.len(),
    ];
    let total_length = lengths.iter().try_fold(OPERATION_FIXED, |total, length| {
        total
            .checked_add(*length)
            .ok_or(CodecError::Invalid("operation length overflow"))
    })?;
    let mut bytes = vec![0_u8; OPERATION_FIXED];
    put_u16(&mut bytes, 0, 1)?;
    put_u16(&mut bytes, 2, 0)?;
    bytes[4] = operation.kind as u8;
    bytes[5] = operation.state as u8;
    put_u32(
        &mut bytes,
        8,
        u32::try_from(total_length).map_err(|_| CodecError::Invalid("operation length"))?,
    )?;
    for (index, length) in lengths.into_iter().enumerate() {
        put_u16(
            &mut bytes,
            12 + index * 2,
            u16::try_from(length).map_err(|_| CodecError::Invalid("operation string length"))?,
        )?;
    }
    put_u16(&mut bytes, 22, 0)?;
    bytes[24..40].copy_from_slice(operation.collection_id.as_bytes());
    bytes[40..72].copy_from_slice(&operation.request_digest);
    bytes.extend_from_slice(operation.idempotency_key.as_bytes());
    bytes.extend_from_slice(operation.operation_id.as_bytes());
    bytes.extend_from_slice(operation.collection_name.as_bytes());
    bytes.extend_from_slice(operation.message.as_bytes());
    bytes.extend_from_slice(operation.prior_create_idempotency_key.as_bytes());
    Ok(bytes)
}

fn read_string<'a>(
    bytes: &'a [u8],
    cursor: &mut usize,
    length: usize,
) -> Result<&'a str, CodecError> {
    let value = std::str::from_utf8(checked_slice(bytes, *cursor, length)?)?;
    *cursor = cursor
        .checked_add(length)
        .ok_or(CodecError::Invalid("string offset overflow"))?;
    Ok(value)
}

fn valid_idempotency_key(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-'))
}

pub(crate) fn build_manifest_image(
    descriptor: &CollectionDescriptor,
) -> Result<Vec<u8>, CodecError> {
    let mut payload = vec![0_u8; MANIFEST_PAYLOAD_LENGTH];
    payload[0..8].copy_from_slice(b"SRTRMAN1");
    put_u64(&mut payload, 8, descriptor.manifest_generation)?;
    put_u64(&mut payload, 16, descriptor.config_version)?;
    put_u64(&mut payload, 24, 0)?;
    put_u64(&mut payload, 32, 0)?;
    payload[40..72].copy_from_slice(&descriptor.schema.fingerprint);
    put_u64(
        &mut payload,
        72,
        encode_duration(descriptor.expiration.default_ttl_seconds),
    )?;
    put_u64(
        &mut payload,
        80,
        encode_duration(descriptor.expiration.max_ttl_seconds),
    )?;
    payload[88] = descriptor.expiration.document_override as u8;
    put_u32(&mut payload, 96, 0)?;
    put_u32(&mut payload, 100, 0)?;
    Ok(build_file_image(FileImageSpec {
        kind: FileKind::Manifest,
        collection_id: *descriptor.collection_id.as_bytes(),
        partition_id: 0,
        schema_version: descriptor.schema.version,
        creation_sequence: descriptor.manifest_generation,
        required_flags: 0,
        block_kind: MANIFEST_BLOCK_KIND,
        block_flags: 0,
        payload: &payload,
    })?)
}

pub(crate) fn validate_manifest(
    path: &Path,
    descriptor: &CollectionDescriptor,
) -> Result<u64, CodecError> {
    let mapping = MappedFile::open(
        path,
        FileKind::Manifest,
        Some(*descriptor.collection_id.as_bytes()),
    )?;
    if mapping.header().partition_id != 0
        || mapping.header().schema_version != descriptor.schema.version
        || mapping.header().creation_sequence != descriptor.manifest_generation
    {
        return Err(CodecError::Invalid("manifest common header identity"));
    }
    if mapping.sha256() != descriptor.manifest_digest {
        return Err(CodecError::Invalid("manifest SHA-256 mismatch"));
    }
    let block = mapping.first_block(MANIFEST_BLOCK_KIND)?;
    let payload = block.payload;
    if payload.len() != MANIFEST_PAYLOAD_LENGTH || &payload[0..8] != b"SRTRMAN1" {
        return Err(CodecError::Invalid("manifest payload header"));
    }
    if read_u64(payload, 8)? != descriptor.manifest_generation
        || read_u64(payload, 16)? != descriptor.config_version
        || read_u64(payload, 24)? != 0
        || read_u64(payload, 32)? != 0
        || checked_slice(payload, 40, 32)? != descriptor.schema.fingerprint
        || decode_duration(read_u64(payload, 72)?)? != descriptor.expiration.default_ttl_seconds
        || decode_duration(read_u64(payload, 80)?)? != descriptor.expiration.max_ttl_seconds
        || DocumentOverride::try_from(payload[88])? != descriptor.expiration.document_override
        || payload[89..96].iter().any(|byte| *byte != 0)
        || read_u32(payload, 96)? != 0
        || read_u32(payload, 100)? != 0
    {
        return Err(CodecError::Invalid("manifest descriptor mismatch"));
    }
    Ok(mapping.header().file_length)
}

pub(crate) fn manifest_digest(bytes: &[u8]) -> [u8; 32] {
    sha256_bytes(bytes)
}

fn encode_descriptor(descriptor: &CollectionDescriptor) -> Result<Vec<u8>, CodecError> {
    let name_length = u16::try_from(descriptor.name.len())
        .map_err(|_| CodecError::Invalid("collection name length"))?;
    let key_length = u16::try_from(descriptor.create_idempotency_key.len())
        .map_err(|_| CodecError::Invalid("idempotency key length"))?;
    let mut bytes = vec![0_u8; DESCRIPTOR_FIXED];
    put_u16(&mut bytes, 0, 1)?;
    put_u16(&mut bytes, 2, 0)?;
    bytes[8..24].copy_from_slice(descriptor.collection_id.as_bytes());
    put_u64(&mut bytes, 24, descriptor.config_version)?;
    put_u64(&mut bytes, 32, descriptor.manifest_generation)?;
    bytes[40..72].copy_from_slice(&descriptor.manifest_digest);
    bytes[72..104].copy_from_slice(&descriptor.schema.fingerprint);
    put_u32(&mut bytes, 104, descriptor.schema.version)?;
    put_u16(&mut bytes, 108, name_length)?;
    put_u16(&mut bytes, 110, key_length)?;
    put_u64(
        &mut bytes,
        112,
        encode_duration(descriptor.expiration.default_ttl_seconds),
    )?;
    put_u64(
        &mut bytes,
        120,
        encode_duration(descriptor.expiration.max_ttl_seconds),
    )?;
    bytes[128] = descriptor.expiration.document_override as u8;
    put_u16(
        &mut bytes,
        134,
        u16::try_from(descriptor.schema.fields.len())
            .map_err(|_| CodecError::Invalid("field count"))?,
    )?;
    bytes.extend_from_slice(descriptor.name.as_bytes());
    bytes.extend_from_slice(descriptor.create_idempotency_key.as_bytes());
    for field in &descriptor.schema.fields {
        let name_length = u16::try_from(field.name.len())
            .map_err(|_| CodecError::Invalid("field name length"))?;
        let start = bytes.len();
        bytes.resize(
            start
                .checked_add(FIELD_FIXED)
                .ok_or(CodecError::Invalid("field overflow"))?,
            0,
        );
        put_u16(&mut bytes, start, field.field_id)?;
        put_u16(&mut bytes, start + 2, name_length)?;
        bytes[start + 4] = field.value_type as u8;
        bytes[start + 5] = field.cardinality as u8;
        bytes[start + 6] = u8::from(field.key) | (u8::from(field.nullable) << 1);
        bytes[start + 7] = field.index.map_or(0, |value| value as u8);
        put_u16(&mut bytes, start + 8, field.precision.unwrap_or(0))?;
        put_u16(&mut bytes, start + 10, field.scale.unwrap_or(0))?;
        bytes.extend_from_slice(field.name.as_bytes());
    }
    let total_length =
        u32::try_from(bytes.len()).map_err(|_| CodecError::Invalid("descriptor length"))?;
    put_u32(&mut bytes, 4, total_length)?;
    Ok(bytes)
}

fn decode_descriptor(bytes: &[u8]) -> Result<CollectionDescriptor, CodecError> {
    if bytes.len() < DESCRIPTOR_FIXED
        || read_u16(bytes, 0)? != 1
        || read_u16(bytes, 2)? != 0
        || usize::try_from(read_u32(bytes, 4)?)
            .map_err(|_| CodecError::Invalid("descriptor length"))?
            != bytes.len()
        || bytes[129..134].iter().any(|byte| *byte != 0)
    {
        return Err(CodecError::Invalid("descriptor fixed header"));
    }
    let mut collection_bytes = [0_u8; 16];
    collection_bytes.copy_from_slice(checked_slice(bytes, 8, 16)?);
    let collection_id = Uuid::from_bytes(collection_bytes);
    let config_version = read_u64(bytes, 24)?;
    let manifest_generation = read_u64(bytes, 32)?;
    let mut manifest_digest = [0_u8; 32];
    manifest_digest.copy_from_slice(checked_slice(bytes, 40, 32)?);
    let mut stored_fingerprint = [0_u8; 32];
    stored_fingerprint.copy_from_slice(checked_slice(bytes, 72, 32)?);
    let schema_version = read_u32(bytes, 104)?;
    let name_length = usize::from(read_u16(bytes, 108)?);
    let key_length = usize::from(read_u16(bytes, 110)?);
    let expiration = ExpirationPolicy {
        default_ttl_seconds: decode_duration(read_u64(bytes, 112)?)?,
        max_ttl_seconds: decode_duration(read_u64(bytes, 120)?)?,
        document_override: DocumentOverride::try_from(bytes[128])?,
    };
    expiration.validate()?;
    let field_count = usize::from(read_u16(bytes, 134)?);
    let name_start = DESCRIPTOR_FIXED;
    let name = std::str::from_utf8(checked_slice(bytes, name_start, name_length)?)?.to_owned();
    let key_start = name_start
        .checked_add(name_length)
        .ok_or(CodecError::Invalid("idempotency offset"))?;
    let create_idempotency_key =
        std::str::from_utf8(checked_slice(bytes, key_start, key_length)?)?.to_owned();
    let mut cursor = key_start
        .checked_add(key_length)
        .ok_or(CodecError::Invalid("field offset"))?;
    let mut fields = Vec::with_capacity(field_count);
    for expected_id in 0..field_count {
        let fixed = checked_slice(bytes, cursor, FIELD_FIXED)?;
        let field_id = read_u16(fixed, 0)?;
        if usize::from(field_id) != expected_id {
            return Err(CodecError::Invalid("non-canonical field id"));
        }
        let field_name_length = usize::from(read_u16(fixed, 2)?);
        let value_type = ValueType::try_from(fixed[4])?;
        let cardinality = Cardinality::try_from(fixed[5])?;
        if fixed[6] & !0b11 != 0 {
            return Err(CodecError::Invalid("unknown field flags"));
        }
        let key = fixed[6] & 1 != 0;
        let nullable = fixed[6] & 2 != 0;
        let index = if fixed[7] == 0 {
            None
        } else {
            Some(IndexType::try_from(fixed[7])?)
        };
        let precision = match read_u16(fixed, 8)? {
            0 => None,
            value => Some(value),
        };
        let scale = match read_u16(fixed, 10)? {
            0 => None,
            value => Some(value),
        };
        cursor = cursor
            .checked_add(FIELD_FIXED)
            .ok_or(CodecError::Invalid("field offset"))?;
        let field_name =
            std::str::from_utf8(checked_slice(bytes, cursor, field_name_length)?)?.to_owned();
        cursor = cursor
            .checked_add(field_name_length)
            .ok_or(CodecError::Invalid("field offset"))?;
        fields.push(NormalizedField {
            field_id,
            name: field_name,
            value_type,
            cardinality,
            key,
            index,
            nullable,
            precision,
            scale,
        });
    }
    if cursor != bytes.len() {
        return Err(CodecError::Invalid("descriptor trailing bytes"));
    }
    let canonical = encode_schema(schema_version, &fields)?;
    if sha256_bytes(&canonical) != stored_fingerprint {
        return Err(CodecError::Invalid("schema fingerprint mismatch"));
    }
    let normalized = CollectionDefinition {
        name: name.clone(),
        schema_version,
        expiration,
        fields: fields
            .iter()
            .map(|field| FieldDefinition {
                name: field.name.clone(),
                value_type: field.value_type,
                cardinality: field.cardinality,
                key: field.key,
                index: field.index.map(|index_type| IndexDefinition { index_type }),
                nullable: Some(field.nullable),
                precision: field.precision,
                scale: field.scale,
            })
            .collect(),
    }
    .normalize()?;
    if normalized.fingerprint != stored_fingerprint || normalized.fields != fields {
        return Err(CodecError::Invalid("non-canonical normalized schema"));
    }
    Ok(CollectionDescriptor {
        collection_id,
        name,
        schema: normalized,
        config_version,
        expiration,
        manifest_generation,
        manifest_digest,
        create_idempotency_key,
    })
}

fn encode_duration(value: Option<u64>) -> u64 {
    value.unwrap_or(NONE_DURATION)
}

fn decode_duration(value: u64) -> Result<Option<u64>, CodecError> {
    if value == NONE_DURATION {
        Ok(None)
    } else {
        Ok(Some(value))
    }
}

fn to_usize(value: u64) -> Result<usize, CodecError> {
    usize::try_from(value).map_err(|_| CodecError::Invalid("offset exceeds address space"))
}

fn put_u16(bytes: &mut [u8], offset: usize, value: u16) -> Result<(), CodecError> {
    put(bytes, offset, &value.to_le_bytes())
}

fn put_u32(bytes: &mut [u8], offset: usize, value: u32) -> Result<(), CodecError> {
    put(bytes, offset, &value.to_le_bytes())
}

fn put_u64(bytes: &mut [u8], offset: usize, value: u64) -> Result<(), CodecError> {
    put(bytes, offset, &value.to_le_bytes())
}

fn put(bytes: &mut [u8], offset: usize, value: &[u8]) -> Result<(), CodecError> {
    let end = offset
        .checked_add(value.len())
        .ok_or(CodecError::Invalid("write offset overflow"))?;
    bytes
        .get_mut(offset..end)
        .ok_or(CodecError::Invalid("write out of bounds"))?
        .copy_from_slice(value);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{CollectionDefinition, FieldDefinition, IndexDefinition, ValueType};
    use srotara_storage::publish_atomic;
    use tempfile::tempdir;

    fn descriptor() -> CollectionDescriptor {
        let definition = CollectionDefinition {
            name: "products".to_owned(),
            schema_version: 1,
            expiration: ExpirationPolicy::default(),
            fields: vec![FieldDefinition {
                name: "id".to_owned(),
                value_type: ValueType::String,
                cardinality: Cardinality::Scalar,
                key: true,
                index: None::<IndexDefinition>,
                nullable: None,
                precision: None,
                scale: None,
            }],
        };
        CollectionDescriptor {
            collection_id: Uuid::from_u128(1),
            name: definition.name.clone(),
            schema: definition.normalize().expect("normalize"),
            config_version: 1,
            expiration: definition.expiration,
            manifest_generation: 1,
            manifest_digest: [7; 32],
            create_idempotency_key: "request-1".to_owned(),
        }
    }

    #[test]
    fn catalog_fixture_round_trips_through_mapping() {
        let temporary = tempdir().expect("temporary");
        let path = temporary.path().join("catalog-g00000000000000000001.srt");
        let image = build_catalog_image(1, &[descriptor()], &[]).expect("catalog image");
        publish_atomic(&path, &image).expect("publish");
        let snapshot = CatalogSnapshot::open(&path).expect("open snapshot");
        assert_eq!(snapshot.generation(), 1);
        assert_eq!(
            snapshot.find("PRODUCTS").expect("lookup").expect("found"),
            descriptor()
        );
    }
}
