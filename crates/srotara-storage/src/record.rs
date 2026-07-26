//! Canonical Record Encoding V1.

use crate::{StorageError, checked_slice, read_u16, read_u32, read_u64};

/// Fixed V1 record-header bytes.
pub const RECORD_HEADER_LEN: usize = 88;
/// Fixed V1 field-directory entry bytes.
pub const FIELD_DIRECTORY_ENTRY_LEN: usize = 16;
/// Canonical record version.
pub const RECORD_ENCODING_VERSION: u16 = 1;

const TOMBSTONE: u16 = 1;
const HAS_EXPIRATION: u16 = 2;
const NULL_FIELD: u16 = 1;
const VARIABLE_FIELD: u16 = 2;
const NO_EXPIRATION: i64 = i64::MAX;

/// Logical scalar or array-element type.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum RecordValueType {
    /// UTF-8.
    String = 1,
    /// Signed 64-bit integer.
    Int64 = 2,
    /// IEEE-754 binary64.
    Float64 = 3,
    /// Fixed-scale signed 128-bit integer.
    Decimal = 4,
    /// Signed epoch days.
    Date = 5,
    /// Signed UTC microseconds.
    Timestamp = 6,
    /// Boolean.
    Boolean = 7,
    /// Uninterpreted bytes.
    Bytes = 8,
}

impl TryFrom<u8> for RecordValueType {
    type Error = RecordError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::String),
            2 => Ok(Self::Int64),
            3 => Ok(Self::Float64),
            4 => Ok(Self::Decimal),
            5 => Ok(Self::Date),
            6 => Ok(Self::Timestamp),
            7 => Ok(Self::Boolean),
            8 => Ok(Self::Bytes),
            _ => Err(RecordError::Invalid("unknown value type")),
        }
    }
}

/// Scalar or one-dimensional array.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum RecordCardinality {
    /// Scalar.
    Scalar = 1,
    /// Array.
    Array = 2,
}

impl TryFrom<u8> for RecordCardinality {
    type Error = RecordError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Scalar),
            2 => Ok(Self::Array),
            _ => Err(RecordError::Invalid("unknown cardinality")),
        }
    }
}

/// Owned canonical value at the schema/record boundary.
#[derive(Clone, Debug, PartialEq)]
pub enum RecordValue {
    /// Whole scalar or array is null.
    Null,
    /// String scalar.
    String(String),
    /// Integer scalar.
    Int64(i64),
    /// Float scalar.
    Float64(f64),
    /// Unscaled decimal scalar.
    Decimal(i128),
    /// Date scalar.
    Date(i32),
    /// Timestamp scalar.
    Timestamp(i64),
    /// Boolean scalar.
    Boolean(bool),
    /// Bytes scalar.
    Bytes(Vec<u8>),
    /// String array.
    StringArray(Vec<String>),
    /// Integer array.
    Int64Array(Vec<i64>),
    /// Float array.
    Float64Array(Vec<f64>),
    /// Decimal array.
    DecimalArray(Vec<i128>),
    /// Date array.
    DateArray(Vec<i32>),
    /// Timestamp array.
    TimestampArray(Vec<i64>),
    /// Boolean array.
    BooleanArray(Vec<bool>),
    /// Bytes array.
    BytesArray(Vec<Vec<u8>>),
}

/// One schema-normalized record field.
#[derive(Clone, Debug, PartialEq)]
pub struct RecordField {
    /// Stable schema field ID.
    pub field_id: u16,
    /// Declared type.
    pub value_type: RecordValueType,
    /// Declared cardinality.
    pub cardinality: RecordCardinality,
    /// Value.
    pub value: RecordValue,
}

/// Version and visibility metadata.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecordMetadata {
    /// Stable collection-local document identity.
    pub document_id: u64,
    /// Monotonic key version.
    pub document_version: u64,
    /// Monotonic collection commit sequence.
    pub commit_sequence: u64,
    /// Schema version.
    pub schema_version: u32,
    /// Absolute expiration, if any.
    pub effective_expiration_utc_micros: Option<i64>,
    /// Delete marker.
    pub tombstone: bool,
}

/// Validated mapped record view.
#[derive(Clone, Copy, Debug)]
pub struct RecordView<'a> {
    bytes: &'a [u8],
    metadata: RecordMetadata,
    field_count: usize,
}

/// Validated field view.
#[derive(Clone, Copy, Debug)]
pub struct FieldView<'a> {
    /// Stable field ID.
    pub field_id: u16,
    /// Logical type.
    pub value_type: RecordValueType,
    /// Logical cardinality.
    pub cardinality: RecordCardinality,
    /// Whole-value null marker.
    pub is_null: bool,
    encoded: &'a [u8],
}

/// Record codec error.
#[derive(Debug, thiserror::Error)]
pub enum RecordError {
    /// Checked storage access failed.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// Invalid record or logical value.
    #[error("invalid canonical record: {0}")]
    Invalid(&'static str),
}

impl RecordView<'_> {
    /// Metadata.
    pub fn metadata(&self) -> RecordMetadata {
        self.metadata
    }

    /// Field count.
    pub fn field_count(&self) -> usize {
        self.field_count
    }

    /// Exact record bytes.
    pub fn bytes(&self) -> &[u8] {
        self.bytes
    }

    /// Finds one field directly from the fixed directory.
    pub fn field(&self, field_id: u16) -> Result<Option<FieldView<'_>>, RecordError> {
        let directory = usize_from_u32(read_u32(self.bytes, 56)?)?;
        for position in 0..self.field_count {
            let entry = field_entry(self.bytes, directory, position)?;
            let candidate = read_u16(entry, 0)?;
            if candidate == field_id {
                return parse_field(self.bytes, entry).map(Some);
            }
            if candidate > field_id {
                break;
            }
        }
        Ok(None)
    }

    /// Returns all field views in stable ID order.
    pub fn fields(&self) -> Result<Vec<FieldView<'_>>, RecordError> {
        let directory = usize_from_u32(read_u32(self.bytes, 56)?)?;
        (0..self.field_count)
            .map(|position| parse_field(self.bytes, field_entry(self.bytes, directory, position)?))
            .collect()
    }
}

impl<'a> FieldView<'a> {
    /// Exact value bytes.
    pub fn encoded(&self) -> &'a [u8] {
        self.encoded
    }

    /// Decodes the logical value.
    pub fn decode(&self) -> Result<RecordValue, RecordError> {
        if self.is_null {
            Ok(RecordValue::Null)
        } else {
            decode_value(self.value_type, self.cardinality, self.encoded)
        }
    }
}

/// Encodes one complete record.
pub fn encode_record(
    metadata: RecordMetadata,
    fields: &[RecordField],
) -> Result<Vec<u8>, RecordError> {
    if metadata.document_id == 0 || metadata.document_version == 0 || metadata.commit_sequence == 0
    {
        return Err(RecordError::Invalid("zero identity or sequence"));
    }
    if metadata.tombstone && !fields.is_empty() {
        return Err(RecordError::Invalid("tombstone has fields"));
    }
    let mut fields = fields.to_vec();
    fields.sort_unstable_by_key(|field| field.field_id);
    if fields
        .windows(2)
        .any(|pair| pair[0].field_id == pair[1].field_id)
    {
        return Err(RecordError::Invalid("duplicate field ID"));
    }

    let bitmap_offset = RECORD_HEADER_LEN;
    let bitmap_length = fields.len().div_ceil(8);
    let directory_offset = align8(checked_add(bitmap_offset, bitmap_length)?)?;
    let directory_length = checked_mul(fields.len(), FIELD_DIRECTORY_ENTRY_LEN)?;
    let fixed_offset = align8(checked_add(directory_offset, directory_length)?)?;
    let mut fixed = Vec::new();
    let mut variable = Vec::new();
    let mut locations = Vec::with_capacity(fields.len());

    for field in &fields {
        validate_shape(field)?;
        if field.value == RecordValue::Null {
            locations.push((NULL_FIELD, 0, 0));
            continue;
        }
        let value = encode_value(&field.value)?;
        let variable_width = is_variable(field.value_type);
        let section = if variable_width {
            &mut variable
        } else {
            &mut fixed
        };
        let offset = section.len();
        section.extend_from_slice(&value);
        pad8(section);
        locations.push((
            if variable_width { VARIABLE_FIELD } else { 0 },
            offset,
            value.len(),
        ));
    }
    let fixed_length = fixed.len();
    let variable_offset = align8(checked_add(fixed_offset, fixed_length)?)?;
    let total = align8(checked_add(variable_offset, variable.len())?)?;
    let mut bytes = vec![0; total];

    put(&mut bytes, 0, &u32_from_usize(total)?.to_le_bytes())?;
    put(&mut bytes, 4, &RECORD_ENCODING_VERSION.to_le_bytes())?;
    let mut flags = if metadata.tombstone { TOMBSTONE } else { 0 };
    if metadata.effective_expiration_utc_micros.is_some() {
        flags |= HAS_EXPIRATION;
    }
    put(&mut bytes, 6, &flags.to_le_bytes())?;
    put(&mut bytes, 8, &metadata.document_id.to_le_bytes())?;
    put(&mut bytes, 16, &metadata.document_version.to_le_bytes())?;
    put(&mut bytes, 24, &metadata.commit_sequence.to_le_bytes())?;
    put(&mut bytes, 32, &metadata.schema_version.to_le_bytes())?;
    put(&mut bytes, 36, &u32_from_usize(fields.len())?.to_le_bytes())?;
    put(
        &mut bytes,
        40,
        &metadata
            .effective_expiration_utc_micros
            .unwrap_or(NO_EXPIRATION)
            .to_le_bytes(),
    )?;
    for (offset, value) in [
        (48, bitmap_offset),
        (52, bitmap_length),
        (56, directory_offset),
        (60, directory_length),
        (64, fixed_offset),
        (68, fixed_length),
        (72, variable_offset),
        (76, variable.len()),
    ] {
        put(&mut bytes, offset, &u32_from_usize(value)?.to_le_bytes())?;
    }

    for (position, (field, (entry_flags, relative, length))) in
        fields.iter().zip(locations).enumerate()
    {
        if entry_flags & NULL_FIELD != 0 {
            bytes[bitmap_offset + position / 8] |= 1 << (position % 8);
        }
        let entry = checked_add(directory_offset, checked_mul(position, 16)?)?;
        put(&mut bytes, entry, &field.field_id.to_le_bytes())?;
        bytes[entry + 2] = field.value_type as u8;
        bytes[entry + 3] = field.cardinality as u8;
        put(&mut bytes, entry + 4, &entry_flags.to_le_bytes())?;
        let absolute = if entry_flags & NULL_FIELD != 0 {
            0
        } else if entry_flags & VARIABLE_FIELD != 0 {
            checked_add(variable_offset, relative)?
        } else {
            checked_add(fixed_offset, relative)?
        };
        put(
            &mut bytes,
            entry + 8,
            &u32_from_usize(absolute)?.to_le_bytes(),
        )?;
        put(
            &mut bytes,
            entry + 12,
            &u32_from_usize(length)?.to_le_bytes(),
        )?;
    }
    bytes[fixed_offset..fixed_offset + fixed.len()].copy_from_slice(&fixed);
    bytes[variable_offset..variable_offset + variable.len()].copy_from_slice(&variable);
    let checksum = crc32c::crc32c(&bytes[84..]);
    put(&mut bytes, 80, &checksum.to_le_bytes())?;
    Ok(bytes)
}

/// Validates one complete record.
pub fn parse_record(bytes: &[u8]) -> Result<RecordView<'_>, RecordError> {
    if bytes.len() < RECORD_HEADER_LEN
        || usize_from_u32(read_u32(bytes, 0)?)? != bytes.len()
        || bytes.len() % 8 != 0
        || read_u16(bytes, 4)? != RECORD_ENCODING_VERSION
        || read_u32(bytes, 84)? != 0
        || read_u32(bytes, 80)? != crc32c::crc32c(&bytes[84..])
    {
        return Err(RecordError::Invalid("header, length, or checksum"));
    }
    let flags = read_u16(bytes, 6)?;
    if flags & !(TOMBSTONE | HAS_EXPIRATION) != 0 {
        return Err(RecordError::Invalid("record flags"));
    }
    let count = usize_from_u32(read_u32(bytes, 36)?)?;
    let bitmap = usize_from_u32(read_u32(bytes, 48)?)?;
    let bitmap_length = usize_from_u32(read_u32(bytes, 52)?)?;
    let directory = usize_from_u32(read_u32(bytes, 56)?)?;
    let directory_length = usize_from_u32(read_u32(bytes, 60)?)?;
    let fixed = usize_from_u32(read_u32(bytes, 64)?)?;
    let fixed_length = usize_from_u32(read_u32(bytes, 68)?)?;
    let variable = usize_from_u32(read_u32(bytes, 72)?)?;
    let variable_length = usize_from_u32(read_u32(bytes, 76)?)?;
    if bitmap != RECORD_HEADER_LEN
        || bitmap_length != count.div_ceil(8)
        || directory_length != checked_mul(count, 16)?
        || directory % 8 != 0
        || fixed % 8 != 0
        || variable % 8 != 0
    {
        return Err(RecordError::Invalid("section layout"));
    }
    checked_slice(bytes, bitmap, bitmap_length)?;
    checked_slice(bytes, directory, directory_length)?;
    checked_slice(bytes, fixed, fixed_length)?;
    checked_slice(bytes, variable, variable_length)?;
    let expiration = read_i64(bytes, 40)?;
    if (flags & HAS_EXPIRATION == 0) != (expiration == NO_EXPIRATION)
        || flags & TOMBSTONE != 0 && count != 0
    {
        return Err(RecordError::Invalid("expiration or tombstone metadata"));
    }
    let mut prior = None;
    for position in 0..count {
        let entry = field_entry(bytes, directory, position)?;
        let id = read_u16(entry, 0)?;
        if prior.is_some_and(|value| value >= id) {
            return Err(RecordError::Invalid("field order"));
        }
        prior = Some(id);
        let field = parse_field(bytes, entry)?;
        let null_bit =
            checked_slice(bytes, bitmap + position / 8, 1)?[0] & (1 << (position % 8)) != 0;
        if field.is_null != null_bit {
            return Err(RecordError::Invalid("null bitmap"));
        }
        field.decode()?;
    }
    Ok(RecordView {
        bytes,
        metadata: RecordMetadata {
            document_id: read_u64(bytes, 8)?,
            document_version: read_u64(bytes, 16)?,
            commit_sequence: read_u64(bytes, 24)?,
            schema_version: read_u32(bytes, 32)?,
            effective_expiration_utc_micros: (expiration != NO_EXPIRATION).then_some(expiration),
            tombstone: flags & TOMBSTONE != 0,
        },
        field_count: count,
    })
}

fn field_entry(bytes: &[u8], directory: usize, position: usize) -> Result<&[u8], RecordError> {
    Ok(checked_slice(
        bytes,
        checked_add(directory, checked_mul(position, 16)?)?,
        16,
    )?)
}

fn parse_field<'a>(record: &'a [u8], entry: &[u8]) -> Result<FieldView<'a>, RecordError> {
    let value_type = RecordValueType::try_from(entry[2])?;
    let cardinality = RecordCardinality::try_from(entry[3])?;
    let flags = read_u16(entry, 4)?;
    if flags & !(NULL_FIELD | VARIABLE_FIELD) != 0 || read_u16(entry, 6)? != 0 {
        return Err(RecordError::Invalid("field flags"));
    }
    let offset = usize_from_u32(read_u32(entry, 8)?)?;
    let length = usize_from_u32(read_u32(entry, 12)?)?;
    let is_null = flags & NULL_FIELD != 0;
    if is_null && (offset != 0 || length != 0 || flags & VARIABLE_FIELD != 0)
        || !is_null && (flags & VARIABLE_FIELD != 0) != is_variable(value_type)
    {
        return Err(RecordError::Invalid("field location"));
    }
    Ok(FieldView {
        field_id: read_u16(entry, 0)?,
        value_type,
        cardinality,
        is_null,
        encoded: if is_null {
            &record[0..0]
        } else {
            checked_slice(record, offset, length)?
        },
    })
}

fn validate_shape(field: &RecordField) -> Result<(), RecordError> {
    let shape = match field.value {
        RecordValue::Null => return Ok(()),
        RecordValue::String(_) => (RecordValueType::String, RecordCardinality::Scalar),
        RecordValue::Int64(_) => (RecordValueType::Int64, RecordCardinality::Scalar),
        RecordValue::Float64(_) => (RecordValueType::Float64, RecordCardinality::Scalar),
        RecordValue::Decimal(_) => (RecordValueType::Decimal, RecordCardinality::Scalar),
        RecordValue::Date(_) => (RecordValueType::Date, RecordCardinality::Scalar),
        RecordValue::Timestamp(_) => (RecordValueType::Timestamp, RecordCardinality::Scalar),
        RecordValue::Boolean(_) => (RecordValueType::Boolean, RecordCardinality::Scalar),
        RecordValue::Bytes(_) => (RecordValueType::Bytes, RecordCardinality::Scalar),
        RecordValue::StringArray(_) => (RecordValueType::String, RecordCardinality::Array),
        RecordValue::Int64Array(_) => (RecordValueType::Int64, RecordCardinality::Array),
        RecordValue::Float64Array(_) => (RecordValueType::Float64, RecordCardinality::Array),
        RecordValue::DecimalArray(_) => (RecordValueType::Decimal, RecordCardinality::Array),
        RecordValue::DateArray(_) => (RecordValueType::Date, RecordCardinality::Array),
        RecordValue::TimestampArray(_) => (RecordValueType::Timestamp, RecordCardinality::Array),
        RecordValue::BooleanArray(_) => (RecordValueType::Boolean, RecordCardinality::Array),
        RecordValue::BytesArray(_) => (RecordValueType::Bytes, RecordCardinality::Array),
    };
    if shape != (field.value_type, field.cardinality) {
        return Err(RecordError::Invalid("value/schema mismatch"));
    }
    Ok(())
}

fn is_variable(value_type: RecordValueType) -> bool {
    matches!(value_type, RecordValueType::String | RecordValueType::Bytes)
}

fn encode_value(value: &RecordValue) -> Result<Vec<u8>, RecordError> {
    Ok(match value {
        RecordValue::Null => Vec::new(),
        RecordValue::String(value) => value.as_bytes().to_vec(),
        RecordValue::Int64(value) | RecordValue::Timestamp(value) => value.to_le_bytes().to_vec(),
        RecordValue::Float64(value) => canonical_float(*value).to_le_bytes().to_vec(),
        RecordValue::Decimal(value) => value.to_le_bytes().to_vec(),
        RecordValue::Date(value) => value.to_le_bytes().to_vec(),
        RecordValue::Boolean(value) => vec![u8::from(*value)],
        RecordValue::Bytes(value) => value.clone(),
        RecordValue::StringArray(values) => variable_array(values.iter().map(String::as_bytes))?,
        RecordValue::BytesArray(values) => variable_array(values.iter().map(Vec::as_slice))?,
        RecordValue::Int64Array(values) | RecordValue::TimestampArray(values) => {
            fixed_array(values.iter().map(|value| value.to_le_bytes().to_vec()))?
        }
        RecordValue::Float64Array(values) => fixed_array(
            values
                .iter()
                .map(|value| canonical_float(*value).to_le_bytes().to_vec()),
        )?,
        RecordValue::DecimalArray(values) => {
            fixed_array(values.iter().map(|value| value.to_le_bytes().to_vec()))?
        }
        RecordValue::DateArray(values) => {
            fixed_array(values.iter().map(|value| value.to_le_bytes().to_vec()))?
        }
        RecordValue::BooleanArray(values) => {
            fixed_array(values.iter().map(|value| vec![u8::from(*value)]))?
        }
    })
}

fn fixed_array<I: ExactSizeIterator<Item = Vec<u8>>>(values: I) -> Result<Vec<u8>, RecordError> {
    let mut bytes = u32_from_usize(values.len())?.to_le_bytes().to_vec();
    for value in values {
        bytes.extend_from_slice(&value);
    }
    Ok(bytes)
}

fn variable_array<'a, I: ExactSizeIterator<Item = &'a [u8]>>(
    values: I,
) -> Result<Vec<u8>, RecordError> {
    let count = values.len();
    let data_start = checked_add(4, checked_mul(count, 8)?)?;
    let mut bytes = vec![0; data_start];
    put(&mut bytes, 0, &u32_from_usize(count)?.to_le_bytes())?;
    let mut data = Vec::new();
    for (position, value) in values.enumerate() {
        put(
            &mut bytes,
            4 + position * 8,
            &u32_from_usize(checked_add(data_start, data.len())?)?.to_le_bytes(),
        )?;
        put(
            &mut bytes,
            8 + position * 8,
            &u32_from_usize(value.len())?.to_le_bytes(),
        )?;
        data.extend_from_slice(value);
    }
    bytes.extend_from_slice(&data);
    Ok(bytes)
}

fn decode_value(
    value_type: RecordValueType,
    cardinality: RecordCardinality,
    bytes: &[u8],
) -> Result<RecordValue, RecordError> {
    if cardinality == RecordCardinality::Array {
        return decode_array(value_type, bytes);
    }
    Ok(match value_type {
        RecordValueType::String => RecordValue::String(
            std::str::from_utf8(bytes)
                .map_err(|_| RecordError::Invalid("UTF-8"))?
                .to_owned(),
        ),
        RecordValueType::Int64 => RecordValue::Int64(i64_exact(bytes)?),
        RecordValueType::Float64 => RecordValue::Float64(f64::from_bits(u64_exact(bytes)?)),
        RecordValueType::Decimal => RecordValue::Decimal(i128_exact(bytes)?),
        RecordValueType::Date => RecordValue::Date(i32_exact(bytes)?),
        RecordValueType::Timestamp => RecordValue::Timestamp(i64_exact(bytes)?),
        RecordValueType::Boolean => {
            if bytes.len() != 1 || bytes[0] > 1 {
                return Err(RecordError::Invalid("boolean"));
            }
            RecordValue::Boolean(bytes[0] == 1)
        }
        RecordValueType::Bytes => RecordValue::Bytes(bytes.to_vec()),
    })
}

fn decode_array(value_type: RecordValueType, bytes: &[u8]) -> Result<RecordValue, RecordError> {
    let count = usize_from_u32(read_u32(bytes, 0)?)?;
    if is_variable(value_type) {
        let data_start = checked_add(4, checked_mul(count, 8)?)?;
        checked_slice(bytes, 0, data_start)?;
        let mut elements = Vec::with_capacity(count);
        let mut prior_end = data_start;
        for position in 0..count {
            let offset = usize_from_u32(read_u32(bytes, 4 + position * 8)?)?;
            let length = usize_from_u32(read_u32(bytes, 8 + position * 8)?)?;
            if offset < prior_end {
                return Err(RecordError::Invalid("array offsets"));
            }
            elements.push(checked_slice(bytes, offset, length)?);
            prior_end = checked_add(offset, length)?;
        }
        if prior_end != bytes.len() && count != 0 || count == 0 && bytes.len() != 4 {
            return Err(RecordError::Invalid("array trailing bytes"));
        }
        return if value_type == RecordValueType::String {
            Ok(RecordValue::StringArray(
                elements
                    .into_iter()
                    .map(|value| {
                        std::str::from_utf8(value)
                            .map(str::to_owned)
                            .map_err(|_| RecordError::Invalid("UTF-8 array"))
                    })
                    .collect::<Result<_, _>>()?,
            ))
        } else {
            Ok(RecordValue::BytesArray(
                elements.into_iter().map(<[u8]>::to_vec).collect(),
            ))
        };
    }
    let width = match value_type {
        RecordValueType::Int64 | RecordValueType::Float64 | RecordValueType::Timestamp => 8,
        RecordValueType::Decimal => 16,
        RecordValueType::Date => 4,
        RecordValueType::Boolean => 1,
        RecordValueType::String | RecordValueType::Bytes => unreachable!(),
    };
    if bytes.len() != checked_add(4, checked_mul(count, width)?)? {
        return Err(RecordError::Invalid("fixed array length"));
    }
    let body = &bytes[4..];
    Ok(match value_type {
        RecordValueType::Int64 => RecordValue::Int64Array(
            body.chunks_exact(8)
                .map(i64_exact)
                .collect::<Result<_, _>>()?,
        ),
        RecordValueType::Float64 => RecordValue::Float64Array(
            body.chunks_exact(8)
                .map(u64_exact)
                .map(|value| value.map(f64::from_bits))
                .collect::<Result<_, _>>()?,
        ),
        RecordValueType::Decimal => RecordValue::DecimalArray(
            body.chunks_exact(16)
                .map(i128_exact)
                .collect::<Result<_, _>>()?,
        ),
        RecordValueType::Date => RecordValue::DateArray(
            body.chunks_exact(4)
                .map(i32_exact)
                .collect::<Result<_, _>>()?,
        ),
        RecordValueType::Timestamp => RecordValue::TimestampArray(
            body.chunks_exact(8)
                .map(i64_exact)
                .collect::<Result<_, _>>()?,
        ),
        RecordValueType::Boolean => {
            if body.iter().any(|value| *value > 1) {
                return Err(RecordError::Invalid("boolean array"));
            }
            RecordValue::BooleanArray(body.iter().map(|value| *value == 1).collect())
        }
        RecordValueType::String | RecordValueType::Bytes => unreachable!(),
    })
}

fn canonical_float(value: f64) -> u64 {
    if value.is_nan() {
        0x7ff8_0000_0000_0000
    } else {
        value.to_bits()
    }
}

fn read_i64(bytes: &[u8], offset: usize) -> Result<i64, RecordError> {
    i64_exact(checked_slice(bytes, offset, 8)?)
}

fn i32_exact(bytes: &[u8]) -> Result<i32, RecordError> {
    Ok(i32::from_le_bytes(
        bytes
            .try_into()
            .map_err(|_| RecordError::Invalid("i32 width"))?,
    ))
}

fn i64_exact(bytes: &[u8]) -> Result<i64, RecordError> {
    Ok(i64::from_le_bytes(
        bytes
            .try_into()
            .map_err(|_| RecordError::Invalid("i64 width"))?,
    ))
}

fn i128_exact(bytes: &[u8]) -> Result<i128, RecordError> {
    Ok(i128::from_le_bytes(
        bytes
            .try_into()
            .map_err(|_| RecordError::Invalid("i128 width"))?,
    ))
}

fn u64_exact(bytes: &[u8]) -> Result<u64, RecordError> {
    Ok(u64::from_le_bytes(
        bytes
            .try_into()
            .map_err(|_| RecordError::Invalid("u64 width"))?,
    ))
}

fn put(bytes: &mut [u8], offset: usize, value: &[u8]) -> Result<(), RecordError> {
    checked_add(offset, value.len())
        .ok()
        .and_then(|end| bytes.get_mut(offset..end))
        .ok_or(RecordError::Invalid("write range"))?
        .copy_from_slice(value);
    Ok(())
}

fn checked_add(left: usize, right: usize) -> Result<usize, RecordError> {
    left.checked_add(right)
        .ok_or(RecordError::Invalid("offset overflow"))
}

fn checked_mul(left: usize, right: usize) -> Result<usize, RecordError> {
    left.checked_mul(right)
        .ok_or(RecordError::Invalid("length overflow"))
}

fn align8(value: usize) -> Result<usize, RecordError> {
    checked_add(value, 7).map(|candidate| candidate & !7)
}

fn pad8(bytes: &mut Vec<u8>) {
    bytes.resize((bytes.len() + 7) & !7, 0);
}

fn u32_from_usize(value: usize) -> Result<u32, RecordError> {
    u32::try_from(value).map_err(|_| RecordError::Invalid("u32 overflow"))
}

fn usize_from_u32(value: u32) -> Result<usize, RecordError> {
    usize::try_from(value).map_err(|_| RecordError::Invalid("usize overflow"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scalar_array_null_and_empty_array_round_trip() {
        let metadata = RecordMetadata {
            document_id: 7,
            document_version: 2,
            commit_sequence: 11,
            schema_version: 1,
            effective_expiration_utc_micros: Some(99),
            tombstone: false,
        };
        let fields = vec![
            RecordField {
                field_id: 0,
                value_type: RecordValueType::String,
                cardinality: RecordCardinality::Scalar,
                value: RecordValue::String("Grüße".to_owned()),
            },
            RecordField {
                field_id: 1,
                value_type: RecordValueType::Int64,
                cardinality: RecordCardinality::Array,
                value: RecordValue::Int64Array(vec![i64::MIN, 0, i64::MAX]),
            },
            RecordField {
                field_id: 2,
                value_type: RecordValueType::Bytes,
                cardinality: RecordCardinality::Array,
                value: RecordValue::BytesArray(vec![Vec::new(), vec![0, 255]]),
            },
            RecordField {
                field_id: 3,
                value_type: RecordValueType::Boolean,
                cardinality: RecordCardinality::Array,
                value: RecordValue::BooleanArray(Vec::new()),
            },
            RecordField {
                field_id: 4,
                value_type: RecordValueType::Date,
                cardinality: RecordCardinality::Scalar,
                value: RecordValue::Null,
            },
        ];
        let bytes = encode_record(metadata, &fields).expect("encode");
        let record = parse_record(&bytes).expect("parse");
        assert_eq!(record.metadata(), metadata);
        for expected in fields {
            assert_eq!(
                record
                    .field(expected.field_id)
                    .expect("field lookup")
                    .expect("present")
                    .decode()
                    .expect("decode"),
                expected.value
            );
        }
    }

    #[test]
    fn malformed_records_fail_closed() {
        let bytes = encode_record(
            RecordMetadata {
                document_id: 1,
                document_version: 1,
                commit_sequence: 1,
                schema_version: 1,
                effective_expiration_utc_micros: None,
                tombstone: false,
            },
            &[RecordField {
                field_id: 0,
                value_type: RecordValueType::String,
                cardinality: RecordCardinality::Scalar,
                value: RecordValue::String("key".to_owned()),
            }],
        )
        .expect("encode");
        let mut checksum = bytes.clone();
        *checksum.last_mut().expect("last") ^= 1;
        assert!(parse_record(&checksum).is_err());
        let mut offset = bytes;
        offset[RECORD_HEADER_LEN + 8..RECORD_HEADER_LEN + 12]
            .copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(parse_record(&offset).is_err());
    }
}
