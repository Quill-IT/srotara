//! Canonical little-endian V1 row ABI.

use crate::FunctionError;

/// Canonical ABI frame magic.
pub const ABI_MAGIC: [u8; 8] = *b"SRTRABI1";
/// Canonical ABI header length.
pub const ABI_HEADER_LEN: usize = 32;
const ABI_ENTRY_LEN: usize = 16;
/// Current guest ABI major version.
pub const ABI_MAJOR: u16 = 1;
/// Current guest ABI minor version.
pub const ABI_MINOR: u16 = 0;

/// Stable scalar type numbers used in every ABI entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[repr(u8)]
pub enum AbiValueType {
    /// UTF-8 string.
    String = 1,
    /// Signed 64-bit integer.
    Int64 = 2,
    /// Canonical IEEE-754 binary64.
    Float64 = 3,
    /// Signed 128-bit scaled decimal.
    Decimal = 4,
    /// Days since Unix epoch.
    Date = 5,
    /// Microseconds since Unix epoch.
    Timestamp = 6,
    /// Zero or one.
    Boolean = 7,
    /// Uninterpreted bytes.
    Bytes = 8,
}

impl TryFrom<u8> for AbiValueType {
    type Error = FunctionError;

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
            _ => Err(FunctionError::InvalidInput),
        }
    }
}

/// Stable scalar/array shape number.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[repr(u8)]
pub enum AbiCardinality {
    /// One value.
    Scalar = 1,
    /// One ordered, duplicate-preserving array.
    Array = 2,
}

impl TryFrom<u8> for AbiCardinality {
    type Error = FunctionError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Scalar),
            2 => Ok(Self::Array),
            _ => Err(FunctionError::InvalidInput),
        }
    }
}

/// One declared field or query argument. `None` represents a whole-value null.
#[derive(Clone, Copy, Debug)]
pub struct AbiEntry<'a> {
    /// Registration-stable field or argument ordinal.
    pub id: u32,
    /// Scalar or array element type.
    pub value_type: AbiValueType,
    /// Scalar or array.
    pub cardinality: AbiCardinality,
    /// Canonically encoded value bytes, or null.
    pub value: Option<&'a [u8]>,
}

/// Encodes declared fields and arguments into one deterministic V1 frame.
pub fn encode_input_frame(
    fields: &[AbiEntry<'_>],
    arguments: &[AbiEntry<'_>],
    maximum_bytes: usize,
) -> Result<Vec<u8>, FunctionError> {
    validate_ids(fields)?;
    validate_ids(arguments)?;
    let count = fields
        .len()
        .checked_add(arguments.len())
        .ok_or(FunctionError::InvalidInput)?;
    let values_offset = ABI_HEADER_LEN
        .checked_add(
            count
                .checked_mul(ABI_ENTRY_LEN)
                .ok_or(FunctionError::InvalidInput)?,
        )
        .ok_or(FunctionError::InvalidInput)?;
    let value_bytes = fields
        .iter()
        .chain(arguments)
        .try_fold(0_usize, |total, entry| {
            validate_value(*entry)?;
            total
                .checked_add(entry.value.map_or(0, <[u8]>::len))
                .ok_or(FunctionError::InvalidInput)
        })?;
    let length = values_offset
        .checked_add(value_bytes)
        .ok_or(FunctionError::InvalidInput)?;
    if length > maximum_bytes || length > u32::MAX as usize {
        return Err(FunctionError::InvalidInput);
    }
    let mut frame = vec![0_u8; length];
    frame[..8].copy_from_slice(&ABI_MAGIC);
    put_u16(&mut frame, 8, ABI_MAJOR)?;
    put_u16(&mut frame, 10, ABI_MINOR)?;
    put_u32(&mut frame, 12, length as u32)?;
    put_u32(&mut frame, 16, fields.len() as u32)?;
    put_u32(&mut frame, 20, arguments.len() as u32)?;
    put_u32(&mut frame, 24, ABI_HEADER_LEN as u32)?;
    put_u32(&mut frame, 28, values_offset as u32)?;
    let mut value_cursor = values_offset;
    for (position, entry) in fields.iter().chain(arguments).enumerate() {
        let offset = ABI_HEADER_LEN + position * ABI_ENTRY_LEN;
        put_u32(&mut frame, offset, entry.id)?;
        frame[offset + 4] = entry.value_type as u8;
        frame[offset + 5] = entry.cardinality as u8;
        put_u16(&mut frame, offset + 6, u16::from(entry.value.is_none()))?;
        if let Some(value) = entry.value {
            put_u32(&mut frame, offset + 8, value_cursor as u32)?;
            put_u32(&mut frame, offset + 12, value.len() as u32)?;
            frame[value_cursor..value_cursor + value.len()].copy_from_slice(value);
            value_cursor += value.len();
        }
    }
    validate_frame(&frame, maximum_bytes)?;
    Ok(frame)
}

/// Builds an empty canonical V1 frame.
pub fn empty_input_frame() -> Vec<u8> {
    encode_input_frame(&[], &[], ABI_HEADER_LEN).expect("empty ABI frame is statically valid")
}

/// Validates the full V1 frame, including entry order, shapes, and checked value ranges.
pub fn validate_frame(frame: &[u8], maximum_bytes: usize) -> Result<(), FunctionError> {
    if frame.len() < ABI_HEADER_LEN || frame.len() > maximum_bytes || frame[..8] != ABI_MAGIC {
        return Err(FunctionError::InvalidInput);
    }
    let major = read_u16(frame, 8)?;
    let minor = read_u16(frame, 10)?;
    let length = read_u32(frame, 12)? as usize;
    let field_count = read_u32(frame, 16)? as usize;
    let argument_count = read_u32(frame, 20)? as usize;
    let table_offset = read_u32(frame, 24)? as usize;
    let values_offset = read_u32(frame, 28)? as usize;
    let count = field_count
        .checked_add(argument_count)
        .ok_or(FunctionError::InvalidInput)?;
    let expected_values = table_offset
        .checked_add(
            count
                .checked_mul(ABI_ENTRY_LEN)
                .ok_or(FunctionError::InvalidInput)?,
        )
        .ok_or(FunctionError::InvalidInput)?;
    if major != ABI_MAJOR
        || minor != ABI_MINOR
        || length != frame.len()
        || table_offset != ABI_HEADER_LEN
        || values_offset != expected_values
        || values_offset > frame.len()
    {
        return Err(FunctionError::InvalidInput);
    }
    let mut value_cursor = values_offset;
    let mut prior_field = None;
    let mut prior_argument = None;
    for position in 0..count {
        let offset = table_offset + position * ABI_ENTRY_LEN;
        let id = read_u32(frame, offset)?;
        let prior = if position < field_count {
            &mut prior_field
        } else {
            &mut prior_argument
        };
        if prior.is_some_and(|value| value >= id) {
            return Err(FunctionError::InvalidInput);
        }
        *prior = Some(id);
        let value_type = AbiValueType::try_from(frame[offset + 4])?;
        let cardinality = AbiCardinality::try_from(frame[offset + 5])?;
        let flags = read_u16(frame, offset + 6)?;
        let value_offset = read_u32(frame, offset + 8)? as usize;
        let value_length = read_u32(frame, offset + 12)? as usize;
        if flags & !1 != 0 {
            return Err(FunctionError::InvalidInput);
        }
        if flags == 1 {
            if value_offset != 0 || value_length != 0 {
                return Err(FunctionError::InvalidInput);
            }
            continue;
        }
        if value_offset != value_cursor {
            return Err(FunctionError::InvalidInput);
        }
        let end = value_offset
            .checked_add(value_length)
            .ok_or(FunctionError::InvalidInput)?;
        let value = frame
            .get(value_offset..end)
            .ok_or(FunctionError::InvalidInput)?;
        validate_encoded_value(value_type, cardinality, value)?;
        value_cursor = end;
    }
    if value_cursor != frame.len() {
        return Err(FunctionError::InvalidInput);
    }
    Ok(())
}

fn validate_ids(entries: &[AbiEntry<'_>]) -> Result<(), FunctionError> {
    if entries.windows(2).any(|pair| pair[0].id >= pair[1].id) {
        return Err(FunctionError::InvalidInput);
    }
    Ok(())
}

fn validate_value(entry: AbiEntry<'_>) -> Result<(), FunctionError> {
    if let Some(value) = entry.value {
        validate_encoded_value(entry.value_type, entry.cardinality, value)?;
    }
    Ok(())
}

fn validate_encoded_value(
    value_type: AbiValueType,
    cardinality: AbiCardinality,
    value: &[u8],
) -> Result<(), FunctionError> {
    if cardinality == AbiCardinality::Array {
        return validate_array(value_type, value);
    }
    let valid = match value_type {
        AbiValueType::String => std::str::from_utf8(value).is_ok(),
        AbiValueType::Int64 | AbiValueType::Float64 | AbiValueType::Timestamp => value.len() == 8,
        AbiValueType::Decimal => value.len() == 16,
        AbiValueType::Date => value.len() == 4,
        AbiValueType::Boolean => value.len() == 1 && value[0] <= 1,
        AbiValueType::Bytes => true,
    };
    valid.then_some(()).ok_or(FunctionError::InvalidInput)
}

fn validate_array(value_type: AbiValueType, value: &[u8]) -> Result<(), FunctionError> {
    let count = read_u32(value, 0)? as usize;
    if matches!(value_type, AbiValueType::String | AbiValueType::Bytes) {
        let data_start = 4_usize
            .checked_add(count.checked_mul(8).ok_or(FunctionError::InvalidInput)?)
            .ok_or(FunctionError::InvalidInput)?;
        value.get(..data_start).ok_or(FunctionError::InvalidInput)?;
        let mut cursor = data_start;
        for position in 0..count {
            let offset = read_u32(value, 4 + position * 8)? as usize;
            let length = read_u32(value, 8 + position * 8)? as usize;
            if offset != cursor {
                return Err(FunctionError::InvalidInput);
            }
            let end = offset
                .checked_add(length)
                .ok_or(FunctionError::InvalidInput)?;
            let element = value.get(offset..end).ok_or(FunctionError::InvalidInput)?;
            if value_type == AbiValueType::String && std::str::from_utf8(element).is_err() {
                return Err(FunctionError::InvalidInput);
            }
            cursor = end;
        }
        return (cursor == value.len())
            .then_some(())
            .ok_or(FunctionError::InvalidInput);
    }
    let width = match value_type {
        AbiValueType::Int64 | AbiValueType::Float64 | AbiValueType::Timestamp => 8,
        AbiValueType::Decimal => 16,
        AbiValueType::Date => 4,
        AbiValueType::Boolean => 1,
        AbiValueType::String | AbiValueType::Bytes => unreachable!(),
    };
    let expected = 4_usize
        .checked_add(
            count
                .checked_mul(width)
                .ok_or(FunctionError::InvalidInput)?,
        )
        .ok_or(FunctionError::InvalidInput)?;
    if expected != value.len()
        || value_type == AbiValueType::Boolean && value[4..].iter().any(|byte| *byte > 1)
    {
        return Err(FunctionError::InvalidInput);
    }
    Ok(())
}

fn read_u16(bytes: &[u8], offset: usize) -> Result<u16, FunctionError> {
    let value = bytes
        .get(offset..offset.checked_add(2).ok_or(FunctionError::InvalidInput)?)
        .ok_or(FunctionError::InvalidInput)?
        .try_into()
        .map_err(|_| FunctionError::InvalidInput)?;
    Ok(u16::from_le_bytes(value))
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32, FunctionError> {
    let value = bytes
        .get(offset..offset.checked_add(4).ok_or(FunctionError::InvalidInput)?)
        .ok_or(FunctionError::InvalidInput)?
        .try_into()
        .map_err(|_| FunctionError::InvalidInput)?;
    Ok(u32::from_le_bytes(value))
}

fn put_u16(bytes: &mut [u8], offset: usize, value: u16) -> Result<(), FunctionError> {
    let target = bytes
        .get_mut(offset..offset.checked_add(2).ok_or(FunctionError::InvalidInput)?)
        .ok_or(FunctionError::InvalidInput)?;
    target.copy_from_slice(&value.to_le_bytes());
    Ok(())
}

fn put_u32(bytes: &mut [u8], offset: usize, value: u32) -> Result<(), FunctionError> {
    let target = bytes
        .get_mut(offset..offset.checked_add(4).ok_or(FunctionError::InvalidInput)?)
        .ok_or(FunctionError::InvalidInput)?;
    target.copy_from_slice(&value.to_le_bytes());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_scalars_arrays_null_and_rejects_corruption() {
        let integer = 42_i64.to_le_bytes();
        let strings = [
            2_u32.to_le_bytes().as_slice(),
            &20_u32.to_le_bytes(),
            &1_u32.to_le_bytes(),
            &21_u32.to_le_bytes(),
            &2_u32.to_le_bytes(),
            b"abb",
        ]
        .concat();
        let fields = [AbiEntry {
            id: 1,
            value_type: AbiValueType::Int64,
            cardinality: AbiCardinality::Scalar,
            value: Some(&integer),
        }];
        let arguments = [
            AbiEntry {
                id: 1,
                value_type: AbiValueType::String,
                cardinality: AbiCardinality::Array,
                value: Some(&strings),
            },
            AbiEntry {
                id: 2,
                value_type: AbiValueType::Bytes,
                cardinality: AbiCardinality::Scalar,
                value: None,
            },
        ];
        let frame = encode_input_frame(&fields, &arguments, 1_024).expect("encode");
        assert_eq!(validate_frame(&frame, 1_024), Ok(()));
        let mut corrupt = frame;
        corrupt[ABI_HEADER_LEN + 8] ^= 1;
        assert_eq!(
            validate_frame(&corrupt, 1_024),
            Err(FunctionError::InvalidInput)
        );
    }
}
