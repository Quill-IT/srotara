use std::collections::BTreeSet;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};
use thiserror::Error;
use uuid::Uuid;

/// Maximum schema field count in Storage Format V1.
pub const MAX_FIELDS: usize = 256;

/// Logical scalar or array-element type.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[repr(u8)]
pub enum ValueType {
    /// UTF-8 bytes.
    String = 1,
    /// Signed 64-bit integer.
    Int64 = 2,
    /// IEEE-754 binary64.
    Float64 = 3,
    /// Fixed precision/scale decimal.
    Decimal = 4,
    /// Signed days from 1970-01-01.
    Date = 5,
    /// Signed UTC microseconds from Unix epoch.
    Timestamp = 6,
    /// Boolean.
    Boolean = 7,
    /// Arbitrary byte string.
    Bytes = 8,
}

impl TryFrom<u8> for ValueType {
    type Error = SchemaError;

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
            _ => Err(SchemaError::InvalidEncoding("unknown value type")),
        }
    }
}

/// Scalar or one-dimensional array cardinality.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[repr(u8)]
pub enum Cardinality {
    /// One scalar or null.
    #[default]
    Scalar = 1,
    /// Ordered scalar elements; duplicates are preserved.
    Array = 2,
}

impl TryFrom<u8> for Cardinality {
    type Error = SchemaError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Scalar),
            2 => Ok(Self::Array),
            _ => Err(SchemaError::InvalidEncoding("unknown cardinality")),
        }
    }
}

/// Secondary index comparison family.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[repr(u8)]
pub enum IndexType {
    /// Exact UTF-8 string.
    String = 1,
    /// Numeric comparison for integer, float, or decimal.
    Numeric = 2,
    /// Calendar-date comparison.
    Date = 3,
    /// Instant comparison.
    Timestamp = 4,
}

impl TryFrom<u8> for IndexType {
    type Error = SchemaError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::String),
            2 => Ok(Self::Numeric),
            3 => Ok(Self::Date),
            4 => Ok(Self::Timestamp),
            _ => Err(SchemaError::InvalidEncoding("unknown index type")),
        }
    }
}

/// Secondary index descriptor.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexDefinition {
    /// Comparison/index representation.
    #[serde(rename = "type")]
    pub index_type: IndexType,
}

/// Per-document expiration override policy.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[repr(u8)]
pub enum DocumentOverride {
    /// Document-level expiration is rejected.
    #[default]
    Deny = 1,
    /// A document may only expire sooner than the default.
    ShortenOnly = 2,
    /// A document may choose any expiration up to the configured maximum.
    Any = 3,
}

impl TryFrom<u8> for DocumentOverride {
    type Error = SchemaError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Deny),
            2 => Ok(Self::ShortenOnly),
            3 => Ok(Self::Any),
            _ => Err(SchemaError::InvalidEncoding(
                "unknown document override policy",
            )),
        }
    }
}

/// Versioned collection expiration policy. Existing document expirations are never rewritten.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ExpirationPolicy {
    /// Default TTL in seconds; absent means no default expiration.
    #[serde(
        default,
        alias = "default_ttl",
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    pub default_ttl_seconds: Option<u64>,
    /// Maximum permitted effective TTL in seconds.
    #[serde(
        default,
        alias = "max_ttl",
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    pub max_ttl_seconds: Option<u64>,
    /// Whether document requests may override collection expiration.
    #[serde(default)]
    pub document_override: DocumentOverride,
}

impl ExpirationPolicy {
    /// Validates policy relationships and bounded duration encoding.
    pub fn validate(&self) -> Result<(), SchemaError> {
        if self.default_ttl_seconds == Some(0) || self.max_ttl_seconds == Some(0) {
            return Err(SchemaError::InvalidExpiration(
                "TTL durations must be positive",
            ));
        }
        if let (Some(default), Some(maximum)) = (self.default_ttl_seconds, self.max_ttl_seconds)
            && default > maximum
        {
            return Err(SchemaError::InvalidExpiration(
                "default TTL exceeds maximum TTL",
            ));
        }
        if self.document_override == DocumentOverride::Any && self.max_ttl_seconds.is_none() {
            return Err(SchemaError::InvalidExpiration("ANY requires a maximum TTL"));
        }
        Ok(())
    }
}

/// User-facing field definition accepted by YAML and gRPC.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FieldDefinition {
    /// Stable logical field name.
    pub name: String,
    /// Scalar or array-element type.
    pub value_type: ValueType,
    /// Scalar or array.
    #[serde(default)]
    pub cardinality: Cardinality,
    /// Whether this is the one primary-key field.
    #[serde(default)]
    pub key: bool,
    /// Secondary index definition; the key never carries one.
    #[serde(default)]
    pub index: Option<IndexDefinition>,
    /// Explicit nullability. Defaults to false for the key and true otherwise.
    #[serde(default)]
    pub nullable: Option<bool>,
    /// Decimal precision, required only for DECIMAL.
    #[serde(default)]
    pub precision: Option<u16>,
    /// Decimal scale, required only for DECIMAL.
    #[serde(default)]
    pub scale: Option<u16>,
}

/// User-facing collection definition accepted by YAML and gRPC.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CollectionDefinition {
    /// Unique collection name.
    pub name: String,
    /// Initial schema version; Phase 1 accepts exactly one.
    #[serde(default = "initial_schema_version")]
    pub schema_version: u32,
    /// Collection expiration policy.
    #[serde(default)]
    pub expiration: ExpirationPolicy,
    /// Complete field schema.
    pub fields: Vec<FieldDefinition>,
}

/// Canonical normalized field with stable field ID.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NormalizedField {
    /// Stable field ID assigned by binary UTF-8 name order.
    pub field_id: u16,
    /// Logical name.
    pub name: String,
    /// Logical scalar or element type.
    pub value_type: ValueType,
    /// Scalar or array.
    pub cardinality: Cardinality,
    /// Primary key marker.
    pub key: bool,
    /// Secondary index family.
    pub index: Option<IndexType>,
    /// Effective nullability.
    pub nullable: bool,
    /// Decimal precision.
    pub precision: Option<u16>,
    /// Decimal scale.
    pub scale: Option<u16>,
}

/// Deterministically ordered and fingerprinted schema.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NormalizedSchema {
    /// Schema version.
    pub version: u32,
    /// Fields sorted by binary UTF-8 name and assigned stable IDs.
    pub fields: Vec<NormalizedField>,
    /// SHA-256 of the canonical schema encoding.
    pub fingerprint: [u8; 32],
}

/// Persisted collection descriptor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CollectionDescriptor {
    /// Stable engine-generated identity.
    pub collection_id: Uuid,
    /// User-facing unique name.
    pub name: String,
    /// Canonical schema.
    pub schema: NormalizedSchema,
    /// Monotonic expiration/configuration version.
    pub config_version: u64,
    /// Active expiration policy.
    pub expiration: ExpirationPolicy,
    /// Active per-collection manifest generation.
    pub manifest_generation: u64,
    /// SHA-256 of the active manifest file.
    pub manifest_digest: [u8; 32],
    /// Create request idempotency key retained across restart.
    pub create_idempotency_key: String,
}

/// Collection/schema validation failure.
#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum SchemaError {
    /// Collection name is invalid or reserved.
    #[error("invalid collection name")]
    InvalidCollectionName,
    /// Field name is invalid, reserved, or duplicated.
    #[error("invalid or duplicate field name: {0}")]
    InvalidFieldName(String),
    /// Schema contains no field or exceeds the configured V1 bound.
    #[error("schema field count must be between 1 and {MAX_FIELDS}")]
    InvalidFieldCount,
    /// Schema does not have exactly one primary key.
    #[error("schema must contain exactly one primary key")]
    PrimaryKeyCount,
    /// Key type/cardinality/nullability/index combination is invalid.
    #[error("invalid primary key definition")]
    InvalidPrimaryKey,
    /// Secondary index family does not match the field type.
    #[error("index type is incompatible with field {0}")]
    InvalidIndex(String),
    /// Decimal precision/scale declaration is invalid.
    #[error("decimal precision or scale is invalid for field {0}")]
    InvalidDecimal(String),
    /// Phase 1 only accepts initial schema version one.
    #[error("unsupported schema version {0}")]
    UnsupportedSchemaVersion(u32),
    /// Expiration policy is inconsistent.
    #[error("invalid expiration policy: {0}")]
    InvalidExpiration(&'static str),
    /// Canonical bytes could not be decoded safely.
    #[error("invalid canonical schema encoding: {0}")]
    InvalidEncoding(&'static str),
}

impl CollectionDefinition {
    /// Validates and normalizes a collection definition.
    pub fn normalize(&self) -> Result<NormalizedSchema, SchemaError> {
        validate_collection_name(&self.name)?;
        self.expiration.validate()?;
        if self.schema_version != 1 {
            return Err(SchemaError::UnsupportedSchemaVersion(self.schema_version));
        }
        if self.fields.is_empty() || self.fields.len() > MAX_FIELDS {
            return Err(SchemaError::InvalidFieldCount);
        }

        let mut names = BTreeSet::new();
        let mut key_count = 0_usize;
        let mut fields = Vec::with_capacity(self.fields.len());
        for field in &self.fields {
            validate_field_name(&field.name)?;
            let folded = field.name.to_ascii_lowercase();
            if !names.insert(folded) {
                return Err(SchemaError::InvalidFieldName(field.name.clone()));
            }
            if field.key {
                key_count += 1;
                if !matches!(
                    field.value_type,
                    ValueType::String | ValueType::Int64 | ValueType::Bytes
                ) || field.cardinality != Cardinality::Scalar
                    || field.nullable == Some(true)
                    || field.index.is_some()
                {
                    return Err(SchemaError::InvalidPrimaryKey);
                }
            }
            validate_decimal(field)?;
            if let Some(index) = field.index
                && !compatible_index(field.value_type, index.index_type)
            {
                return Err(SchemaError::InvalidIndex(field.name.clone()));
            }
            fields.push(NormalizedField {
                field_id: 0,
                name: field.name.clone(),
                value_type: field.value_type,
                cardinality: field.cardinality,
                key: field.key,
                index: field.index.map(|definition| definition.index_type),
                nullable: field.nullable.unwrap_or(!field.key),
                precision: field.precision,
                scale: field.scale,
            });
        }
        if key_count != 1 {
            return Err(SchemaError::PrimaryKeyCount);
        }

        fields.sort_unstable_by(|left, right| left.name.as_bytes().cmp(right.name.as_bytes()));
        for (field_id, field) in fields.iter_mut().enumerate() {
            field.field_id = u16::try_from(field_id)
                .map_err(|_| SchemaError::InvalidEncoding("field id overflow"))?;
        }
        let canonical = encode_schema(self.schema_version, &fields)?;
        Ok(NormalizedSchema {
            version: self.schema_version,
            fields,
            fingerprint: Sha256::digest(canonical).into(),
        })
    }
}

/// Validates a collection name without touching the filesystem.
pub fn validate_collection_name(name: &str) -> Result<(), SchemaError> {
    if name.is_empty()
        || name.len() > 128
        || !name.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        || name.to_ascii_lowercase().starts_with("_srotara_")
    {
        return Err(SchemaError::InvalidCollectionName);
    }
    Ok(())
}

pub(crate) fn encode_schema(
    version: u32,
    fields: &[NormalizedField],
) -> Result<Vec<u8>, SchemaError> {
    let mut bytes = Vec::with_capacity(16 + fields.len() * 24);
    bytes.extend_from_slice(b"SRTRSCH1");
    bytes.extend_from_slice(&version.to_le_bytes());
    bytes.extend_from_slice(
        &u32::try_from(fields.len())
            .map_err(|_| SchemaError::InvalidEncoding("field count overflow"))?
            .to_le_bytes(),
    );
    for field in fields {
        let name_length = u16::try_from(field.name.len())
            .map_err(|_| SchemaError::InvalidEncoding("field name overflow"))?;
        bytes.extend_from_slice(&field.field_id.to_le_bytes());
        bytes.extend_from_slice(&name_length.to_le_bytes());
        bytes.extend_from_slice(field.name.as_bytes());
        bytes.push(field.value_type as u8);
        bytes.push(field.cardinality as u8);
        bytes.push(u8::from(field.key) | (u8::from(field.nullable) << 1));
        bytes.push(field.index.map_or(0, |value| value as u8));
        bytes.extend_from_slice(&field.precision.unwrap_or(0).to_le_bytes());
        bytes.extend_from_slice(&field.scale.unwrap_or(0).to_le_bytes());
    }
    Ok(bytes)
}

fn validate_field_name(name: &str) -> Result<(), SchemaError> {
    if name.is_empty()
        || name.len() > 128
        || !name.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        || name.to_ascii_lowercase().starts_with("_srotara_")
    {
        return Err(SchemaError::InvalidFieldName(name.to_owned()));
    }
    Ok(())
}

fn validate_decimal(field: &FieldDefinition) -> Result<(), SchemaError> {
    if field.value_type == ValueType::Decimal {
        let (Some(precision), Some(scale)) = (field.precision, field.scale) else {
            return Err(SchemaError::InvalidDecimal(field.name.clone()));
        };
        if precision == 0 || precision > 38 || scale > precision {
            return Err(SchemaError::InvalidDecimal(field.name.clone()));
        }
    } else if field.precision.is_some() || field.scale.is_some() {
        return Err(SchemaError::InvalidDecimal(field.name.clone()));
    }
    Ok(())
}

fn compatible_index(value: ValueType, index: IndexType) -> bool {
    matches!(
        (value, index),
        (ValueType::String, IndexType::String)
            | (
                ValueType::Int64 | ValueType::Float64 | ValueType::Decimal,
                IndexType::Numeric
            )
            | (ValueType::Date, IndexType::Date)
            | (ValueType::Timestamp, IndexType::Timestamp)
    )
}

fn initial_schema_version() -> u32 {
    1
}

fn deserialize_duration<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum DurationInput {
        Number(u64),
        Text(String),
    }

    let value = Option::<DurationInput>::deserialize(deserializer)?;
    value
        .map(|input| match input {
            DurationInput::Number(seconds) => Ok(seconds),
            DurationInput::Text(text) => parse_duration(&text).ok_or_else(|| {
                serde::de::Error::custom("duration must be an integer seconds value or Ns/Nm/Nh/Nd")
            }),
        })
        .transpose()
}

fn serialize_duration<S>(value: &Option<u64>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    value.serialize(serializer)
}

fn parse_duration(value: &str) -> Option<u64> {
    let (number, multiplier) = if let Some(number) = value.strip_suffix('s') {
        (number, 1)
    } else if let Some(number) = value.strip_suffix('m') {
        (number, 60)
    } else if let Some(number) = value.strip_suffix('h') {
        (number, 60 * 60)
    } else if let Some(number) = value.strip_suffix('d') {
        (number, 24 * 60 * 60)
    } else {
        (value, 1)
    };
    number.parse::<u64>().ok()?.checked_mul(multiplier)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_definition() -> CollectionDefinition {
        CollectionDefinition {
            name: "Products".to_owned(),
            schema_version: 1,
            expiration: ExpirationPolicy::default(),
            fields: vec![
                FieldDefinition {
                    name: "tags".to_owned(),
                    value_type: ValueType::String,
                    cardinality: Cardinality::Array,
                    key: false,
                    index: Some(IndexDefinition {
                        index_type: IndexType::String,
                    }),
                    nullable: None,
                    precision: None,
                    scale: None,
                },
                FieldDefinition {
                    name: "id".to_owned(),
                    value_type: ValueType::String,
                    cardinality: Cardinality::Scalar,
                    key: true,
                    index: None,
                    nullable: None,
                    precision: None,
                    scale: None,
                },
            ],
        }
    }

    #[test]
    fn normalization_is_order_independent_and_defaults_are_stable() {
        let first = valid_definition();
        let mut second = first.clone();
        second.fields.reverse();
        let left = first.normalize().expect("normalize");
        let right = second.normalize().expect("normalize");
        assert_eq!(left, right);
        assert_eq!(left.fields[0].name, "id");
        assert!(!left.fields[0].nullable);
        assert!(left.fields[1].nullable);
    }

    #[test]
    fn yaml_duration_and_array_schema_validate() {
        let yaml = r#"
name: products
schema_version: 1
expiration:
  default_ttl: 24h
  max_ttl: 7d
  document_override: SHORTEN_ONLY
fields:
  - name: id
    value_type: STRING
    key: true
  - name: prices
    value_type: DECIMAL
    cardinality: ARRAY
    precision: 18
    scale: 2
    index:
      type: NUMERIC
"#;
        let definition: CollectionDefinition = serde_yaml::from_str(yaml).expect("strict YAML");
        assert_eq!(
            definition.expiration.default_ttl_seconds,
            Some(24 * 60 * 60)
        );
        definition.normalize().expect("valid schema");
    }

    #[test]
    fn rejects_invalid_primary_and_nested_schema_shapes() {
        let mut zero_key = valid_definition();
        zero_key.fields[1].key = false;
        assert_eq!(
            zero_key.normalize().expect_err("zero key rejected"),
            SchemaError::PrimaryKeyCount
        );

        let mut array_key = valid_definition();
        array_key.fields[1].cardinality = Cardinality::Array;
        assert_eq!(
            array_key.normalize().expect_err("array key rejected"),
            SchemaError::InvalidPrimaryKey
        );
    }
}
