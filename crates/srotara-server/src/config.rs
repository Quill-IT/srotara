use std::collections::BTreeSet;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use srotara_catalog::{CollectionDefinition, SchemaError};
use thiserror::Error;

/// Only configuration schema version accepted by Phase 0.
pub const CONFIG_VERSION: u32 = 1;

/// Server security and operational profile.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    /// Local development profile. Plaintext is restricted to loopback.
    Development,
    /// Fail-closed profile. TLS is mandatory.
    Production,
}

/// Complete, versioned server configuration.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    /// Configuration schema version.
    pub config_version: u32,
    /// Security profile.
    pub mode: Mode,
    /// Stable node identity; never derived from a local path or address.
    pub node_id: String,
    /// Directory exclusively owned by this server process.
    pub data_dir: PathBuf,
    /// gRPC transport configuration.
    pub grpc: GrpcConfig,
    /// Mmap-native mutable storage configuration.
    #[serde(default)]
    pub storage: StorageConfig,
    /// Correlated query-batch scheduler bounds.
    #[serde(default)]
    pub query: QueryConfig,
    /// Grace period for application-level shutdown work.
    pub shutdown_grace_ms: u64,
    /// Structured log configuration.
    pub log: LogConfig,
    /// Optional discovery file used by process supervisors and the integration harness.
    #[serde(default)]
    pub ready_file: Option<PathBuf>,
    /// Collection definitions reconciled before readiness.
    #[serde(default)]
    pub collections: Vec<CollectionDefinition>,
}

/// Bounded mutable storage sizes.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StorageConfig {
    /// Preallocated mapped recovery-log bytes per active written collection.
    #[serde(default = "default_mutable_bytes")]
    pub recovery_log_bytes: usize,
    /// Preallocated mapped primary-delta bytes per active written collection.
    #[serde(default = "default_mutable_bytes")]
    pub primary_delta_bytes: usize,
    /// Background flush interval.
    #[serde(default = "default_flush_interval_ms")]
    pub flush_interval_ms: u64,
    /// Immutable generation count that triggers policy compaction.
    #[serde(default = "default_compaction_generation_trigger")]
    pub compaction_generation_trigger: usize,
    /// Maximum active immutable bytes admitted by one compaction.
    #[serde(default = "default_compaction_max_input_bytes")]
    pub compaction_max_input_bytes: u64,
    /// Combined heap admission for immutable secondary builders.
    #[serde(default = "default_compaction_memory_budget_bytes")]
    pub compaction_memory_budget_bytes: usize,
    /// Approximate sequential maintenance bandwidth; zero is unlimited.
    #[serde(default)]
    pub compaction_io_bytes_per_second: u64,
    /// Documents processed between cooperative scheduler yields.
    #[serde(default = "default_compaction_cpu_yield_documents")]
    pub compaction_cpu_yield_documents: usize,
    /// Free bytes kept ahead of writes and maintenance.
    #[serde(default = "default_minimum_free_disk_bytes")]
    pub minimum_free_disk_bytes: u64,
    /// Additional reserve protected from ordinary writes.
    #[serde(default = "default_emergency_reserve_bytes")]
    pub emergency_reserve_bytes: u64,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            recovery_log_bytes: default_mutable_bytes(),
            primary_delta_bytes: default_mutable_bytes(),
            flush_interval_ms: default_flush_interval_ms(),
            compaction_generation_trigger: default_compaction_generation_trigger(),
            compaction_max_input_bytes: default_compaction_max_input_bytes(),
            compaction_memory_budget_bytes: default_compaction_memory_budget_bytes(),
            compaction_io_bytes_per_second: 0,
            compaction_cpu_yield_documents: default_compaction_cpu_yield_documents(),
            minimum_free_disk_bytes: default_minimum_free_disk_bytes(),
            emergency_reserve_bytes: default_emergency_reserve_bytes(),
        }
    }
}

/// Bounded query-batch scheduler configuration.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct QueryConfig {
    /// Maximum items admitted by one batch.
    #[serde(default = "default_max_batch_queries")]
    pub max_batch_queries: usize,
    /// Maximum concurrent items within one batch.
    #[serde(default = "default_max_batch_parallelism")]
    pub max_batch_parallelism: usize,
    /// Maximum concurrent batch items across the process.
    #[serde(default = "default_global_batch_parallelism")]
    pub global_batch_parallelism: usize,
    /// Documents emitted in one correlated response chunk.
    #[serde(default = "default_response_chunk_documents")]
    pub response_chunk_documents: usize,
    /// Bounded transport handoff channel capacity.
    #[serde(default = "default_response_channel_capacity")]
    pub response_channel_capacity: usize,
    /// Per-item timeout when the item omits one.
    #[serde(default = "default_batch_item_timeout_ms")]
    pub default_item_timeout_ms: u64,
}

impl Default for QueryConfig {
    fn default() -> Self {
        Self {
            max_batch_queries: default_max_batch_queries(),
            max_batch_parallelism: default_max_batch_parallelism(),
            global_batch_parallelism: default_global_batch_parallelism(),
            response_chunk_documents: default_response_chunk_documents(),
            response_channel_capacity: default_response_channel_capacity(),
            default_item_timeout_ms: default_batch_item_timeout_ms(),
        }
    }
}

/// gRPC listener and admission configuration.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GrpcConfig {
    /// Socket address. Port zero requests an OS-assigned port.
    pub listen: String,
    /// Maximum decoded Protobuf message size.
    pub max_decoding_message_bytes: usize,
    /// Maximum encoded Protobuf message size.
    pub max_encoding_message_bytes: usize,
    /// Per-connection concurrent request ceiling.
    pub max_concurrent_requests: usize,
    /// Server-side request timeout.
    pub request_timeout_ms: u64,
    /// TLS configuration placeholder.
    pub tls: TlsConfig,
}

/// TLS configuration placeholder for the production-security phase.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    /// Whether TLS should be used.
    pub enabled: bool,
}

/// Structured log settings.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LogConfig {
    /// `tracing_subscriber` filter expression.
    pub filter: String,
    /// Emits newline-delimited JSON when true.
    pub json: bool,
}

/// A validated configuration with parsed, bounded values.
#[derive(Clone, Debug)]
pub struct ValidatedConfig {
    /// Original configuration.
    pub source: ServerConfig,
    /// Parsed gRPC listen address.
    pub listen: SocketAddr,
}

/// Configuration loading or validation failure.
#[derive(Debug, Error)]
pub enum ConfigError {
    /// The file could not be read.
    #[error("unable to read configuration file: {0}")]
    Read(#[from] std::io::Error),
    /// YAML did not match the strict schema.
    #[error("invalid YAML configuration: {0}")]
    Yaml(#[from] serde_yaml::Error),
    /// The schema version is unsupported.
    #[error("unsupported config_version {actual}; expected {expected}")]
    UnsupportedVersion {
        /// Supplied version.
        actual: u32,
        /// Supported version.
        expected: u32,
    },
    /// The configured socket address is invalid.
    #[error("invalid gRPC listen address: {0}")]
    InvalidListen(String),
    /// Plaintext was requested outside loopback.
    #[error("plaintext gRPC is permitted only on loopback addresses")]
    RemotePlaintext,
    /// Production mode requires TLS.
    #[error("production mode requires TLS")]
    ProductionRequiresTls,
    /// TLS is not implemented in Phase 0.
    #[error("TLS configuration is reserved for the production-security phase")]
    TlsUnavailable,
    /// A bounded numeric setting is invalid.
    #[error("{field} must be between {minimum} and {maximum}, got {actual}")]
    OutOfRange {
        /// Field name.
        field: &'static str,
        /// Minimum accepted value.
        minimum: u64,
        /// Maximum accepted value.
        maximum: u64,
        /// Supplied value.
        actual: u64,
    },
    /// Node identity is unsafe or empty.
    #[error("node_id must be 1-128 ASCII letters, digits, '.', '_' or '-'")]
    InvalidNodeId,
    /// The data path points to a non-directory entry.
    #[error("data_dir exists but is not a directory")]
    DataPathNotDirectory,
    /// A bootstrap collection or schema is invalid.
    #[error("invalid bootstrap collection: {0}")]
    Collection(#[from] SchemaError),
    /// Bootstrap collection names collide under the Phase 1 case rule.
    #[error("bootstrap collection names must be unique ignoring ASCII case")]
    DuplicateCollection,
}

impl ServerConfig {
    /// Loads strict YAML from a file and validates all security and resource constraints.
    pub fn load(path: &Path) -> Result<ValidatedConfig, ConfigError> {
        let contents = fs::read_to_string(path)?;
        let config: Self = serde_yaml::from_str(&contents)?;
        config.validate()
    }

    /// Validates a programmatically assembled configuration.
    pub fn validate(self) -> Result<ValidatedConfig, ConfigError> {
        if self.config_version != CONFIG_VERSION {
            return Err(ConfigError::UnsupportedVersion {
                actual: self.config_version,
                expected: CONFIG_VERSION,
            });
        }

        let listen = self
            .grpc
            .listen
            .parse::<SocketAddr>()
            .map_err(|error| ConfigError::InvalidListen(error.to_string()))?;

        if !self.grpc.tls.enabled && !listen.ip().is_loopback() {
            return Err(ConfigError::RemotePlaintext);
        }
        if self.mode == Mode::Production && !self.grpc.tls.enabled {
            return Err(ConfigError::ProductionRequiresTls);
        }
        if self.grpc.tls.enabled {
            return Err(ConfigError::TlsUnavailable);
        }

        validate_range(
            "grpc.max_decoding_message_bytes",
            self.grpc.max_decoding_message_bytes as u64,
            1024,
            64 * 1024 * 1024,
        )?;
        validate_range(
            "grpc.max_encoding_message_bytes",
            self.grpc.max_encoding_message_bytes as u64,
            1024,
            64 * 1024 * 1024,
        )?;
        validate_range(
            "grpc.max_concurrent_requests",
            self.grpc.max_concurrent_requests as u64,
            1,
            65_535,
        )?;
        validate_range(
            "grpc.request_timeout_ms",
            self.grpc.request_timeout_ms,
            1,
            300_000,
        )?;
        validate_range(
            "storage.recovery_log_bytes",
            self.storage.recovery_log_bytes as u64,
            64 * 1024,
            4 * 1024 * 1024 * 1024,
        )?;
        validate_range(
            "storage.primary_delta_bytes",
            self.storage.primary_delta_bytes as u64,
            64 * 1024,
            4 * 1024 * 1024 * 1024,
        )?;
        validate_range(
            "storage.flush_interval_ms",
            self.storage.flush_interval_ms,
            1,
            60_000,
        )?;
        validate_range(
            "storage.compaction_generation_trigger",
            self.storage.compaction_generation_trigger as u64,
            2,
            64,
        )?;
        validate_range(
            "storage.compaction_max_input_bytes",
            self.storage.compaction_max_input_bytes,
            64 * 1024,
            16 * 1024 * 1024 * 1024,
        )?;
        validate_range(
            "storage.compaction_memory_budget_bytes",
            self.storage.compaction_memory_budget_bytes as u64,
            64 * 1024,
            4 * 1024 * 1024 * 1024,
        )?;
        validate_range(
            "storage.compaction_io_bytes_per_second",
            self.storage.compaction_io_bytes_per_second,
            0,
            16 * 1024 * 1024 * 1024,
        )?;
        validate_range(
            "storage.compaction_cpu_yield_documents",
            self.storage.compaction_cpu_yield_documents as u64,
            1,
            10_000_000,
        )?;
        validate_range(
            "storage.minimum_free_disk_bytes",
            self.storage.minimum_free_disk_bytes,
            0,
            1024 * 1024 * 1024 * 1024,
        )?;
        validate_range(
            "storage.emergency_reserve_bytes",
            self.storage.emergency_reserve_bytes,
            0,
            1024 * 1024 * 1024 * 1024,
        )?;
        if self.storage.emergency_reserve_bytes > self.storage.minimum_free_disk_bytes {
            return Err(ConfigError::OutOfRange {
                field: "storage.emergency_reserve_bytes",
                minimum: 0,
                maximum: self.storage.minimum_free_disk_bytes,
                actual: self.storage.emergency_reserve_bytes,
            });
        }
        validate_range(
            "query.max_batch_queries",
            self.query.max_batch_queries as u64,
            1,
            1_024,
        )?;
        validate_range(
            "query.max_batch_parallelism",
            self.query.max_batch_parallelism as u64,
            1,
            256,
        )?;
        validate_range(
            "query.global_batch_parallelism",
            self.query.global_batch_parallelism as u64,
            1,
            1_024,
        )?;
        validate_range(
            "query.response_chunk_documents",
            self.query.response_chunk_documents as u64,
            1,
            10_000,
        )?;
        validate_range(
            "query.response_channel_capacity",
            self.query.response_channel_capacity as u64,
            1,
            1_024,
        )?;
        validate_range(
            "query.default_item_timeout_ms",
            self.query.default_item_timeout_ms,
            1,
            300_000,
        )?;
        if self.query.max_batch_parallelism > self.query.global_batch_parallelism {
            return Err(ConfigError::OutOfRange {
                field: "query.max_batch_parallelism",
                minimum: 1,
                maximum: self.query.global_batch_parallelism as u64,
                actual: self.query.max_batch_parallelism as u64,
            });
        }
        validate_range("shutdown_grace_ms", self.shutdown_grace_ms, 1, 300_000)?;

        if self.node_id.is_empty()
            || self.node_id.len() > 128
            || !self
                .node_id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        {
            return Err(ConfigError::InvalidNodeId);
        }

        if self.data_dir.exists() && !self.data_dir.is_dir() {
            return Err(ConfigError::DataPathNotDirectory);
        }

        let mut collection_names = BTreeSet::new();
        for collection in &self.collections {
            collection.normalize()?;
            if !collection_names.insert(collection.name.to_ascii_lowercase()) {
                return Err(ConfigError::DuplicateCollection);
            }
        }

        Ok(ValidatedConfig {
            source: self,
            listen,
        })
    }
}

fn validate_range(
    field: &'static str,
    actual: u64,
    minimum: u64,
    maximum: u64,
) -> Result<(), ConfigError> {
    if !(minimum..=maximum).contains(&actual) {
        return Err(ConfigError::OutOfRange {
            field,
            minimum,
            maximum,
            actual,
        });
    }
    Ok(())
}

const fn default_mutable_bytes() -> usize {
    256 * 1024 * 1024
}

const fn default_flush_interval_ms() -> u64 {
    50
}

const fn default_compaction_generation_trigger() -> usize {
    8
}

const fn default_compaction_max_input_bytes() -> u64 {
    16 * 1024 * 1024 * 1024
}

const fn default_compaction_memory_budget_bytes() -> usize {
    256 * 1024 * 1024
}

const fn default_compaction_cpu_yield_documents() -> usize {
    4_096
}

const fn default_minimum_free_disk_bytes() -> u64 {
    1024 * 1024 * 1024
}

const fn default_emergency_reserve_bytes() -> u64 {
    256 * 1024 * 1024
}

const fn default_max_batch_queries() -> usize {
    256
}

const fn default_max_batch_parallelism() -> usize {
    16
}

const fn default_global_batch_parallelism() -> usize {
    64
}

const fn default_response_chunk_documents() -> usize {
    256
}

const fn default_response_channel_capacity() -> usize {
    32
}

const fn default_batch_item_timeout_ms() -> u64 {
    30_000
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid() -> ServerConfig {
        ServerConfig {
            config_version: CONFIG_VERSION,
            mode: Mode::Development,
            node_id: "node-1".to_owned(),
            data_dir: PathBuf::from("data"),
            grpc: GrpcConfig {
                listen: "127.0.0.1:0".to_owned(),
                max_decoding_message_bytes: 65_536,
                max_encoding_message_bytes: 4 * 1024 * 1024,
                max_concurrent_requests: 1_024,
                request_timeout_ms: 30_000,
                tls: TlsConfig { enabled: false },
            },
            storage: StorageConfig::default(),
            query: QueryConfig::default(),
            shutdown_grace_ms: 5_000,
            log: LogConfig {
                filter: "info".to_owned(),
                json: true,
            },
            ready_file: None,
            collections: Vec::new(),
        }
    }

    #[test]
    fn accepts_loopback_development_plaintext() {
        let config = valid().validate().expect("valid development configuration");
        assert!(config.listen.ip().is_loopback());
    }

    #[test]
    fn rejects_remote_plaintext() {
        let mut config = valid();
        config.grpc.listen = "0.0.0.0:7777".to_owned();
        assert!(matches!(
            config.validate(),
            Err(ConfigError::RemotePlaintext)
        ));
    }

    #[test]
    fn rejects_production_plaintext() {
        let mut config = valid();
        config.mode = Mode::Production;
        assert!(matches!(
            config.validate(),
            Err(ConfigError::ProductionRequiresTls)
        ));
    }

    #[test]
    fn rejects_unknown_yaml_fields() {
        let yaml = r#"
config_version: 1
mode: development
node_id: node-1
data_dir: data
grpc:
  listen: 127.0.0.1:0
  max_decoding_message_bytes: 65536
  max_encoding_message_bytes: 4194304
  max_concurrent_requests: 1024
  request_timeout_ms: 30000
  tls:
    enabled: false
shutdown_grace_ms: 5000
log:
  filter: info
  json: true
unexpected: true
"#;
        assert!(serde_yaml::from_str::<ServerConfig>(yaml).is_err());
    }
}
