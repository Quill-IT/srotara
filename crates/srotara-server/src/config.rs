use std::collections::BTreeSet;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use srotara_catalog::{CollectionDefinition, SchemaError};
use srotara_cluster::{ClusterError, Topology};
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
    /// Optional bounded RESP3 point-read adapter (development/loopback only).
    #[serde(default)]
    pub resp: Option<RespConfig>,
    /// Physically separate administration listener. Required in production.
    #[serde(default)]
    pub admin_grpc: Option<GrpcConfig>,
    /// Authentication, authorization, and transport exposure policy.
    #[serde(default)]
    pub security: SecurityConfig,
    /// Mmap-native mutable storage configuration.
    #[serde(default)]
    pub storage: StorageConfig,
    /// Correlated query-batch scheduler bounds.
    #[serde(default)]
    pub query: QueryConfig,
    /// Optional static clustered-query topology. Omission preserves the single-server path.
    #[serde(default)]
    pub cluster: Option<ClusterConfig>,
    /// Low-overhead performance attribution controls.
    #[serde(default)]
    pub performance: PerformanceConfig,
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

/// Phase 9 static ownership and distributed-query resource bounds.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterConfig {
    /// Complete, epoch-versioned virtual-partition ownership map.
    pub topology: Topology,
    /// Secret key bytes encoded as 64 lowercase hexadecimal characters for cursor signatures.
    pub cursor_signing_key_sha256: String,
    /// Maximum partition RPCs in flight for one coordinator.
    #[serde(default = "default_cluster_query_parallelism")]
    pub query_parallelism: usize,
    /// Maximum topology-refresh retries for an idempotent query.
    #[serde(default = "default_cluster_query_retries")]
    pub query_retries: usize,
    /// Per-partition query timeout.
    #[serde(default = "default_cluster_partition_timeout_ms")]
    pub partition_timeout_ms: u64,
}

/// Bounded, label-free performance attribution configuration.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PerformanceConfig {
    /// Attribute one out of every N engine/dispatch operations; zero disables sampling.
    #[serde(default = "default_performance_sample_rate")]
    pub sample_rate: u64,
    /// Fixed blocking workers reserved for mmap point reads.
    #[serde(default = "default_point_read_workers")]
    pub point_read_workers: usize,
    /// Process-wide bounded point-read admission queue.
    #[serde(default = "default_point_read_queue_capacity")]
    pub point_read_queue_capacity: usize,
    /// Maximum ready requests drained by one worker turn.
    #[serde(default = "default_point_read_batch_size")]
    pub point_read_batch_size: usize,
    /// Maximum outstanding requests and buffered responses per stream.
    #[serde(default = "default_point_read_stream_capacity")]
    pub point_read_stream_capacity: usize,
}

/// Optional Redis-compatible RESP3 point-read listener.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RespConfig {
    /// Socket address. Plaintext is restricted to loopback.
    pub listen: String,
    /// Maximum simultaneously accepted client connections.
    #[serde(default = "default_resp_max_connections")]
    pub max_connections: usize,
    /// Maximum bytes in one command, including framing.
    #[serde(default = "default_resp_max_command_bytes")]
    pub max_command_bytes: usize,
    /// Maximum commands admitted concurrently per connection.
    #[serde(default = "default_resp_max_pipeline_depth")]
    pub max_pipeline_depth: usize,
}

impl Default for PerformanceConfig {
    fn default() -> Self {
        Self {
            sample_rate: default_performance_sample_rate(),
            point_read_workers: default_point_read_workers(),
            point_read_queue_capacity: default_point_read_queue_capacity(),
            point_read_batch_size: default_point_read_batch_size(),
            point_read_stream_capacity: default_point_read_stream_capacity(),
        }
    }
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
    /// TLS server identity and optional client-certificate policy.
    pub tls: TlsConfig,
}

/// TLS server identity and trust configuration.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    /// Whether TLS should be used.
    pub enabled: bool,
    /// PEM certificate chain presented by the server.
    #[serde(default)]
    pub certificate_path: Option<PathBuf>,
    /// PEM private key matching `certificate_path`.
    #[serde(default)]
    pub private_key_path: Option<PathBuf>,
    /// PEM trust roots for client certificates. Presence enables mTLS.
    #[serde(default)]
    pub client_ca_path: Option<PathBuf>,
}

/// One authenticated identity and its least-privilege role.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PrincipalConfig {
    /// Stable, non-secret identity used in policy and audit events.
    pub id: String,
    /// Tenant identity propagated into request context.
    pub tenant: String,
    /// Role granted to this principal.
    pub role: Role,
    /// Lowercase SHA-256 of a bearer token; the clear token is never configured.
    #[serde(default)]
    pub bearer_token_sha256: Option<String>,
    /// Lowercase SHA-256 of the client certificate DER encoding.
    #[serde(default)]
    pub client_certificate_sha256: Option<String>,
    /// Fixed-window RPC admission limit for this principal.
    #[serde(default = "default_principal_requests_per_second")]
    pub requests_per_second: u32,
}

/// Deny-by-default public API role.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    /// Read documents and execute queries.
    Reader,
    /// Reader permissions plus document mutations.
    Writer,
    /// Full control-plane and data-plane permissions.
    Admin,
}

/// Production security and API exposure policy.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SecurityConfig {
    /// Require an authenticated principal for every non-health RPC.
    #[serde(default)]
    pub authentication_required: bool,
    /// Allow server reflection. Production validation rejects this setting.
    #[serde(default)]
    pub reflection_enabled: bool,
    /// Known bearer-token or mTLS identities.
    #[serde(default)]
    pub principals: Vec<PrincipalConfig>,
    /// Maximum items accepted by one client-streaming document upload.
    #[serde(default = "default_max_bulk_items")]
    pub max_bulk_items: usize,
    /// Maximum encoded input bytes accepted by one document upload stream.
    #[serde(default = "default_max_bulk_bytes")]
    pub max_bulk_bytes: usize,
}

impl Default for SecurityConfig {
    fn default() -> Self {
        Self {
            authentication_required: false,
            reflection_enabled: false,
            principals: Vec::new(),
            max_bulk_items: default_max_bulk_items(),
            max_bulk_bytes: default_max_bulk_bytes(),
        }
    }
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
    /// Parsed administration listen address.
    pub admin_listen: Option<SocketAddr>,
    /// Parsed optional RESP3 listen address.
    pub resp_listen: Option<SocketAddr>,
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
    /// The configured RESP3 address is invalid.
    #[error("invalid RESP3 listen address: {0}")]
    InvalidRespListen(String),
    /// Plaintext was requested outside loopback.
    #[error("plaintext gRPC is permitted only on loopback addresses")]
    RemotePlaintext,
    /// Production mode requires TLS.
    #[error("production mode requires TLS")]
    ProductionRequiresTls,
    /// A TLS identity or trust setting is incomplete.
    #[error("TLS requires certificate_path and private_key_path when enabled")]
    IncompleteTls,
    /// TLS paths were supplied while TLS is disabled.
    #[error("TLS paths require enabled: true")]
    DisabledTlsHasPaths,
    /// Production mode requires a physically separate administration listener.
    #[error("production mode requires a distinct admin_grpc listener")]
    ProductionRequiresAdminListener,
    /// Production mode requires configured authentication identities.
    #[error("production mode requires authentication and at least one admin principal")]
    ProductionRequiresAuthentication,
    /// Reflection is deliberately unavailable in production.
    #[error("gRPC reflection is restricted to development mode")]
    ProductionReflection,
    /// An authentication principal or credential digest is malformed or duplicated.
    #[error("invalid security principal configuration")]
    InvalidPrincipal,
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
    /// Static cluster topology is incomplete, unsafe, or inconsistent with this node.
    #[error("invalid cluster topology: {0}")]
    Cluster(#[from] ClusterError),
    /// Cluster cursor key or local membership is invalid.
    #[error("invalid cluster configuration")]
    InvalidClusterConfiguration,
    /// Production node-to-node endpoints must use TLS.
    #[error("production cluster internode endpoints require https")]
    ProductionClusterRequiresTls,
    /// The initial RESP3 adapter is deliberately restricted to development.
    #[error("RESP3 listener is currently restricted to development mode")]
    ProductionRespUnsupported,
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
        let admin_listen = self
            .admin_grpc
            .as_ref()
            .map(|grpc| {
                grpc.listen
                    .parse::<SocketAddr>()
                    .map_err(|error| ConfigError::InvalidListen(error.to_string()))
            })
            .transpose()?;
        let resp_listen = self
            .resp
            .as_ref()
            .map(|resp| {
                resp.listen
                    .parse::<SocketAddr>()
                    .map_err(|error| ConfigError::InvalidRespListen(error.to_string()))
            })
            .transpose()?;

        if !self.grpc.tls.enabled && !listen.ip().is_loopback() {
            return Err(ConfigError::RemotePlaintext);
        }
        if let (Some(admin), Some(admin_listen)) = (&self.admin_grpc, admin_listen)
            && !admin.tls.enabled
            && !admin_listen.ip().is_loopback()
        {
            return Err(ConfigError::RemotePlaintext);
        }
        if resp_listen.is_some_and(|address| !address.ip().is_loopback()) {
            return Err(ConfigError::RemotePlaintext);
        }
        if self.mode == Mode::Production && self.resp.is_some() {
            return Err(ConfigError::ProductionRespUnsupported);
        }
        if self.mode == Mode::Production && !self.grpc.tls.enabled {
            return Err(ConfigError::ProductionRequiresTls);
        }
        validate_tls(&self.grpc.tls)?;
        if let Some(admin) = &self.admin_grpc {
            validate_tls(&admin.tls)?;
        }
        if self.mode == Mode::Production {
            let Some(admin) = &self.admin_grpc else {
                return Err(ConfigError::ProductionRequiresAdminListener);
            };
            let Some(admin_address) = admin_listen else {
                return Err(ConfigError::ProductionRequiresAdminListener);
            };
            if !admin.tls.enabled || (admin_address == listen && listen.port() != 0) {
                return Err(ConfigError::ProductionRequiresAdminListener);
            }
            if !self.security.authentication_required
                || !self
                    .security
                    .principals
                    .iter()
                    .any(|principal| principal.role == Role::Admin)
            {
                return Err(ConfigError::ProductionRequiresAuthentication);
            }
            if self.security.reflection_enabled {
                return Err(ConfigError::ProductionReflection);
            }
        }

        validate_grpc("grpc", &self.grpc)?;
        if let Some(admin) = &self.admin_grpc {
            validate_grpc("admin_grpc", admin)?;
        }
        validate_security(&self.security)?;
        if let Some(resp) = &self.resp {
            validate_range(
                "resp.max_connections",
                resp.max_connections as u64,
                1,
                65_536,
            )?;
            validate_range(
                "resp.max_command_bytes",
                resp.max_command_bytes as u64,
                64,
                1024 * 1024,
            )?;
            validate_range(
                "resp.max_pipeline_depth",
                resp.max_pipeline_depth as u64,
                1,
                4_096,
            )?;
        }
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
        validate_range(
            "performance.sample_rate",
            self.performance.sample_rate,
            0,
            1_000_000,
        )?;
        validate_range(
            "performance.point_read_workers",
            self.performance.point_read_workers as u64,
            1,
            256,
        )?;
        validate_range(
            "performance.point_read_queue_capacity",
            self.performance.point_read_queue_capacity as u64,
            1,
            65_536,
        )?;
        validate_range(
            "performance.point_read_batch_size",
            self.performance.point_read_batch_size as u64,
            1,
            1_024,
        )?;
        validate_range(
            "performance.point_read_stream_capacity",
            self.performance.point_read_stream_capacity as u64,
            1,
            4_096,
        )?;
        if self.query.max_batch_parallelism > self.query.global_batch_parallelism {
            return Err(ConfigError::OutOfRange {
                field: "query.max_batch_parallelism",
                minimum: 1,
                maximum: self.query.global_batch_parallelism as u64,
                actual: self.query.max_batch_parallelism as u64,
            });
        }
        if let Some(cluster) = &self.cluster {
            cluster.topology.validate()?;
            if !cluster
                .topology
                .nodes
                .iter()
                .any(|node| node.id == self.node_id)
                || cluster
                    .topology
                    .partitions_for_node(&self.node_id)
                    .is_empty()
                || cluster.cursor_signing_key_sha256.len() != 64
                || !cluster
                    .cursor_signing_key_sha256
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
            {
                return Err(ConfigError::InvalidClusterConfiguration);
            }
            validate_range(
                "cluster.query_parallelism",
                cluster.query_parallelism as u64,
                1,
                1_024,
            )?;
            validate_range("cluster.query_retries", cluster.query_retries as u64, 0, 8)?;
            validate_range(
                "cluster.partition_timeout_ms",
                cluster.partition_timeout_ms,
                1,
                300_000,
            )?;
            if self.mode == Mode::Production
                && cluster
                    .topology
                    .nodes
                    .iter()
                    .any(|node| !node.internode_endpoint.starts_with("https://"))
            {
                return Err(ConfigError::ProductionClusterRequiresTls);
            }
            if self.mode == Mode::Production
                && (self.grpc.tls.client_ca_path.is_none()
                    || !self.security.principals.iter().any(|principal| {
                        principal.role == Role::Admin
                            && principal.client_certificate_sha256.is_some()
                    }))
            {
                return Err(ConfigError::ProductionClusterRequiresTls);
            }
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
            admin_listen,
            resp_listen,
        })
    }
}

fn validate_tls(tls: &TlsConfig) -> Result<(), ConfigError> {
    if tls.enabled {
        if tls.certificate_path.is_none() || tls.private_key_path.is_none() {
            return Err(ConfigError::IncompleteTls);
        }
    } else if tls.certificate_path.is_some()
        || tls.private_key_path.is_some()
        || tls.client_ca_path.is_some()
    {
        return Err(ConfigError::DisabledTlsHasPaths);
    }
    Ok(())
}

fn validate_grpc(prefix: &'static str, grpc: &GrpcConfig) -> Result<(), ConfigError> {
    let fields = match prefix {
        "grpc" => (
            "grpc.max_decoding_message_bytes",
            "grpc.max_encoding_message_bytes",
            "grpc.max_concurrent_requests",
            "grpc.request_timeout_ms",
        ),
        _ => (
            "admin_grpc.max_decoding_message_bytes",
            "admin_grpc.max_encoding_message_bytes",
            "admin_grpc.max_concurrent_requests",
            "admin_grpc.request_timeout_ms",
        ),
    };
    validate_range(
        fields.0,
        grpc.max_decoding_message_bytes as u64,
        1024,
        64 * 1024 * 1024,
    )?;
    validate_range(
        fields.1,
        grpc.max_encoding_message_bytes as u64,
        1024,
        64 * 1024 * 1024,
    )?;
    validate_range(fields.2, grpc.max_concurrent_requests as u64, 1, 65_535)?;
    validate_range(fields.3, grpc.request_timeout_ms, 1, 300_000)
}

fn validate_security(security: &SecurityConfig) -> Result<(), ConfigError> {
    validate_range(
        "security.max_bulk_items",
        security.max_bulk_items as u64,
        1,
        1_000_000,
    )?;
    validate_range(
        "security.max_bulk_bytes",
        security.max_bulk_bytes as u64,
        1_024,
        4 * 1024 * 1024 * 1024,
    )?;
    let mut ids = BTreeSet::new();
    let mut credentials = BTreeSet::new();
    for principal in &security.principals {
        let valid_identity = !principal.id.is_empty()
            && principal.id.len() <= 128
            && !principal.tenant.is_empty()
            && principal.tenant.len() <= 128
            && principal
                .id
                .bytes()
                .chain(principal.tenant.bytes())
                .all(|byte| {
                    byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b':')
                });
        let digests = [
            principal.bearer_token_sha256.as_deref(),
            principal.client_certificate_sha256.as_deref(),
        ];
        if !valid_identity
            || !ids.insert(principal.id.clone())
            || principal.requests_per_second == 0
            || digests.iter().all(Option::is_none)
        {
            return Err(ConfigError::InvalidPrincipal);
        }
        for digest in digests.into_iter().flatten() {
            if digest.len() != 64
                || !digest.bytes().all(|byte| byte.is_ascii_hexdigit())
                || !credentials.insert(digest.to_ascii_lowercase())
            {
                return Err(ConfigError::InvalidPrincipal);
            }
        }
    }
    Ok(())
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

const fn default_performance_sample_rate() -> u64 {
    1_024
}

const fn default_point_read_workers() -> usize {
    4
}

const fn default_point_read_queue_capacity() -> usize {
    4_096
}

const fn default_point_read_batch_size() -> usize {
    32
}

const fn default_point_read_stream_capacity() -> usize {
    128
}

const fn default_resp_max_connections() -> usize {
    1_024
}

const fn default_resp_max_command_bytes() -> usize {
    4_096
}

const fn default_resp_max_pipeline_depth() -> usize {
    128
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

const fn default_cluster_query_parallelism() -> usize {
    32
}

const fn default_cluster_query_retries() -> usize {
    1
}

const fn default_cluster_partition_timeout_ms() -> u64 {
    30_000
}

const fn default_principal_requests_per_second() -> u32 {
    10_000
}

const fn default_max_bulk_items() -> usize {
    100_000
}

const fn default_max_bulk_bytes() -> usize {
    256 * 1024 * 1024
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
                tls: TlsConfig {
                    enabled: false,
                    certificate_path: None,
                    private_key_path: None,
                    client_ca_path: None,
                },
            },
            resp: None,
            admin_grpc: None,
            security: SecurityConfig::default(),
            storage: StorageConfig::default(),
            query: QueryConfig::default(),
            cluster: None,
            performance: PerformanceConfig::default(),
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
    fn accepts_bounded_loopback_resp_and_rejects_remote_resp() {
        let mut local = valid();
        local.resp = Some(RespConfig {
            listen: "127.0.0.1:0".to_owned(),
            max_connections: 16,
            max_command_bytes: 1_024,
            max_pipeline_depth: 8,
        });
        assert!(local.validate().expect("local RESP3").resp_listen.is_some());

        let mut remote = valid();
        remote.resp = Some(RespConfig {
            listen: "0.0.0.0:6380".to_owned(),
            max_connections: 16,
            max_command_bytes: 1_024,
            max_pipeline_depth: 8,
        });
        assert!(matches!(
            remote.validate(),
            Err(ConfigError::RemotePlaintext)
        ));
    }

    #[test]
    fn validates_performance_sampling_bound_and_disabled_mode() {
        let mut disabled = valid();
        disabled.performance.sample_rate = 0;
        disabled.validate().expect("disabled sampling is valid");

        let mut excessive = valid();
        excessive.performance.sample_rate = 1_000_001;
        assert!(matches!(
            excessive.validate(),
            Err(ConfigError::OutOfRange {
                field: "performance.sample_rate",
                ..
            })
        ));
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
    fn rejects_resp_adapter_in_production() {
        let mut config = valid();
        config.mode = Mode::Production;
        config.resp = Some(RespConfig {
            listen: "127.0.0.1:6380".to_owned(),
            max_connections: 16,
            max_command_bytes: 1_024,
            max_pipeline_depth: 8,
        });
        assert!(matches!(
            config.validate(),
            Err(ConfigError::ProductionRespUnsupported)
        ));
    }

    #[test]
    fn accepts_fail_closed_production_security() {
        let mut config = valid();
        config.mode = Mode::Production;
        config.grpc.tls = test_tls();
        config.admin_grpc = Some(GrpcConfig {
            listen: "127.0.0.1:1".to_owned(),
            tls: test_tls(),
            ..config.grpc.clone()
        });
        config.security.authentication_required = true;
        config.security.principals.push(PrincipalConfig {
            id: "operations".to_owned(),
            tenant: "platform".to_owned(),
            role: Role::Admin,
            bearer_token_sha256: Some("11".repeat(32)),
            client_certificate_sha256: None,
            requests_per_second: 1_000,
        });
        assert!(config.validate().is_ok());
    }

    #[test]
    fn rejects_production_missing_admin_identity() {
        let mut config = valid();
        config.mode = Mode::Production;
        config.grpc.tls = test_tls();
        config.admin_grpc = Some(GrpcConfig {
            listen: "127.0.0.1:1".to_owned(),
            tls: test_tls(),
            ..config.grpc.clone()
        });
        config.security.authentication_required = true;
        config.security.reflection_enabled = true;
        assert!(matches!(
            config.validate(),
            Err(ConfigError::ProductionRequiresAuthentication)
        ));
    }

    #[test]
    fn rejects_production_reflection() {
        let mut config = valid();
        config.mode = Mode::Production;
        config.grpc.tls = test_tls();
        config.admin_grpc = Some(GrpcConfig {
            listen: "127.0.0.1:1".to_owned(),
            tls: test_tls(),
            ..config.grpc.clone()
        });
        config.security.authentication_required = true;
        config.security.reflection_enabled = true;
        config.security.principals.push(PrincipalConfig {
            id: "operations".to_owned(),
            tenant: "platform".to_owned(),
            role: Role::Admin,
            bearer_token_sha256: Some("11".repeat(32)),
            client_certificate_sha256: None,
            requests_per_second: 1_000,
        });
        assert!(matches!(
            config.validate(),
            Err(ConfigError::ProductionReflection)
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

    fn test_tls() -> TlsConfig {
        TlsConfig {
            enabled: true,
            certificate_path: Some(PathBuf::from("server.pem")),
            private_key_path: Some(PathBuf::from("server.key")),
            client_ca_path: None,
        }
    }
}
