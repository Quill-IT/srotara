//! Shared real-process integration-test harness.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use srotara_api::v1::HealthRequest;
use srotara_api::v1::lifecycle_service_client::LifecycleServiceClient;
use srotara_catalog::CollectionDefinition;
use srotara_cluster::Topology;
use tempfile::TempDir;
use thiserror::Error;
use tokio::process::{Child, Command};
use tonic::transport::Channel;
use uuid::Uuid;

/// Default monotonic startup deadline.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(15);

/// Options for one isolated test server.
#[derive(Clone, Debug)]
pub struct TestServerOptions {
    /// Configuration schema version.
    pub config_version: u32,
    /// Development or production.
    pub mode: String,
    /// Listener, normally loopback port zero.
    pub listen: String,
    /// Optional development RESP3 listener, normally loopback port zero.
    pub resp_listen: Option<String>,
    /// Optional data directory shared deliberately by a lock test.
    pub data_dir: Option<PathBuf>,
    /// Maximum decoded message size.
    pub max_decoding_message_bytes: usize,
    /// Mapped recovery-log bytes for active test collections.
    pub recovery_log_bytes: usize,
    /// Mapped primary-delta bytes for active test collections.
    pub primary_delta_bytes: usize,
    /// Background flush interval used by the child server.
    pub flush_interval_ms: u64,
    /// Immutable generation count that triggers background compaction.
    pub compaction_generation_trigger: usize,
    /// Maximum active immutable bytes admitted by one compaction.
    pub compaction_max_input_bytes: u64,
    /// Combined heap admission for immutable secondary builders.
    pub compaction_memory_budget_bytes: usize,
    /// Approximate sequential maintenance bandwidth; zero is unlimited.
    pub compaction_io_bytes_per_second: u64,
    /// Documents processed between cooperative scheduler yields.
    pub compaction_cpu_yield_documents: usize,
    /// Free bytes kept ahead of writes and maintenance.
    pub minimum_free_disk_bytes: u64,
    /// Additional protected emergency reserve.
    pub emergency_reserve_bytes: u64,
    /// Attribute every N engine and dispatch operations; zero disables sampling.
    pub performance_sample_rate: u64,
    /// Unique logical node identity.
    pub node_id: String,
    /// Bootstrap collections reconciled before readiness.
    pub collections: Vec<CollectionDefinition>,
    /// Explicit child environment, used by crash-injection tests.
    pub environment: BTreeMap<String, String>,
    /// Optional complete static Phase 9 topology.
    pub cluster: Option<TestClusterConfig>,
}

/// Cluster settings serialized into a real child-process configuration.
#[derive(Clone, Debug, Serialize)]
pub struct TestClusterConfig {
    /// Complete ownership snapshot.
    pub topology: Topology,
    /// Test-only cursor signing key.
    pub cursor_signing_key_sha256: String,
    /// Per-coordinator fan-out bound.
    pub query_parallelism: usize,
    /// Transient retry bound.
    pub query_retries: usize,
    /// Per-partition deadline.
    pub partition_timeout_ms: u64,
}

impl Default for TestServerOptions {
    fn default() -> Self {
        Self {
            config_version: 1,
            mode: "development".to_owned(),
            listen: "127.0.0.1:0".to_owned(),
            resp_listen: None,
            data_dir: None,
            max_decoding_message_bytes: 65_536,
            recovery_log_bytes: 4 * 1024 * 1024,
            primary_delta_bytes: 4 * 1024 * 1024,
            flush_interval_ms: 10,
            compaction_generation_trigger: 8,
            compaction_max_input_bytes: 16 * 1024 * 1024 * 1024,
            compaction_memory_budget_bytes: 256 * 1024 * 1024,
            compaction_io_bytes_per_second: 0,
            compaction_cpu_yield_documents: 4_096,
            minimum_free_disk_bytes: 0,
            emergency_reserve_bytes: 0,
            performance_sample_rate: 1_024,
            node_id: format!("test-node-{}", Uuid::new_v4()),
            collections: Vec::new(),
            environment: BTreeMap::new(),
            cluster: None,
        }
    }
}

#[derive(Debug, Serialize)]
struct TestConfig<'a> {
    config_version: u32,
    mode: &'a str,
    node_id: &'a str,
    data_dir: &'a Path,
    grpc: GrpcConfig<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    resp: Option<RespConfig<'a>>,
    storage: StorageConfig,
    performance: PerformanceConfig,
    shutdown_grace_ms: u64,
    log: LogConfig<'a>,
    ready_file: &'a Path,
    collections: &'a [CollectionDefinition],
    #[serde(skip_serializing_if = "Option::is_none")]
    cluster: Option<&'a TestClusterConfig>,
}

#[derive(Debug, Serialize)]
struct GrpcConfig<'a> {
    listen: &'a str,
    max_decoding_message_bytes: usize,
    max_encoding_message_bytes: usize,
    max_concurrent_requests: usize,
    request_timeout_ms: u64,
    tls: TlsConfig,
}

#[derive(Debug, Serialize)]
struct RespConfig<'a> {
    listen: &'a str,
    max_connections: usize,
    max_command_bytes: usize,
    max_pipeline_depth: usize,
}

#[derive(Debug, Serialize)]
struct TlsConfig {
    enabled: bool,
}

#[derive(Debug, Serialize)]
struct StorageConfig {
    recovery_log_bytes: usize,
    primary_delta_bytes: usize,
    flush_interval_ms: u64,
    compaction_generation_trigger: usize,
    compaction_max_input_bytes: u64,
    compaction_memory_budget_bytes: usize,
    compaction_io_bytes_per_second: u64,
    compaction_cpu_yield_documents: usize,
    minimum_free_disk_bytes: u64,
    emergency_reserve_bytes: u64,
}

#[derive(Debug, Serialize)]
struct PerformanceConfig {
    sample_rate: u64,
}

#[derive(Debug, Serialize)]
struct LogConfig<'a> {
    filter: &'a str,
    json: bool,
}

/// Machine-readable state published only after the server marks itself ready.
#[derive(Clone, Debug, Deserialize)]
pub struct ReadyState {
    /// Configuration version.
    pub config_version: u32,
    /// API version.
    pub api_version: u32,
    /// Node identity.
    pub node_id: String,
    /// Actual OS-assigned gRPC address.
    pub grpc_address: String,
    /// Actual OS-assigned RESP3 address when the adapter is enabled.
    pub resp_address: Option<String>,
    /// Server process ID.
    pub process_id: u32,
    /// Source commit.
    pub commit: String,
    /// Rust target.
    pub target: String,
}

/// Test harness failure with artifact location.
#[derive(Debug, Error)]
pub enum TestServerError {
    /// A local file operation failed.
    #[error("test harness file operation failed: {0}")]
    Io(#[from] std::io::Error),
    /// YAML serialization failed.
    #[error("test configuration serialization failed: {0}")]
    Yaml(#[from] serde_yaml::Error),
    /// Ready-state JSON was invalid.
    #[error("invalid ready-state JSON: {0}")]
    Json(#[from] serde_json::Error),
    /// The server exited before becoming ready.
    #[error("server exited before readiness with status {status}; artifacts: {artifacts}")]
    EarlyExit {
        /// Exit status.
        status: std::process::ExitStatus,
        /// Retained diagnostics.
        artifacts: PathBuf,
    },
    /// Startup did not become ready within its deadline.
    #[error("server readiness deadline elapsed; artifacts: {0}")]
    StartupTimeout(PathBuf),
    /// gRPC client connection failed.
    #[error("gRPC connection failed: {0}")]
    Transport(#[from] tonic::transport::Error),
    /// Readiness RPC failed.
    #[error("readiness RPC failed: {0}")]
    Status(#[from] tonic::Status),
    /// Graceful shutdown exceeded its deadline.
    #[error("server shutdown deadline elapsed; artifacts: {0}")]
    ShutdownTimeout(PathBuf),
}

/// An isolated real Srotara server process.
#[derive(Debug)]
pub struct TestServer {
    child: Child,
    temporary: Option<TempDir>,
    artifact_dir: PathBuf,
    data_dir: PathBuf,
    config_path: PathBuf,
    ready_path: PathBuf,
    ready: ReadyState,
}

impl TestServer {
    /// Starts the actual server executable and waits for a successful readiness RPC.
    pub async fn start(options: TestServerOptions) -> Result<Self, TestServerError> {
        let temporary = if let Some(root) = std::env::var_os("SROTARA_TEST_ARTIFACT_ROOT") {
            let root = PathBuf::from(root);
            fs::create_dir_all(&root)?;
            tempfile::Builder::new()
                .prefix("srotara-integration-")
                .tempdir_in(root)?
        } else {
            tempfile::Builder::new()
                .prefix("srotara-integration-")
                .tempdir()?
        };
        let artifact_dir = temporary.path().to_path_buf();
        let data_dir = options
            .data_dir
            .clone()
            .unwrap_or_else(|| artifact_dir.join("data"));
        let config_path = artifact_dir.join("server.yaml");
        let ready_path = artifact_dir.join("ready.json");
        let stdout_path = artifact_dir.join("server.stdout.log");
        let stderr_path = artifact_dir.join("server.stderr.log");

        write_config(&config_path, &ready_path, &data_dir, &options)?;

        let mut command = Command::new(server_binary());
        command
            .arg("--config")
            .arg(&config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::from(File::create(stdout_path)?))
            .stderr(Stdio::from(File::create(stderr_path)?))
            .envs(&options.environment)
            .kill_on_drop(true);
        let child = command.spawn()?;

        let mut server = Self {
            child,
            temporary: Some(temporary),
            artifact_dir,
            data_dir,
            config_path,
            ready_path,
            ready: ReadyState {
                config_version: 0,
                api_version: 0,
                node_id: String::new(),
                grpc_address: String::new(),
                resp_address: None,
                process_id: 0,
                commit: String::new(),
                target: String::new(),
            },
        };

        match server.wait_for_readiness(STARTUP_TIMEOUT).await {
            Ok(ready) => {
                server.ready = ready;
                Ok(server)
            }
            Err(error) => {
                server.retain_artifacts();
                Err(error)
            }
        }
    }

    /// Creates a fresh generated lifecycle client.
    pub async fn lifecycle_client(
        &self,
    ) -> Result<LifecycleServiceClient<Channel>, TestServerError> {
        Ok(LifecycleServiceClient::connect(self.endpoint()).await?)
    }

    /// Fully qualified HTTP endpoint for Tonic clients.
    pub fn endpoint(&self) -> String {
        format!("http://{}", self.ready.grpc_address)
    }

    /// Actual socket address text.
    pub fn address(&self) -> &str {
        &self.ready.grpc_address
    }

    /// Published readiness state.
    pub fn ready_state(&self) -> &ReadyState {
        &self.ready
    }

    /// Per-test data directory.
    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// Per-test YAML configuration.
    pub fn config_path(&self) -> &Path {
        &self.config_path
    }

    /// Diagnostics directory.
    pub fn artifact_dir(&self) -> &Path {
        &self.artifact_dir
    }

    /// Requests graceful shutdown and verifies process exit and ready-file cleanup.
    pub async fn shutdown(mut self) -> Result<(), TestServerError> {
        let mut client = self.lifecycle_client().await?;
        let _ = client
            .shutdown(srotara_api::v1::ShutdownRequest {
                reason: "integration-test-teardown".to_owned(),
            })
            .await?;
        let status = tokio::time::timeout(Duration::from_secs(10), self.child.wait())
            .await
            .map_err(|_| TestServerError::ShutdownTimeout(self.artifact_dir.clone()))??;
        if !status.success() {
            self.retain_artifacts();
            return Err(TestServerError::EarlyExit {
                status,
                artifacts: self.artifact_dir.clone(),
            });
        }
        if self.ready_path.exists() {
            return Err(TestServerError::Io(std::io::Error::other(
                "ready file remained after graceful shutdown",
            )));
        }
        Ok(())
    }

    /// Forces process termination for crash/recovery and cleanup tests.
    pub async fn kill(&mut self) -> Result<std::process::ExitStatus, TestServerError> {
        self.child.kill().await?;
        Ok(self.child.wait().await?)
    }

    /// Whether the child has exited.
    pub fn try_wait(&mut self) -> Result<Option<std::process::ExitStatus>, TestServerError> {
        Ok(self.child.try_wait()?)
    }

    async fn wait_for_readiness(
        &mut self,
        timeout: Duration,
    ) -> Result<ReadyState, TestServerError> {
        let deadline = Instant::now() + timeout;
        let mut backoff = Duration::from_millis(5);

        loop {
            if let Some(status) = self.child.try_wait()? {
                return Err(TestServerError::EarlyExit {
                    status,
                    artifacts: self.artifact_dir.clone(),
                });
            }

            if self.ready_path.exists() {
                let bytes = fs::read(&self.ready_path)?;
                let ready: ReadyState = serde_json::from_slice(&bytes)?;
                if let Ok(mut client) =
                    LifecycleServiceClient::connect(format!("http://{}", ready.grpc_address)).await
                    && let Ok(response) = client.readiness(HealthRequest {}).await
                    && response.into_inner().serving
                {
                    return Ok(ready);
                }
            }

            if Instant::now() >= deadline {
                return Err(TestServerError::StartupTimeout(self.artifact_dir.clone()));
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_millis(100));
        }
    }

    fn retain_artifacts(&mut self) {
        if let Some(temporary) = self.temporary.take() {
            let _ = temporary.keep();
        }
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.start_kill();
        }
        if std::thread::panicking() {
            self.retain_artifacts();
        }
    }
}

/// Returns the server binary built by Cargo, or an explicit packaged-binary override.
pub fn server_binary() -> PathBuf {
    std::env::var_os("SROTARA_TEST_SERVER_BIN")
        .or_else(|| std::env::var_os("CARGO_BIN_EXE_srotara-server"))
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            let mut path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
            path.push("../..");
            path.push("target");
            path.push("debug");
            path.push(if cfg!(windows) {
                "srotara-server.exe"
            } else {
                "srotara-server"
            });
            path
        })
}

/// Writes one strict YAML configuration for subprocess tests.
pub fn write_config(
    config_path: &Path,
    ready_path: &Path,
    data_dir: &Path,
    options: &TestServerOptions,
) -> Result<(), TestServerError> {
    let config = TestConfig {
        config_version: options.config_version,
        mode: &options.mode,
        node_id: &options.node_id,
        data_dir,
        grpc: GrpcConfig {
            listen: &options.listen,
            max_decoding_message_bytes: options.max_decoding_message_bytes,
            max_encoding_message_bytes: 4 * 1024 * 1024,
            max_concurrent_requests: 1_024,
            request_timeout_ms: 30_000,
            tls: TlsConfig { enabled: false },
        },
        resp: options.resp_listen.as_deref().map(|listen| RespConfig {
            listen,
            max_connections: 128,
            max_command_bytes: 4_096,
            max_pipeline_depth: 128,
        }),
        storage: StorageConfig {
            recovery_log_bytes: options.recovery_log_bytes,
            primary_delta_bytes: options.primary_delta_bytes,
            flush_interval_ms: options.flush_interval_ms,
            compaction_generation_trigger: options.compaction_generation_trigger,
            compaction_max_input_bytes: options.compaction_max_input_bytes,
            compaction_memory_budget_bytes: options.compaction_memory_budget_bytes,
            compaction_io_bytes_per_second: options.compaction_io_bytes_per_second,
            compaction_cpu_yield_documents: options.compaction_cpu_yield_documents,
            minimum_free_disk_bytes: options.minimum_free_disk_bytes,
            emergency_reserve_bytes: options.emergency_reserve_bytes,
        },
        performance: PerformanceConfig {
            sample_rate: options.performance_sample_rate,
        },
        shutdown_grace_ms: 5_000,
        log: LogConfig {
            filter: "info",
            json: true,
        },
        ready_file: ready_path,
        collections: &options.collections,
        cluster: options.cluster.as_ref(),
    };
    fs::write(config_path, serde_yaml::to_string(&config)?)?;
    Ok(())
}
