//! Srotara server lifecycle and transport implementation.

pub mod config;
mod data_dir;
mod service;

use std::fs;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use data_dir::{DataDirectoryError, DataDirectoryLock};
use serde::Serialize;
use service::ServiceState;
use srotara_api::v1::collection_service_server::CollectionServiceServer;
use srotara_api::v1::document_service_server::DocumentServiceServer;
use srotara_api::v1::lifecycle_service_server::LifecycleServiceServer;
use srotara_api::v1::query_service_server::QueryServiceServer;
use srotara_catalog::{Catalog, CatalogError};
use srotara_engine::{DocumentEngine, EngineConfig, EngineError};
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tracing::{error, info};
use uuid::Uuid;

use crate::config::ValidatedConfig;

/// Fatal server startup or lifecycle failure.
#[derive(Debug, Error)]
pub enum ServerError {
    /// The data directory could not be exclusively acquired.
    #[error(transparent)]
    DataDirectory(#[from] DataDirectoryError),
    /// The gRPC socket could not be bound.
    #[error("unable to bind gRPC listener: {0}")]
    Bind(#[source] std::io::Error),
    /// The gRPC server failed.
    #[error("gRPC server failed: {0}")]
    Transport(#[from] tonic::transport::Error),
    /// The readiness discovery file could not be managed.
    #[error("ready-file operation failed: {0}")]
    ReadyFile(#[source] std::io::Error),
    /// Catalog mapping, validation, or publication failed.
    #[error("catalog startup failed: {0}")]
    Catalog(#[from] CatalogError),
    /// YAML definitions conflict with persistent collection schemas.
    #[error("bootstrap collection conflicts: {0}")]
    BootstrapConflicts(String),
    /// Document storage recovery failed.
    #[error("document engine startup failed: {0}")]
    Engine(#[from] EngineError),
}

/// Machine-readable readiness discovery state.
#[derive(Debug, Serialize)]
struct ReadyFile<'a> {
    config_version: u32,
    api_version: u32,
    node_id: &'a str,
    grpc_address: String,
    process_id: u32,
    commit: &'a str,
    target: &'a str,
}

/// Runs one real Srotara server until Ctrl+C or a successful Shutdown RPC.
pub async fn serve(config: ValidatedConfig) -> Result<(), ServerError> {
    let data_lock = DataDirectoryLock::acquire(&config.source.data_dir)?;
    let catalog = Arc::new(Catalog::open(&config.source.data_dir)?);
    let reconciliation = catalog.reconcile(&config.source.collections)?;
    if !reconciliation.conflicts.is_empty() {
        return Err(ServerError::BootstrapConflicts(
            reconciliation.conflicts.join(","),
        ));
    }
    let listener = TcpListener::bind(config.listen)
        .await
        .map_err(ServerError::Bind)?;
    let local_address = listener.local_addr().map_err(ServerError::Bind)?;
    let document_engine = Arc::new(DocumentEngine::open(
        &config.source.data_dir,
        Arc::clone(&catalog),
        EngineConfig {
            recovery_log_bytes: config.source.storage.recovery_log_bytes,
            primary_delta_bytes: config.source.storage.primary_delta_bytes,
            compaction_generation_trigger: config.source.storage.compaction_generation_trigger,
            compaction_max_input_bytes: config.source.storage.compaction_max_input_bytes,
            compaction_memory_budget_bytes: config.source.storage.compaction_memory_budget_bytes,
            compaction_io_bytes_per_second: config.source.storage.compaction_io_bytes_per_second,
            compaction_cpu_yield_documents: config.source.storage.compaction_cpu_yield_documents,
            minimum_free_disk_bytes: config.source.storage.minimum_free_disk_bytes,
            emergency_reserve_bytes: config.source.storage.emergency_reserve_bytes,
        },
    )?);
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let mut flush_shutdown_rx = shutdown_rx.clone();
    let state = ServiceState::new(
        config.source.node_id.clone(),
        shutdown_tx,
        catalog,
        Arc::clone(&document_engine),
        config.source.query.clone(),
    );
    let flush_interval = Duration::from_millis(config.source.storage.flush_interval_ms);
    let flush_engine = Arc::clone(&document_engine);
    let flush_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(flush_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    let engine = Arc::clone(&flush_engine);
                    if let Ok(Err(error)) = tokio::task::spawn_blocking(move || engine.maintain_all()).await {
                        error!(%error, "document_background_maintenance_failed");
                    }
                }
                changed = flush_shutdown_rx.changed() => {
                    if changed.is_err() || *flush_shutdown_rx.borrow() {
                        break;
                    }
                }
            }
        }
    });

    let (health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_serving::<LifecycleServiceServer<ServiceState>>()
        .await;
    state.mark_ready();

    if let Some(path) = &config.source.ready_file {
        publish_ready_file(path, &config, local_address)?;
    }

    info!(
        event = "server_ready",
        node_id = config.source.node_id,
        grpc_address = %local_address,
        data_dir = %config.source.data_dir.display(),
        lock_file = %data_lock.path().display(),
        api_version = srotara_api::API_VERSION,
        storage_format_version = srotara_api::STORAGE_FORMAT_VERSION,
        "server is ready"
    );

    let max_decode = config.source.grpc.max_decoding_message_bytes;
    let max_encode = config.source.grpc.max_encoding_message_bytes;
    let lifecycle = LifecycleServiceServer::new(state.clone())
        .max_decoding_message_size(max_decode)
        .max_encoding_message_size(max_encode);
    let collections = CollectionServiceServer::new(state.clone())
        .max_decoding_message_size(max_decode)
        .max_encoding_message_size(max_encode);
    let documents = DocumentServiceServer::new(state.clone())
        .max_decoding_message_size(max_decode)
        .max_encoding_message_size(max_encode);
    let queries = QueryServiceServer::new(state.clone())
        .max_decoding_message_size(max_decode)
        .max_encoding_message_size(max_encode);

    let ctrl_c_state = state.clone();
    let ready_file = config.source.ready_file.clone();
    let shutdown = async move {
        tokio::select! {
            result = tokio::signal::ctrl_c() => {
                if let Err(error) = result {
                    error!(%error, "ctrl_c_handler_failed");
                }
                ctrl_c_state.mark_not_ready();
            }
            result = shutdown_rx.changed() => {
                if result.is_err() {
                    error!("shutdown_signal_channel_closed");
                }
            }
        }
    };

    let serve_result = Server::builder()
        .tcp_nodelay(true)
        .load_shed(true)
        .concurrency_limit_per_connection(config.source.grpc.max_concurrent_requests)
        .max_concurrent_streams(Some(
            u32::try_from(config.source.grpc.max_concurrent_requests).unwrap_or(u32::MAX),
        ))
        .timeout(Duration::from_millis(config.source.grpc.request_timeout_ms))
        .add_service(health_service)
        .add_service(lifecycle)
        .add_service(collections)
        .add_service(documents)
        .add_service(queries)
        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown)
        .await;

    state.mark_not_ready();
    flush_task.abort();
    let final_engine = Arc::clone(&document_engine);
    if let Ok(Err(error)) = tokio::task::spawn_blocking(move || final_engine.flush_all()).await {
        error!(%error, "document_final_flush_failed");
    }
    if let Some(path) = &ready_file {
        remove_ready_file(path);
    }
    info!(event = "server_stopped", "server shut down cleanly");
    serve_result.map_err(ServerError::Transport)
}

fn publish_ready_file(
    path: &Path,
    config: &ValidatedConfig,
    address: SocketAddr,
) -> Result<(), ServerError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(ServerError::ReadyFile)?;
    }
    if path.exists() {
        fs::remove_file(path).map_err(ServerError::ReadyFile)?;
    }

    let state = ReadyFile {
        config_version: config.source.config_version,
        api_version: srotara_api::API_VERSION,
        node_id: &config.source.node_id,
        grpc_address: address.to_string(),
        process_id: std::process::id(),
        commit: env!("SROTARA_BUILD_COMMIT"),
        target: env!("SROTARA_BUILD_TARGET"),
    };
    let bytes = serde_json::to_vec(&state).map_err(|error| {
        ServerError::ReadyFile(std::io::Error::new(std::io::ErrorKind::InvalidData, error))
    })?;
    let temporary = path.with_extension(format!("tmp-{}", Uuid::new_v4()));
    fs::write(&temporary, bytes).map_err(ServerError::ReadyFile)?;
    fs::rename(&temporary, path).map_err(ServerError::ReadyFile)
}

fn remove_ready_file(path: &Path) {
    if let Err(error) = fs::remove_file(path)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        error!(path = %path.display(), %error, "ready_file_cleanup_failed");
    }
}
