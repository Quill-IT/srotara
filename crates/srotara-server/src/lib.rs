//! Srotara server lifecycle and transport implementation.

pub mod config;
mod data_dir;
mod resp;
mod security;
mod service;

use std::collections::HashMap;
use std::fs;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use data_dir::{DataDirectoryError, DataDirectoryLock};
use serde::Serialize;
use service::{ServiceLimits, ServiceState};
use srotara_api::v1::cluster_query_service_server::ClusterQueryServiceServer;
use srotara_api::v1::collection_service_server::CollectionServiceServer;
use srotara_api::v1::document_service_server::DocumentServiceServer;
use srotara_api::v1::function_service_server::FunctionServiceServer;
use srotara_api::v1::lifecycle_service_server::LifecycleServiceServer;
use srotara_api::v1::query_service_server::QueryServiceServer;
use srotara_api::v1::topology_service_server::TopologyServiceServer;
use srotara_catalog::{Catalog, CatalogError};
use srotara_engine::{DocumentEngine, EngineConfig, EngineError};
use srotara_functions::{FunctionRegistry, FunctionRegistryConfig, RegistryError};
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Certificate, ClientTlsConfig, Identity, Server, ServerTlsConfig};
use tracing::{error, info};
use uuid::Uuid;

use crate::config::{GrpcConfig, Mode, TlsConfig, ValidatedConfig};
use crate::security::{AuthenticationInterceptor, Authenticator, ListenerPlane};

/// Fatal server startup or lifecycle failure.
#[derive(Debug, Error)]
pub enum ServerError {
    /// The data directory could not be exclusively acquired.
    #[error(transparent)]
    DataDirectory(#[from] DataDirectoryError),
    /// The gRPC socket could not be bound.
    #[error("unable to bind gRPC listener: {0}")]
    Bind(#[source] std::io::Error),
    /// The optional RESP3 socket could not be bound.
    #[error("unable to bind RESP3 listener: {0}")]
    RespBind(#[source] std::io::Error),
    /// The optional RESP3 adapter failed.
    #[error("RESP3 listener failed: {0}")]
    Resp(#[source] std::io::Error),
    /// The gRPC server failed.
    #[error("gRPC server failed: {0}")]
    Transport(#[from] tonic::transport::Error),
    /// The fixed point-read worker pool could not be started.
    #[error("unable to start point-read workers: {0}")]
    PointReadWorkers(#[source] std::io::Error),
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
    /// Function registry recovery or sandbox initialization failed.
    #[error("function registry startup failed: {0}")]
    Functions(#[from] RegistryError),
    /// TLS, reflection, or authentication state could not be prepared safely.
    #[error("production security configuration could not be loaded")]
    SecurityConfiguration,
}

/// Machine-readable readiness discovery state.
#[derive(Debug, Serialize)]
struct ReadyFile<'a> {
    config_version: u32,
    api_version: u32,
    node_id: &'a str,
    grpc_address: String,
    grpc_tls: bool,
    admin_grpc_address: Option<String>,
    admin_grpc_tls: bool,
    resp_address: Option<String>,
    process_id: u32,
    commit: &'a str,
    target: &'a str,
}

/// Runs one real Srotara server until Ctrl+C or a successful Shutdown RPC.
pub async fn serve(config: ValidatedConfig) -> Result<(), ServerError> {
    let production = config.source.mode == Mode::Production;
    let data_lock = DataDirectoryLock::acquire(&config.source.data_dir, production)?;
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
    let admin_listener = if let Some(address) = config.admin_listen {
        Some(
            TcpListener::bind(address)
                .await
                .map_err(ServerError::Bind)?,
        )
    } else {
        None
    };
    let admin_local_address = admin_listener
        .as_ref()
        .map(TcpListener::local_addr)
        .transpose()
        .map_err(ServerError::Bind)?;
    let resp_listener = if let Some(address) = config.resp_listen {
        Some(
            TcpListener::bind(address)
                .await
                .map_err(ServerError::RespBind)?,
        )
    } else {
        None
    };
    let resp_local_address = resp_listener
        .as_ref()
        .map(TcpListener::local_addr)
        .transpose()
        .map_err(ServerError::RespBind)?;
    let data_tls = prepare_tls(&config.source.grpc.tls)?;
    let admin_tls = config
        .source
        .admin_grpc
        .as_ref()
        .map(|grpc| prepare_tls(&grpc.tls))
        .transpose()?
        .flatten();
    let authenticator = Authenticator::new(&config.source.security);
    let cluster_client_tls = if config.source.cluster.is_some() && config.source.grpc.tls.enabled {
        Some(prepare_client_tls(&config.source.grpc.tls)?)
    } else {
        None
    };
    let engine_config = EngineConfig {
        recovery_log_bytes: config.source.storage.recovery_log_bytes,
        primary_delta_bytes: config.source.storage.primary_delta_bytes,
        compaction_generation_trigger: config.source.storage.compaction_generation_trigger,
        compaction_max_input_bytes: config.source.storage.compaction_max_input_bytes,
        compaction_memory_budget_bytes: config.source.storage.compaction_memory_budget_bytes,
        compaction_io_bytes_per_second: config.source.storage.compaction_io_bytes_per_second,
        compaction_cpu_yield_documents: config.source.storage.compaction_cpu_yield_documents,
        minimum_free_disk_bytes: config.source.storage.minimum_free_disk_bytes,
        emergency_reserve_bytes: config.source.storage.emergency_reserve_bytes,
        performance_sample_rate: config.source.performance.sample_rate,
    };
    let mut partition_engines = HashMap::new();
    let document_engine = if let Some(cluster) = &config.source.cluster {
        for partition_id in cluster.topology.partitions_for_node(&config.source.node_id) {
            let root = config
                .source
                .data_dir
                .join("partitions")
                .join(partition_id.to_string());
            let engine = Arc::new(DocumentEngine::open(
                &root,
                Arc::clone(&catalog),
                engine_config,
            )?);
            partition_engines.insert(partition_id, engine);
        }
        partition_engines
            .values()
            .next()
            .cloned()
            .ok_or(ServerError::SecurityConfiguration)?
    } else {
        Arc::new(DocumentEngine::open(
            &config.source.data_dir,
            Arc::clone(&catalog),
            engine_config,
        )?)
    };
    let function_registry = Arc::new(FunctionRegistry::open(
        &config.source.data_dir,
        FunctionRegistryConfig::default(),
    )?);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut flush_shutdown_rx = shutdown_rx.clone();
    let state = ServiceState::new(
        config.source.node_id.clone(),
        shutdown_tx,
        catalog,
        Arc::clone(&document_engine),
        partition_engines.clone(),
        function_registry,
        config.source.query.clone(),
        config.source.cluster.clone(),
        cluster_client_tls,
        ServiceLimits {
            performance_sample_rate: config.source.performance.sample_rate,
            max_bulk_items: config.source.security.max_bulk_items,
            max_bulk_bytes: config.source.security.max_bulk_bytes,
            point_read_workers: config.source.performance.point_read_workers,
            point_read_queue_capacity: config.source.performance.point_read_queue_capacity,
            point_read_batch_size: config.source.performance.point_read_batch_size,
            point_read_stream_capacity: config.source.performance.point_read_stream_capacity,
        },
    )
    .map_err(ServerError::PointReadWorkers)?;
    let flush_interval = Duration::from_millis(config.source.storage.flush_interval_ms);
    let flush_engines = if partition_engines.is_empty() {
        vec![Arc::clone(&document_engine)]
    } else {
        partition_engines.values().cloned().collect()
    };
    let flush_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(flush_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    let engines = flush_engines.clone();
                    if let Ok(Err(error)) = tokio::task::spawn_blocking(move || {
                        for engine in engines {
                            engine.maintain_all()?;
                        }
                        Ok::<(), EngineError>(())
                    }).await {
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

    state.mark_ready();

    if let Some(path) = &config.source.ready_file {
        publish_ready_file(
            path,
            &config,
            local_address,
            admin_local_address,
            resp_local_address,
        )?;
    }

    info!(
        event = "server_ready",
        node_id = config.source.node_id,
        grpc_address = %local_address,
        grpc_tls = config.source.grpc.tls.enabled,
        admin_listener = admin_local_address.is_some(),
        admin_grpc_tls = config.source.admin_grpc.as_ref().is_some_and(|grpc| grpc.tls.enabled),
        resp_address = resp_local_address.map(|address| address.to_string()),
        data_directory_locked = !data_lock.path().as_os_str().is_empty(),
        api_version = srotara_api::API_VERSION,
        storage_format_version = srotara_api::STORAGE_FORMAT_VERSION,
        "server is ready"
    );

    let ready_file = config.source.ready_file.clone();
    let reflection = config.source.security.reflection_enabled;
    let resp_config = config.source.resp.clone();
    let resp_shutdown = shutdown_rx.clone();
    let grpc_future = async {
        if let (Some(admin_listener), Some(admin_grpc)) =
            (admin_listener, config.source.admin_grpc.clone())
        {
            let data = serve_data_listener(
                listener,
                state.clone(),
                config.source.grpc.clone(),
                data_tls,
                authenticator.clone(),
                shutdown_rx.clone(),
                reflection,
            );
            let admin = serve_admin_listener(
                admin_listener,
                state.clone(),
                admin_grpc,
                admin_tls,
                authenticator,
                shutdown_rx,
                reflection,
            );
            tokio::try_join!(data, admin).map(|_| ())
        } else {
            serve_combined_listener(
                listener,
                state.clone(),
                config.source.grpc.clone(),
                data_tls,
                authenticator,
                shutdown_rx,
                reflection,
            )
            .await
        }
    };
    let serve_result =
        if let (Some(resp_listener), Some(resp_config)) = (resp_listener, resp_config) {
            tokio::select! {
                result = grpc_future => result.map_err(ServerError::Transport),
                result = resp::serve(resp_listener, state.clone(), resp_config, resp_shutdown) => {
                    result.map_err(ServerError::Resp)
                }
            }
        } else {
            grpc_future.await.map_err(ServerError::Transport)
        };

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
    serve_result
}

async fn serve_data_listener(
    listener: TcpListener,
    state: ServiceState,
    grpc: GrpcConfig,
    tls: Option<ServerTlsConfig>,
    authenticator: Authenticator,
    shutdown: watch::Receiver<bool>,
    reflection_enabled: bool,
) -> Result<(), tonic::transport::Error> {
    let (health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_serving::<LifecycleServiceServer<ServiceState>>()
        .await;
    let reflection = reflection_service(reflection_enabled);
    let interceptor = AuthenticationInterceptor::new(authenticator, ListenerPlane::Data);
    let lifecycle = secured(
        LifecycleServiceServer::new(state.clone())
            .max_decoding_message_size(grpc.max_decoding_message_bytes)
            .max_encoding_message_size(grpc.max_encoding_message_bytes),
        interceptor.clone(),
    );
    let documents = secured(
        DocumentServiceServer::new(state.clone())
            .max_decoding_message_size(grpc.max_decoding_message_bytes)
            .max_encoding_message_size(grpc.max_encoding_message_bytes),
        interceptor.clone(),
    );
    let queries = secured(
        QueryServiceServer::new(state.clone())
            .max_decoding_message_size(grpc.max_decoding_message_bytes)
            .max_encoding_message_size(grpc.max_encoding_message_bytes),
        interceptor.clone(),
    );
    let topology = secured(
        TopologyServiceServer::new(state.clone())
            .max_decoding_message_size(grpc.max_decoding_message_bytes)
            .max_encoding_message_size(grpc.max_encoding_message_bytes),
        interceptor.clone(),
    );
    let cluster_queries = secured(
        ClusterQueryServiceServer::new(state.clone())
            .max_decoding_message_size(grpc.max_decoding_message_bytes)
            .max_encoding_message_size(grpc.max_encoding_message_bytes),
        interceptor,
    );
    server_builder(&grpc, tls)?
        .add_service(health_service)
        .add_optional_service(reflection)
        .add_service(lifecycle)
        .add_service(documents)
        .add_service(queries)
        .add_service(topology)
        .add_service(cluster_queries)
        .serve_with_incoming_shutdown(
            TcpListenerStream::new(listener),
            shutdown_signal(state, shutdown),
        )
        .await
}

async fn serve_admin_listener(
    listener: TcpListener,
    state: ServiceState,
    grpc: GrpcConfig,
    tls: Option<ServerTlsConfig>,
    authenticator: Authenticator,
    shutdown: watch::Receiver<bool>,
    reflection_enabled: bool,
) -> Result<(), tonic::transport::Error> {
    let (health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_serving::<LifecycleServiceServer<ServiceState>>()
        .await;
    let reflection = reflection_service(reflection_enabled);
    let interceptor = AuthenticationInterceptor::new(authenticator, ListenerPlane::Admin);
    let lifecycle = secured(
        LifecycleServiceServer::new(state.clone())
            .max_decoding_message_size(grpc.max_decoding_message_bytes)
            .max_encoding_message_size(grpc.max_encoding_message_bytes),
        interceptor.clone(),
    );
    let collections = secured(
        CollectionServiceServer::new(state.clone())
            .max_decoding_message_size(grpc.max_decoding_message_bytes)
            .max_encoding_message_size(grpc.max_encoding_message_bytes),
        interceptor.clone(),
    );
    let functions = secured(
        FunctionServiceServer::new(state.clone())
            .max_decoding_message_size(grpc.max_decoding_message_bytes)
            .max_encoding_message_size(grpc.max_encoding_message_bytes),
        interceptor,
    );
    server_builder(&grpc, tls)?
        .add_service(health_service)
        .add_optional_service(reflection)
        .add_service(lifecycle)
        .add_service(collections)
        .add_service(functions)
        .serve_with_incoming_shutdown(
            TcpListenerStream::new(listener),
            shutdown_signal(state, shutdown),
        )
        .await
}

async fn serve_combined_listener(
    listener: TcpListener,
    state: ServiceState,
    grpc: GrpcConfig,
    tls: Option<ServerTlsConfig>,
    authenticator: Authenticator,
    shutdown: watch::Receiver<bool>,
    reflection_enabled: bool,
) -> Result<(), tonic::transport::Error> {
    let (health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_serving::<LifecycleServiceServer<ServiceState>>()
        .await;
    let reflection = reflection_service(reflection_enabled);
    let interceptor = AuthenticationInterceptor::new(authenticator, ListenerPlane::Combined);
    let lifecycle = secured(
        LifecycleServiceServer::new(state.clone())
            .max_decoding_message_size(grpc.max_decoding_message_bytes)
            .max_encoding_message_size(grpc.max_encoding_message_bytes),
        interceptor.clone(),
    );
    let collections = secured(
        CollectionServiceServer::new(state.clone())
            .max_decoding_message_size(grpc.max_decoding_message_bytes)
            .max_encoding_message_size(grpc.max_encoding_message_bytes),
        interceptor.clone(),
    );
    let documents = secured(
        DocumentServiceServer::new(state.clone())
            .max_decoding_message_size(grpc.max_decoding_message_bytes)
            .max_encoding_message_size(grpc.max_encoding_message_bytes),
        interceptor.clone(),
    );
    let queries = secured(
        QueryServiceServer::new(state.clone())
            .max_decoding_message_size(grpc.max_decoding_message_bytes)
            .max_encoding_message_size(grpc.max_encoding_message_bytes),
        interceptor.clone(),
    );
    let topology = secured(
        TopologyServiceServer::new(state.clone())
            .max_decoding_message_size(grpc.max_decoding_message_bytes)
            .max_encoding_message_size(grpc.max_encoding_message_bytes),
        interceptor.clone(),
    );
    let cluster_queries = secured(
        ClusterQueryServiceServer::new(state.clone())
            .max_decoding_message_size(grpc.max_decoding_message_bytes)
            .max_encoding_message_size(grpc.max_encoding_message_bytes),
        interceptor.clone(),
    );
    let functions = secured(
        FunctionServiceServer::new(state.clone())
            .max_decoding_message_size(grpc.max_decoding_message_bytes)
            .max_encoding_message_size(grpc.max_encoding_message_bytes),
        interceptor,
    );
    server_builder(&grpc, tls)?
        .add_service(health_service)
        .add_optional_service(reflection)
        .add_service(lifecycle)
        .add_service(collections)
        .add_service(documents)
        .add_service(queries)
        .add_service(topology)
        .add_service(cluster_queries)
        .add_service(functions)
        .serve_with_incoming_shutdown(
            TcpListenerStream::new(listener),
            shutdown_signal(state, shutdown),
        )
        .await
}

fn server_builder(
    grpc: &GrpcConfig,
    tls: Option<ServerTlsConfig>,
) -> Result<Server, tonic::transport::Error> {
    let mut server = Server::builder()
        .tcp_nodelay(true)
        .load_shed(true)
        .concurrency_limit_per_connection(grpc.max_concurrent_requests)
        .max_concurrent_streams(Some(
            u32::try_from(grpc.max_concurrent_requests).unwrap_or(u32::MAX),
        ))
        .timeout(Duration::from_millis(grpc.request_timeout_ms));
    if let Some(tls) = tls {
        server = server.tls_config(tls)?;
    }
    Ok(server)
}

fn reflection_service(
    enabled: bool,
) -> Option<
    tonic_reflection::server::v1::ServerReflectionServer<
        impl tonic_reflection::server::v1::ServerReflection,
    >,
> {
    enabled
        .then(|| {
            tonic_reflection::server::Builder::configure()
                .register_encoded_file_descriptor_set(srotara_api::v1::FILE_DESCRIPTOR_SET)
                .build_v1()
                .ok()
        })
        .flatten()
}

fn secured<S>(
    service: S,
    interceptor: AuthenticationInterceptor,
) -> tonic::service::interceptor::InterceptedService<S, AuthenticationInterceptor> {
    tonic::service::interceptor::InterceptedService::new(service, interceptor)
}

async fn shutdown_signal(state: ServiceState, mut receiver: watch::Receiver<bool>) {
    tokio::select! {
        result = tokio::signal::ctrl_c() => {
            if let Err(error) = result {
                error!(%error, "ctrl_c_handler_failed");
            }
            state.mark_not_ready();
        }
        result = receiver.changed() => {
            if result.is_err() {
                error!("shutdown_signal_channel_closed");
            }
        }
    }
}

fn prepare_tls(config: &TlsConfig) -> Result<Option<ServerTlsConfig>, ServerError> {
    if !config.enabled {
        return Ok(None);
    }
    let certificate = config
        .certificate_path
        .as_ref()
        .and_then(|path| fs::read(path).ok())
        .ok_or(ServerError::SecurityConfiguration)?;
    let private_key = config
        .private_key_path
        .as_ref()
        .and_then(|path| fs::read(path).ok())
        .ok_or(ServerError::SecurityConfiguration)?;
    let mut tls = ServerTlsConfig::new().identity(Identity::from_pem(certificate, private_key));
    if let Some(client_ca_path) = &config.client_ca_path {
        let client_ca = fs::read(client_ca_path).map_err(|_| ServerError::SecurityConfiguration)?;
        tls = tls.client_ca_root(Certificate::from_pem(client_ca));
    }
    Ok(Some(tls))
}

fn prepare_client_tls(config: &TlsConfig) -> Result<ClientTlsConfig, ServerError> {
    let certificate = config
        .certificate_path
        .as_ref()
        .and_then(|path| fs::read(path).ok())
        .ok_or(ServerError::SecurityConfiguration)?;
    let private_key = config
        .private_key_path
        .as_ref()
        .and_then(|path| fs::read(path).ok())
        .ok_or(ServerError::SecurityConfiguration)?;
    let client_ca = config
        .client_ca_path
        .as_ref()
        .and_then(|path| fs::read(path).ok())
        .ok_or(ServerError::SecurityConfiguration)?;
    Ok(ClientTlsConfig::new()
        .identity(Identity::from_pem(certificate, private_key))
        .ca_certificate(Certificate::from_pem(client_ca)))
}

fn publish_ready_file(
    path: &Path,
    config: &ValidatedConfig,
    address: SocketAddr,
    admin_address: Option<SocketAddr>,
    resp_address: Option<SocketAddr>,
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
        grpc_tls: config.source.grpc.tls.enabled,
        admin_grpc_address: admin_address.map(|address| address.to_string()),
        admin_grpc_tls: config
            .source
            .admin_grpc
            .as_ref()
            .is_some_and(|grpc| grpc.tls.enabled),
        resp_address: resp_address.map(|address| address.to_string()),
        process_id: std::process::id(),
        commit: env!("SROTARA_BUILD_COMMIT"),
        target: env!("SROTARA_BUILD_TARGET"),
    };
    let bytes = serde_json::to_vec(&state).map_err(|error| {
        ServerError::ReadyFile(std::io::Error::new(std::io::ErrorKind::InvalidData, error))
    })?;
    let temporary = path.with_extension(format!("tmp-{}", Uuid::new_v4()));
    fs::write(&temporary, bytes).map_err(ServerError::ReadyFile)?;
    secure_ready_file(&temporary)?;
    fs::rename(&temporary, path).map_err(ServerError::ReadyFile)
}

#[cfg(unix)]
fn secure_ready_file(path: &Path) -> Result<(), ServerError> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(ServerError::ReadyFile)
}

#[cfg(not(unix))]
fn secure_ready_file(_path: &Path) -> Result<(), ServerError> {
    Ok(())
}

fn remove_ready_file(path: &Path) {
    if let Err(error) = fs::remove_file(path)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        error!(path = %path.display(), %error, "ready_file_cleanup_failed");
    }
}
