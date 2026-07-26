use std::collections::{HashMap, HashSet, VecDeque};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use futures_util::Stream;
use prost::Message;
use serde_json::{Map, Number, Value};
use sha2::{Digest, Sha256};
use srotara_api::v1 as api;
use srotara_api::v1::collection_service_server::CollectionService;
use srotara_api::v1::document_service_server::DocumentService;
use srotara_api::v1::lifecycle_service_server::LifecycleService;
use srotara_api::v1::query_service_server::QueryService;
use srotara_api::{API_VERSION, STORAGE_FORMAT_VERSION};
use srotara_catalog as catalog;
use srotara_catalog::{Catalog, CatalogError, SchemaError};
use srotara_engine::{
    CompactionReport, Document, DocumentEngine, DocumentMetadata, EngineError, ExpirationInput,
    PrimaryKey, QueryResult,
};
use srotara_query::{ComparisonOperator, Expression, QueryBound, QueryValue};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout_at};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Request, Response, Status};
use tracing::info;
use uuid::Uuid;

use crate::config::{QueryConfig, Role};
use crate::security::{authorize, authorize_admin_plane};

const REQUEST_ID_HEADER: &str = "x-request-id";

/// Shared state for lifecycle and engine public services.
#[derive(Clone, Debug)]
pub struct ServiceState {
    node_id: Arc<str>,
    ready: Arc<AtomicBool>,
    shutdown: watch::Sender<bool>,
    catalog: Arc<Catalog>,
    document_engine: Arc<DocumentEngine>,
    query_config: QueryConfig,
    batch_permits: Arc<Semaphore>,
    query_batches_total: Arc<AtomicU64>,
    batch_queries_total: Arc<AtomicU64>,
    batch_query_failures_total: Arc<AtomicU64>,
    batch_queries_in_flight: Arc<AtomicU64>,
    maintenance_permits: Arc<Semaphore>,
    maintenance_operations: Arc<Mutex<HashMap<String, api::StorageMaintenanceOperation>>>,
    max_bulk_items: usize,
    max_bulk_bytes: usize,
}

impl ServiceState {
    /// Creates one node-local service state after catalog recovery.
    pub fn new(
        node_id: String,
        shutdown: watch::Sender<bool>,
        catalog: Arc<Catalog>,
        document_engine: Arc<DocumentEngine>,
        query_config: QueryConfig,
        max_bulk_items: usize,
        max_bulk_bytes: usize,
    ) -> Self {
        let global_batch_parallelism = query_config.global_batch_parallelism;
        Self {
            node_id: Arc::from(node_id),
            ready: Arc::new(AtomicBool::new(false)),
            shutdown,
            catalog,
            document_engine,
            query_config,
            batch_permits: Arc::new(Semaphore::new(global_batch_parallelism)),
            query_batches_total: Arc::new(AtomicU64::new(0)),
            batch_queries_total: Arc::new(AtomicU64::new(0)),
            batch_query_failures_total: Arc::new(AtomicU64::new(0)),
            batch_queries_in_flight: Arc::new(AtomicU64::new(0)),
            maintenance_permits: Arc::new(Semaphore::new(1)),
            maintenance_operations: Arc::new(Mutex::new(HashMap::new())),
            max_bulk_items,
            max_bulk_bytes,
        }
    }

    /// Marks the node ready after catalog recovery, listener bind, and health publication.
    pub fn mark_ready(&self) {
        self.ready.store(true, Ordering::Release);
    }

    /// Marks the node not ready before graceful shutdown.
    pub fn mark_not_ready(&self) {
        self.ready.store(false, Ordering::Release);
    }

    /// Whether all current readiness gates have completed.
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    fn request_id<T>(&self, request: &Request<T>) -> String {
        request
            .metadata()
            .get(REQUEST_ID_HEADER)
            .and_then(|value| value.to_str().ok())
            .filter(|value| valid_correlation_id(value))
            .map_or_else(|| Uuid::new_v4().to_string(), ToOwned::to_owned)
    }

    fn response<T>(&self, body: T, request_id: &str) -> Response<T> {
        let mut response = Response::new(body);
        if let Ok(value) = request_id.parse() {
            response.metadata_mut().insert(REQUEST_ID_HEADER, value);
        }
        response
    }

    async fn catalog_call<T, F>(&self, request_id: &str, operation: F) -> Result<T, Status>
    where
        T: Send + 'static,
        F: FnOnce(&Catalog) -> Result<T, CatalogError> + Send + 'static,
    {
        let catalog = Arc::clone(&self.catalog);
        let result = tokio::task::spawn_blocking(move || operation(&catalog))
            .await
            .map_err(|_| {
                typed_status(
                    Code::Internal,
                    api::ErrorCode::Internal,
                    "catalog worker failed",
                    request_id.to_owned(),
                    false,
                )
            })?;
        result.map_err(|error| catalog_status(error, request_id))
    }

    async fn engine_call<T, F>(&self, request_id: &str, operation: F) -> Result<T, Status>
    where
        T: Send + 'static,
        F: FnOnce(&DocumentEngine) -> Result<T, EngineError> + Send + 'static,
    {
        let engine = Arc::clone(&self.document_engine);
        let result = tokio::task::spawn_blocking(move || operation(&engine))
            .await
            .map_err(|_| {
                typed_status(
                    Code::Internal,
                    api::ErrorCode::Internal,
                    "document worker failed",
                    request_id.to_owned(),
                    false,
                )
            })?;
        result.map_err(|error| engine_status(error, request_id))
    }
}

#[tonic::async_trait]
impl LifecycleService for ServiceState {
    async fn get_server_info(
        &self,
        request: Request<api::GetServerInfoRequest>,
    ) -> Result<Response<api::ServerInfo>, Status> {
        authorize(&request, Role::Reader, "lifecycle.server_info")?;
        let request_id = self.request_id(&request);
        info!(request_id, rpc = "GetServerInfo", "request_completed");
        Ok(self.response(
            api::ServerInfo {
                product: "srotara".to_owned(),
                version: env!("CARGO_PKG_VERSION").to_owned(),
                commit: env!("SROTARA_BUILD_COMMIT").to_owned(),
                target: env!("SROTARA_BUILD_TARGET").to_owned(),
                profile: env!("SROTARA_BUILD_PROFILE").to_owned(),
                api_version: API_VERSION,
                storage_format_version: STORAGE_FORMAT_VERSION,
                node_id: self.node_id.to_string(),
                capabilities: vec![
                    "grpc-health-v1".to_owned(),
                    "lifecycle-v1".to_owned(),
                    "typed-errors-v1".to_owned(),
                    "storage-format-v1".to_owned(),
                    "mmap-catalog-v1".to_owned(),
                    "collection-admin-v1".to_owned(),
                    "yaml-bootstrap-v1".to_owned(),
                    "document-crud-v1".to_owned(),
                    "document-json-v1".to_owned(),
                    "document-typed-v1".to_owned(),
                    "bulk-ingestion-v1".to_owned(),
                    "cache-async-v1".to_owned(),
                    "query-equality-boolean-v1".to_owned(),
                    "query-range-residual-v1".to_owned(),
                    "query-pagination-v1".to_owned(),
                    "ttl-cleanup-v1".to_owned(),
                    "query-correlated-batch-v1".to_owned(),
                    "query-streaming-backpressure-v1".to_owned(),
                    "storage-manifest-v1".to_owned(),
                    "storage-maintenance-v1".to_owned(),
                ],
                request_id: request_id.clone(),
                durability_mode: "CACHE_ASYNC".to_owned(),
            },
            &request_id,
        ))
    }

    async fn liveness(
        &self,
        request: Request<api::HealthRequest>,
    ) -> Result<Response<api::HealthResponse>, Status> {
        authorize(&request, Role::Reader, "lifecycle.liveness")?;
        let request_id = self.request_id(&request);
        Ok(self.response(
            api::HealthResponse {
                serving: true,
                status: "alive".to_owned(),
                node_id: self.node_id.to_string(),
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn readiness(
        &self,
        request: Request<api::HealthRequest>,
    ) -> Result<Response<api::HealthResponse>, Status> {
        authorize(&request, Role::Reader, "lifecycle.readiness")?;
        let request_id = self.request_id(&request);
        let ready = self.is_ready();
        let response = api::HealthResponse {
            serving: ready,
            status: if ready { "ready" } else { "not_ready" }.to_owned(),
            node_id: self.node_id.to_string(),
            request_id: request_id.clone(),
        };
        if ready {
            Ok(self.response(response, &request_id))
        } else {
            Err(Status::unavailable("server is not ready"))
        }
    }

    async fn shutdown(
        &self,
        request: Request<api::ShutdownRequest>,
    ) -> Result<Response<api::ShutdownResponse>, Status> {
        authorize_admin_plane(&request)?;
        authorize(&request, Role::Admin, "lifecycle.shutdown")?;
        let request_id = self.request_id(&request);
        let reason = request.get_ref().reason.clone();
        self.mark_not_ready();
        let accepted = self.shutdown.send(true).is_ok();
        info!(request_id, reason, accepted, "graceful_shutdown_requested");
        Ok(self.response(
            api::ShutdownResponse {
                accepted,
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }
}

#[tonic::async_trait]
impl CollectionService for ServiceState {
    async fn create_collection(
        &self,
        request: Request<api::CreateCollectionRequest>,
    ) -> Result<Response<api::CollectionResponse>, Status> {
        authorize(&request, Role::Admin, "collection.create")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let definition = collection_definition(input.collection).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::SchemaViolation,
                reason,
                request_id.clone(),
                false,
            )
        })?;
        let idempotency_key = input.idempotency_key;
        let result = self
            .catalog_call(&request_id, move |catalog| {
                catalog.create(&definition, &idempotency_key)
            })
            .await?;
        info!(
            request_id,
            collection_id = %result.collection_id,
            collection = result.name,
            operation = "create_collection",
            "request_completed"
        );
        Ok(self.response(
            api::CollectionResponse {
                collection: Some(collection_descriptor(result)),
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn get_collection(
        &self,
        request: Request<api::GetCollectionRequest>,
    ) -> Result<Response<api::CollectionResponse>, Status> {
        authorize(&request, Role::Admin, "collection.get")?;
        let request_id = self.request_id(&request);
        let name = request.into_inner().name;
        let descriptor = self
            .catalog_call(&request_id, move |catalog| catalog.get(&name))
            .await?;
        Ok(self.response(
            api::CollectionResponse {
                collection: Some(collection_descriptor(descriptor)),
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn list_collections(
        &self,
        request: Request<api::ListCollectionsRequest>,
    ) -> Result<Response<api::ListCollectionsResponse>, Status> {
        authorize(&request, Role::Admin, "collection.list")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let page_size = if input.page_size == 0 {
            100
        } else {
            usize::try_from(input.page_size).map_err(|_| {
                typed_status(
                    Code::InvalidArgument,
                    api::ErrorCode::InvalidArgument,
                    "page size is invalid",
                    request_id.clone(),
                    false,
                )
            })?
        };
        let page_token = (!input.page_token.is_empty()).then_some(input.page_token);
        let page = self
            .catalog_call(&request_id, move |catalog| {
                catalog.list(page_size, page_token.as_deref())
            })
            .await?;
        Ok(self.response(
            api::ListCollectionsResponse {
                collections: page
                    .collections
                    .into_iter()
                    .map(collection_descriptor)
                    .collect(),
                next_page_token: page.next_page_token.unwrap_or_default(),
                catalog_generation: page.generation,
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn update_collection_expiration(
        &self,
        request: Request<api::UpdateCollectionExpirationRequest>,
    ) -> Result<Response<api::CollectionResponse>, Status> {
        authorize(&request, Role::Admin, "collection.update_expiration")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let expiration = expiration_policy(input.expiration).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::SchemaViolation,
                reason,
                request_id.clone(),
                false,
            )
        })?;
        let descriptor = self
            .catalog_call(&request_id, move |catalog| {
                catalog.update_expiration(
                    &input.name,
                    input.expected_config_version,
                    expiration,
                    &input.idempotency_key,
                )
            })
            .await?;
        Ok(self.response(
            api::CollectionResponse {
                collection: Some(collection_descriptor(descriptor)),
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn delete_collection(
        &self,
        request: Request<api::DeleteCollectionRequest>,
    ) -> Result<Response<api::CollectionOperation>, Status> {
        authorize(&request, Role::Admin, "collection.delete")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let operation = self
            .catalog_call(&request_id, move |catalog| {
                catalog.delete(&input.name, &input.idempotency_key)
            })
            .await?;
        Ok(self.response(
            collection_operation(operation, request_id.clone()),
            &request_id,
        ))
    }

    async fn get_collection_operation(
        &self,
        request: Request<api::GetCollectionOperationRequest>,
    ) -> Result<Response<api::CollectionOperation>, Status> {
        authorize(&request, Role::Admin, "collection.operation.get")?;
        let request_id = self.request_id(&request);
        let operation_id = request.into_inner().operation_id;
        let operation = self
            .catalog_call(&request_id, move |catalog| catalog.operation(&operation_id))
            .await?;
        Ok(self.response(
            collection_operation(operation, request_id.clone()),
            &request_id,
        ))
    }

    async fn get_collection_status(
        &self,
        request: Request<api::GetCollectionStatusRequest>,
    ) -> Result<Response<api::CollectionStatus>, Status> {
        authorize(&request, Role::Admin, "collection.status.get")?;
        let request_id = self.request_id(&request);
        let name = request.into_inner().name;
        let catalog_name = name.clone();
        let status = self
            .catalog_call(&request_id, move |catalog| {
                catalog.collection_status(&catalog_name)
            })
            .await?;
        let storage = self
            .engine_call(&request_id, move |engine| engine.status(&name))
            .await?;
        Ok(self.response(
            api::CollectionStatus {
                collection_id: status.collection_id.to_string(),
                name: status.name,
                ready: status.ready,
                manifest_generation: status.manifest_generation,
                config_version: status.config_version,
                visible_sequence: storage.visible_sequence,
                durable_sequence: storage.durable_sequence,
                mutable_segment_state: format!("mapped-generation-{}", storage.generation),
                index_state: if storage.secondary_quarantined {
                    "secondary-quarantined".to_owned()
                } else {
                    "primary-secondary-ready".to_owned()
                },
                pending_reclamation: status
                    .pending_reclamation
                    .saturating_add(storage.pending_reclamation_files),
                degraded_reason: storage
                    .degraded_reason
                    .or(status.degraded_reason)
                    .unwrap_or_default(),
                expired_documents_cleaned: storage.expired_documents_cleaned,
                sealed_generations: storage.sealed_generations,
                compactions_completed: storage.compactions_completed,
                compaction_bytes_reclaimed: storage.compaction_bytes_reclaimed,
                secondary_quarantined: storage.secondary_quarantined,
                disk_pressure_read_only: storage.disk_pressure_read_only,
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn get_storage_status(
        &self,
        request: Request<api::GetStorageStatusRequest>,
    ) -> Result<Response<api::StorageStatus>, Status> {
        authorize(&request, Role::Admin, "storage.status.get")?;
        let request_id = self.request_id(&request);
        let status = self
            .catalog_call(&request_id, Catalog::storage_status)
            .await?;
        Ok(self.response(
            api::StorageStatus {
                catalog_generation: status.catalog_generation,
                collection_count: status.collection_count,
                mapped_bytes: status.mapped_bytes,
                mapped_file_count: status.mapped_file_count,
                storage_format_version: status.storage_format_version,
                durability_mode: status.durability_mode.to_owned(),
                request_id: request_id.clone(),
                active_manifest_file_bytes: status.active_manifest_file_bytes,
                query_batches_total: self.query_batches_total.load(Ordering::Relaxed),
                batch_queries_total: self.batch_queries_total.load(Ordering::Relaxed),
                batch_query_failures_total: self.batch_query_failures_total.load(Ordering::Relaxed),
                batch_queries_in_flight: self.batch_queries_in_flight.load(Ordering::Relaxed),
            },
            &request_id,
        ))
    }

    async fn start_storage_maintenance(
        &self,
        request: Request<api::StartStorageMaintenanceRequest>,
    ) -> Result<Response<api::StorageMaintenanceOperation>, Status> {
        const MAX_RETAINED_OPERATIONS: usize = 4_096;
        authorize(&request, Role::Admin, "storage.maintenance.start")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let kind = api::StorageMaintenanceKind::try_from(input.kind).map_err(|_| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidArgument,
                "storage maintenance kind is invalid",
                request_id.clone(),
                false,
            )
        })?;
        if kind == api::StorageMaintenanceKind::Unspecified || input.collection.is_empty() {
            return Err(typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidArgument,
                "storage maintenance collection and kind are required",
                request_id,
                false,
            ));
        }
        let collection = input.collection;
        let catalog_collection = collection.clone();
        self.catalog_call(&request_id, move |catalog| catalog.get(&catalog_collection))
            .await?;
        let operation_id = Uuid::new_v4().to_string();
        let operation = api::StorageMaintenanceOperation {
            operation_id: operation_id.clone(),
            collection: collection.clone(),
            kind: kind as i32,
            state: api::OperationState::Pending as i32,
            message: "accepted".to_owned(),
            input_generations: 0,
            output_generations: 0,
            input_bytes: 0,
            output_bytes: 0,
            bytes_reclaimed: 0,
            manifest_generation: 0,
            request_id: request_id.clone(),
        };
        {
            let mut operations = self.maintenance_operations.lock().map_err(|_| {
                typed_status(
                    Code::Internal,
                    api::ErrorCode::Internal,
                    "maintenance operation state unavailable",
                    request_id.clone(),
                    true,
                )
            })?;
            if operations.len() >= MAX_RETAINED_OPERATIONS {
                return Err(typed_status(
                    Code::ResourceExhausted,
                    api::ErrorCode::ResourceExhausted,
                    "maintenance operation history is full",
                    request_id,
                    true,
                ));
            }
            operations.insert(operation_id.clone(), operation.clone());
        }

        let state = self.clone();
        tokio::spawn(async move {
            let permit = match Arc::clone(&state.maintenance_permits).acquire_owned().await {
                Ok(permit) => permit,
                Err(_) => return,
            };
            let engine = Arc::clone(&state.document_engine);
            let target = collection.clone();
            let result = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                match kind {
                    api::StorageMaintenanceKind::Flush => {
                        engine.flush_collection(&target)?;
                        Ok(CompactionReport::default())
                    }
                    api::StorageMaintenanceKind::Compact
                    | api::StorageMaintenanceKind::RebuildSecondary => {
                        engine.compact_collection(&target)
                    }
                    api::StorageMaintenanceKind::Unspecified => {
                        Err(EngineError::Schema("storage maintenance kind"))
                    }
                }
            })
            .await;
            let Ok(mut operations) = state.maintenance_operations.lock() else {
                return;
            };
            let Some(operation) = operations.get_mut(&operation_id) else {
                return;
            };
            match result {
                Ok(Ok(report)) => {
                    operation.state = api::OperationState::Completed as i32;
                    operation.message = "completed".to_owned();
                    operation.input_generations = report.input_generations;
                    operation.output_generations = report.output_generations;
                    operation.input_bytes = report.input_bytes;
                    operation.output_bytes = report.output_bytes;
                    operation.bytes_reclaimed = report.bytes_reclaimed;
                    operation.manifest_generation = report.manifest_generation;
                }
                Ok(Err(error)) => {
                    operation.state = api::OperationState::Failed as i32;
                    operation.message = error.to_string();
                }
                Err(_) => {
                    operation.state = api::OperationState::Failed as i32;
                    operation.message = "maintenance worker failed".to_owned();
                }
            }
        });
        Ok(self.response(operation, &request_id))
    }

    async fn get_storage_maintenance(
        &self,
        request: Request<api::GetStorageMaintenanceRequest>,
    ) -> Result<Response<api::StorageMaintenanceOperation>, Status> {
        authorize(&request, Role::Admin, "storage.maintenance.get")?;
        let request_id = self.request_id(&request);
        let operation_id = request.into_inner().operation_id;
        let mut operation = self
            .maintenance_operations
            .lock()
            .map_err(|_| {
                typed_status(
                    Code::Internal,
                    api::ErrorCode::Internal,
                    "maintenance operation state unavailable",
                    request_id.clone(),
                    true,
                )
            })?
            .get(&operation_id)
            .cloned()
            .ok_or_else(|| {
                typed_status(
                    Code::NotFound,
                    api::ErrorCode::MaintenanceOperationNotFound,
                    "maintenance operation not found",
                    request_id.clone(),
                    false,
                )
            })?;
        operation.request_id.clone_from(&request_id);
        Ok(self.response(operation, &request_id))
    }
}

#[tonic::async_trait]
impl DocumentService for ServiceState {
    type PutDocumentsStream =
        Pin<Box<dyn Stream<Item = Result<api::PutDocumentResult, Status>> + Send + 'static>>;

    async fn put_document(
        &self,
        request: Request<api::PutDocumentRequest>,
    ) -> Result<Response<api::DocumentResponse>, Status> {
        authorize(&request, Role::Writer, "document.put")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let collection = input.collection;
        let document = document_input_json(input.document).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::SchemaViolation,
                reason,
                request_id.clone(),
                false,
            )
        })?;
        let expiration = expiration_input(input.expiration).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidExpiration,
                reason,
                request_id.clone(),
                false,
            )
        })?;
        let stored = self
            .engine_call(&request_id, move |engine| {
                engine.put_json(&collection, &document, expiration)
            })
            .await?;
        info!(
            request_id,
            collection = stored.collection,
            operation = "put_document",
            commit_sequence = stored.metadata.commit_sequence,
            "request_completed"
        );
        Ok(self.response(api_document(stored, request_id.clone()), &request_id))
    }

    async fn put_documents(
        &self,
        request: Request<tonic::Streaming<api::PutDocumentItem>>,
    ) -> Result<Response<Self::PutDocumentsStream>, Status> {
        authorize(&request, Role::Writer, "document.put_stream")?;
        let request_id = self.request_id(&request);
        let mut input = request.into_inner();
        let state = self.clone();
        let output_request_id = request_id.clone();
        let output = async_stream::stream! {
            let mut item_ids = HashSet::new();
            let mut item_id_order = VecDeque::new();
            let mut item_count = 0_usize;
            let mut input_bytes = 0_usize;
            loop {
                let item = match input.message().await {
                    Ok(Some(item)) => item,
                    Ok(None) => break,
                    Err(error) => {
                        yield Err(error);
                        break;
                    }
                };
                item_count = item_count.saturating_add(1);
                input_bytes = input_bytes.saturating_add(item.encoded_len());
                if item_count > state.max_bulk_items || input_bytes > state.max_bulk_bytes {
                    yield Err(typed_status(
                        Code::ResourceExhausted,
                        api::ErrorCode::ResourceExhausted,
                        "bulk stream quota exceeded",
                        output_request_id.clone(),
                        false,
                    ));
                    break;
                }
                let item_id = item.item_id;
                if !valid_correlation_id(&item_id) || !item_ids.insert(item_id.clone()) {
                    yield Ok(api::PutDocumentResult {
                        item_id,
                        document: None,
                        error: Some(api_error_detail(
                            api::ErrorCode::DuplicateItemId,
                            "bulk item ID is invalid or duplicated",
                            &output_request_id,
                            false,
                        )),
                    });
                    continue;
                }
                item_id_order.push_back(item_id.clone());
                if item_id_order.len() > 4_096
                    && let Some(expired) = item_id_order.pop_front()
                {
                    item_ids.remove(&expired);
                }
                let document = match document_input_json(item.document) {
                    Ok(document) => document,
                    Err(reason) => {
                        yield Ok(api::PutDocumentResult {
                            item_id,
                            document: None,
                            error: Some(api_error_detail(
                                api::ErrorCode::SchemaViolation,
                                reason,
                                &output_request_id,
                                false,
                            )),
                        });
                        continue;
                    }
                };
                let expiration = match expiration_input(item.expiration) {
                    Ok(expiration) => expiration,
                    Err(reason) => {
                        yield Ok(api::PutDocumentResult {
                            item_id,
                            document: None,
                            error: Some(api_error_detail(
                                api::ErrorCode::InvalidExpiration,
                                reason,
                                &output_request_id,
                                false,
                            )),
                        });
                        continue;
                    }
                };
                let collection = item.collection;
                let engine = Arc::clone(&state.document_engine);
                let result = tokio::task::spawn_blocking(move || {
                    engine.put_json(&collection, &document, expiration)
                })
                .await;
                match result {
                    Ok(Ok(document)) => yield Ok(api::PutDocumentResult {
                        item_id,
                        document: Some(api_document(document, output_request_id.clone())),
                        error: None,
                    }),
                    Ok(Err(error)) => yield Ok(api::PutDocumentResult {
                        item_id,
                        document: None,
                        error: Some(engine_error_detail(error, &output_request_id)),
                    }),
                    Err(_) => yield Err(typed_status(
                        Code::Internal,
                        api::ErrorCode::Internal,
                        "bulk document worker failed",
                        output_request_id.clone(),
                        false,
                    )),
                }
            }
            info!(
                request_id = output_request_id,
                operation = "put_documents",
                item_count,
                input_bytes,
                "stream_completed"
            );
        };
        Ok(self.response(Box::pin(output), &request_id))
    }

    async fn get_document(
        &self,
        request: Request<api::GetDocumentRequest>,
    ) -> Result<Response<api::DocumentResponse>, Status> {
        authorize(&request, Role::Reader, "document.get")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let collection = input.collection;
        let key = primary_key(input.key).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidArgument,
                reason,
                request_id.clone(),
                false,
            )
        })?;
        let fields = input.fields;
        let document = self
            .engine_call(&request_id, move |engine| {
                engine.get(&collection, &key, &fields)
            })
            .await?;
        Ok(self.response(api_document(document, request_id.clone()), &request_id))
    }

    async fn batch_get_documents(
        &self,
        request: Request<api::BatchGetDocumentsRequest>,
    ) -> Result<Response<api::BatchGetDocumentsResponse>, Status> {
        authorize(&request, Role::Reader, "document.batch_get")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        if input.items.is_empty() || input.items.len() > srotara_engine::MAX_BATCH_ITEMS {
            return Err(typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidBatch,
                "batch item count is invalid",
                request_id,
                false,
            ));
        }
        let mut ids = HashSet::with_capacity(input.items.len());
        let mut item_ids = Vec::with_capacity(input.items.len());
        let mut keys = Vec::with_capacity(input.items.len());
        for item in input.items {
            if !valid_correlation_id(&item.item_id) || !ids.insert(item.item_id.clone()) {
                return Err(typed_status(
                    Code::InvalidArgument,
                    api::ErrorCode::InvalidBatch,
                    "batch item IDs must be unique and bounded",
                    request_id,
                    false,
                ));
            }
            item_ids.push(item.item_id);
            keys.push(primary_key(item.key).map_err(|reason| {
                typed_status(
                    Code::InvalidArgument,
                    api::ErrorCode::InvalidArgument,
                    reason,
                    request_id.clone(),
                    false,
                )
            })?);
        }
        let collection = input.collection;
        let fields = input.fields;
        let results = self
            .engine_call(&request_id, move |engine| {
                engine.batch_get(&collection, &keys, &fields)
            })
            .await?;
        let results = item_ids
            .into_iter()
            .zip(results)
            .map(|(item_id, result)| match result {
                Ok(document) => api::BatchGetDocumentResult {
                    item_id,
                    document: Some(api_document(document, request_id.clone())),
                    error: None,
                },
                Err(error) => api::BatchGetDocumentResult {
                    item_id,
                    document: None,
                    error: Some(engine_error_detail(error, &request_id)),
                },
            })
            .collect();
        Ok(self.response(
            api::BatchGetDocumentsResponse {
                results,
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn delete_document(
        &self,
        request: Request<api::DeleteDocumentRequest>,
    ) -> Result<Response<api::DeleteDocumentResponse>, Status> {
        authorize(&request, Role::Writer, "document.delete")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let collection = input.collection;
        let key = primary_key(input.key).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidArgument,
                reason,
                request_id.clone(),
                false,
            )
        })?;
        let result = self
            .engine_call(&request_id, move |engine| engine.delete(&collection, &key))
            .await?;
        Ok(self.response(
            api::DeleteDocumentResponse {
                deleted: result.is_some(),
                metadata: result.map(api_document_metadata),
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }
}

#[tonic::async_trait]
impl QueryService for ServiceState {
    type ExecuteQueryBatchStream =
        Pin<Box<dyn Stream<Item = Result<api::QueryBatchResponse, Status>> + Send + 'static>>;

    #[allow(deprecated)]
    async fn execute_query(
        &self,
        request: Request<api::ExecuteQueryRequest>,
    ) -> Result<Response<api::QueryResponse>, Status> {
        authorize(&request, Role::Reader, "query.execute")?;
        let request_id = self.request_id(&request);
        let prepared = prepare_query(request.into_inner()).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidArgument,
                reason,
                request_id.clone(),
                false,
            )
        })?;
        let include_explain = prepared.include_explain;
        let result = self
            .engine_call(&request_id, move |engine| {
                execute_prepared_query(engine, prepared)
            })
            .await?;
        Ok(self.response(
            query_response(result, include_explain, &request_id),
            &request_id,
        ))
    }

    #[allow(deprecated)]
    async fn execute_query_batch(
        &self,
        request: Request<api::ExecuteQueryBatchRequest>,
    ) -> Result<Response<Self::ExecuteQueryBatchStream>, Status> {
        authorize(&request, Role::Reader, "query.execute_batch")?;
        let request_id = self.request_id(&request);
        let request = request.into_inner();
        validate_batch_request(&request, &self.query_config, &request_id)?;
        let parallelism = if request.max_parallelism == 0 {
            self.query_config.max_batch_parallelism
        } else {
            usize::try_from(request.max_parallelism).unwrap_or(usize::MAX)
        };
        self.query_batches_total.fetch_add(1, Ordering::Relaxed);
        self.batch_queries_total.fetch_add(
            u64::try_from(request.queries.len()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        let (sender, receiver) = mpsc::channel::<Result<api::QueryBatchResponse, Status>>(
            self.query_config.response_channel_capacity,
        );
        let scheduler = BatchScheduler {
            batch_id: request.batch_id,
            request_id: request_id.clone(),
            pending: request.queries.into(),
            parallelism,
            chunk_documents: self.query_config.response_chunk_documents,
            default_timeout_ms: self.query_config.default_item_timeout_ms,
            engine: Arc::clone(&self.document_engine),
            global_permits: Arc::clone(&self.batch_permits),
            failures: Arc::clone(&self.batch_query_failures_total),
            in_flight: Arc::clone(&self.batch_queries_in_flight),
            sender,
        };
        tokio::spawn(scheduler.run());
        Ok(self.response(
            Box::pin(ReceiverStream::new(receiver)) as Self::ExecuteQueryBatchStream,
            &request_id,
        ))
    }
}

#[derive(Debug)]
struct PreparedQuery {
    collection: String,
    expression: Expression,
    projection: Vec<String>,
    limit: usize,
    include_explain: bool,
    cursor: Option<String>,
}

#[allow(deprecated)]
fn prepare_query(request: api::ExecuteQueryRequest) -> Result<PreparedQuery, &'static str> {
    if !request.query.is_empty() {
        return Err("legacy opaque query bytes are unsupported");
    }
    Ok(PreparedQuery {
        collection: request.collection,
        expression: query_expression(request.expression)?,
        projection: request.fields,
        limit: if request.limit == 0 {
            100
        } else {
            usize::try_from(request.limit).unwrap_or(usize::MAX)
        },
        include_explain: request.explain,
        cursor: (!request.cursor.is_empty()).then_some(request.cursor),
    })
}

fn execute_prepared_query(
    engine: &DocumentEngine,
    query: PreparedQuery,
) -> Result<QueryResult, EngineError> {
    engine.query_page(
        &query.collection,
        &query.expression,
        &query.projection,
        query.limit,
        query.cursor.as_deref(),
    )
}

fn query_response(
    result: QueryResult,
    include_explain: bool,
    request_id: &str,
) -> api::QueryResponse {
    api::QueryResponse {
        documents: result
            .documents
            .into_iter()
            .map(|document| document.json)
            .collect(),
        explain: include_explain.then(|| api_query_explain(result.explain)),
        request_id: request_id.to_owned(),
        next_cursor: result.next_cursor.unwrap_or_default(),
    }
}

fn api_query_explain(explain: srotara_engine::QueryExplain) -> api::QueryExplain {
    api::QueryExplain {
        candidate_documents: explain.candidate_documents,
        validated_documents: explain.validated_documents,
        returned_documents: explain.returned_documents,
        immutable_posting_lookups: explain.immutable_posting_lookups,
        mutable_records_scanned: explain.mutable_records_scanned,
        mapped_index_bytes: explain.mapped_index_bytes,
        plan: explain.plan,
    }
}

fn validate_batch_request(
    request: &api::ExecuteQueryBatchRequest,
    config: &QueryConfig,
    request_id: &str,
) -> Result<(), Status> {
    if !valid_correlation_id(&request.batch_id)
        || request.queries.is_empty()
        || request.queries.len() > config.max_batch_queries
        || usize::try_from(request.max_parallelism).unwrap_or(usize::MAX)
            > config.max_batch_parallelism
    {
        return Err(typed_status(
            Code::InvalidArgument,
            api::ErrorCode::InvalidBatch,
            "query batch identity, size, or parallelism is invalid",
            request_id.to_owned(),
            false,
        ));
    }
    let mut query_ids = HashSet::new();
    let mut deduplication_keys = HashSet::new();
    for item in &request.queries {
        if !valid_correlation_id(&item.query_id)
            || !valid_correlation_id(&item.deduplication_key)
            || !query_ids.insert(item.query_id.as_str())
            || !deduplication_keys.insert(item.deduplication_key.as_str())
            || item.timeout_ms > 300_000
        {
            return Err(typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidBatch,
                "query IDs, deduplication keys, or timeouts are invalid",
                request_id.to_owned(),
                false,
            ));
        }
    }
    Ok(())
}

#[derive(Debug)]
struct BatchScheduler {
    batch_id: String,
    request_id: String,
    pending: VecDeque<api::QueryBatchItem>,
    parallelism: usize,
    chunk_documents: usize,
    default_timeout_ms: u64,
    engine: Arc<DocumentEngine>,
    global_permits: Arc<Semaphore>,
    failures: Arc<AtomicU64>,
    in_flight: Arc<AtomicU64>,
    sender: mpsc::Sender<Result<api::QueryBatchResponse, Status>>,
}

impl BatchScheduler {
    async fn run(mut self) {
        let mut tasks = JoinSet::new();
        loop {
            while tasks.len() < self.parallelism {
                let Some(item) = self.pending.pop_front() else {
                    break;
                };
                let engine = Arc::clone(&self.engine);
                let global_permits = Arc::clone(&self.global_permits);
                let in_flight = Arc::clone(&self.in_flight);
                let sender = self.sender.clone();
                let batch_id = self.batch_id.clone();
                let request_id = self.request_id.clone();
                let chunk_documents = self.chunk_documents;
                let default_timeout_ms = self.default_timeout_ms;
                tasks.spawn(async move {
                    let result =
                        run_batch_item(engine, global_permits, in_flight, item, default_timeout_ms)
                            .await;
                    let failed = result.result.is_err();
                    let delivered =
                        send_batch_result(&sender, &batch_id, &request_id, chunk_documents, result)
                            .await
                            .is_ok();
                    (failed, delivered)
                });
            }
            let Some(joined) = tasks.join_next().await else {
                break;
            };
            let (failed, delivered) = match joined {
                Ok(result) => result,
                Err(_) => {
                    let _ = self
                        .sender
                        .send(Err(typed_status(
                            Code::Internal,
                            api::ErrorCode::Internal,
                            "query batch worker failed",
                            self.request_id.clone(),
                            true,
                        )))
                        .await;
                    tasks.abort_all();
                    break;
                }
            };
            if failed {
                self.failures.fetch_add(1, Ordering::Relaxed);
            }
            if !delivered {
                tasks.abort_all();
                break;
            }
        }
    }
}

#[derive(Debug)]
struct BatchItemResult {
    query_id: String,
    deduplication_key: String,
    fingerprint: Vec<u8>,
    include_explain: bool,
    result: Result<QueryResult, api::ErrorDetail>,
}

async fn run_batch_item(
    engine: Arc<DocumentEngine>,
    permits: Arc<Semaphore>,
    in_flight: Arc<AtomicU64>,
    item: api::QueryBatchItem,
    default_timeout_ms: u64,
) -> BatchItemResult {
    let fingerprint = Sha256::digest(
        item.query
            .as_ref()
            .map_or_else(Vec::new, Message::encode_to_vec),
    )
    .to_vec();
    let query_id = item.query_id;
    let deduplication_key = item.deduplication_key;
    let timeout_ms = if item.timeout_ms == 0 {
        default_timeout_ms
    } else {
        item.timeout_ms
    };
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    let Some(request) = item.query else {
        return invalid_batch_item(
            query_id,
            deduplication_key,
            fingerprint,
            "query request is required",
        );
    };
    let prepared = match prepare_query(request) {
        Ok(query) => query,
        Err(reason) => {
            return invalid_batch_item(query_id, deduplication_key, fingerprint, reason);
        }
    };
    let include_explain = prepared.include_explain;
    let permit = match timeout_at(deadline, permits.acquire_owned()).await {
        Ok(Ok(permit)) => permit,
        Ok(Err(_)) => {
            return internal_batch_item(query_id, deduplication_key, fingerprint);
        }
        Err(_) => {
            return timeout_batch_item(query_id, deduplication_key, fingerprint);
        }
    };
    in_flight.fetch_add(1, Ordering::Relaxed);
    let in_flight_guard = InFlightGuard(in_flight);
    let operation = tokio::task::spawn_blocking(move || {
        let _in_flight = in_flight_guard;
        let _permit = permit;
        execute_prepared_query(&engine, prepared)
    });
    let result = match timeout_at(deadline, operation).await {
        Ok(Ok(result)) => result.map_err(|error| engine_error_detail(error, &query_id)),
        Ok(Err(_)) => Err(api_error_detail(
            api::ErrorCode::Internal,
            "query worker failed",
            &query_id,
            true,
        )),
        Err(_) => Err(api_error_detail(
            api::ErrorCode::DeadlineExceeded,
            "query item deadline exceeded",
            &query_id,
            true,
        )),
    };
    BatchItemResult {
        query_id,
        deduplication_key,
        fingerprint,
        include_explain,
        result,
    }
}

#[derive(Debug)]
struct InFlightGuard(Arc<AtomicU64>);

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

fn invalid_batch_item(
    query_id: String,
    deduplication_key: String,
    fingerprint: Vec<u8>,
    reason: &'static str,
) -> BatchItemResult {
    BatchItemResult {
        result: Err(api_error_detail(
            api::ErrorCode::InvalidArgument,
            reason,
            &query_id,
            false,
        )),
        query_id,
        deduplication_key,
        fingerprint,
        include_explain: false,
    }
}

fn timeout_batch_item(
    query_id: String,
    deduplication_key: String,
    fingerprint: Vec<u8>,
) -> BatchItemResult {
    BatchItemResult {
        result: Err(api_error_detail(
            api::ErrorCode::DeadlineExceeded,
            "query item deadline exceeded",
            &query_id,
            true,
        )),
        query_id,
        deduplication_key,
        fingerprint,
        include_explain: false,
    }
}

fn internal_batch_item(
    query_id: String,
    deduplication_key: String,
    fingerprint: Vec<u8>,
) -> BatchItemResult {
    BatchItemResult {
        result: Err(api_error_detail(
            api::ErrorCode::Internal,
            "query scheduler is unavailable",
            &query_id,
            true,
        )),
        query_id,
        deduplication_key,
        fingerprint,
        include_explain: false,
    }
}

async fn send_batch_result(
    sender: &mpsc::Sender<Result<api::QueryBatchResponse, Status>>,
    batch_id: &str,
    request_id: &str,
    chunk_documents: usize,
    item: BatchItemResult,
) -> Result<(), ()> {
    let BatchItemResult {
        query_id,
        deduplication_key,
        fingerprint,
        include_explain,
        result,
    } = item;
    match result {
        Err(error) => sender
            .send(Ok(api::QueryBatchResponse {
                batch_id: batch_id.to_owned(),
                query_id,
                chunk_sequence: 0,
                response: None,
                error: Some(error),
                completed: true,
                deduplication_key,
                query_fingerprint: fingerprint,
                request_id: request_id.to_owned(),
            }))
            .await
            .map_err(|_| ()),
        Ok(result) => {
            let QueryResult {
                documents,
                explain,
                next_cursor,
            } = result;
            let mut documents = documents
                .into_iter()
                .map(|document| document.json)
                .collect::<VecDeque<_>>();
            let total_chunks = documents.len().max(1).div_ceil(chunk_documents);
            for sequence in 0..total_chunks {
                let take = chunk_documents.min(documents.len());
                let chunk = documents.drain(..take).collect();
                let completed = sequence + 1 == total_chunks;
                sender
                    .send(Ok(api::QueryBatchResponse {
                        batch_id: batch_id.to_owned(),
                        query_id: query_id.clone(),
                        chunk_sequence: u32::try_from(sequence).unwrap_or(u32::MAX),
                        response: Some(api::QueryResponse {
                            documents: chunk,
                            explain: (completed && include_explain)
                                .then(|| api_query_explain(explain.clone())),
                            request_id: request_id.to_owned(),
                            next_cursor: completed
                                .then(|| next_cursor.clone())
                                .flatten()
                                .unwrap_or_default(),
                        }),
                        error: None,
                        completed,
                        deduplication_key: deduplication_key.clone(),
                        query_fingerprint: fingerprint.clone(),
                        request_id: request_id.to_owned(),
                    }))
                    .await
                    .map_err(|_| ())?;
                tokio::task::yield_now().await;
            }
            Ok(())
        }
    }
}

fn query_expression(input: Option<api::QueryExpression>) -> Result<Expression, &'static str> {
    let node = input
        .and_then(|expression| expression.node)
        .ok_or("query expression is required")?;
    Ok(match node {
        api::query_expression::Node::Equals(predicate) => Expression::Equals {
            field: predicate.field,
            value: query_value(predicate.value)?,
        },
        api::query_expression::Node::Range(predicate) => Expression::Range {
            field: predicate.field,
            lower: query_bound(predicate.lower)?,
            upper: query_bound(predicate.upper)?,
        },
        api::query_expression::Node::Residual(predicate) => Expression::Residual {
            field: predicate.field,
            operator: match api::ComparisonOperator::try_from(predicate.operator)
                .map_err(|_| "residual comparison operator is invalid")?
            {
                api::ComparisonOperator::Eq => ComparisonOperator::Eq,
                api::ComparisonOperator::Ne => ComparisonOperator::Ne,
                api::ComparisonOperator::Lt => ComparisonOperator::Lt,
                api::ComparisonOperator::Le => ComparisonOperator::Le,
                api::ComparisonOperator::Gt => ComparisonOperator::Gt,
                api::ComparisonOperator::Ge => ComparisonOperator::Ge,
                api::ComparisonOperator::Unspecified => {
                    return Err("residual comparison operator is required");
                }
            },
            value: query_value(predicate.value)?,
        },
        api::query_expression::Node::And(group) => Expression::And(
            group
                .children
                .into_iter()
                .map(|child| query_expression(Some(child)))
                .collect::<Result<_, _>>()?,
        ),
        api::query_expression::Node::Or(group) => Expression::Or(
            group
                .children
                .into_iter()
                .map(|child| query_expression(Some(child)))
                .collect::<Result<_, _>>()?,
        ),
        api::query_expression::Node::Not(group) => {
            Expression::Not(Box::new(query_expression(group.child.map(|child| *child))?))
        }
    })
}

fn query_bound(input: Option<api::QueryBound>) -> Result<Option<QueryBound>, &'static str> {
    input
        .map(|bound| {
            Ok(QueryBound {
                value: query_value(bound.value)?,
                inclusive: bound.inclusive,
            })
        })
        .transpose()
}

fn query_value(input: Option<api::FieldValue>) -> Result<QueryValue, &'static str> {
    let kind = input
        .and_then(|value| value.kind)
        .ok_or("query equality value is required")?;
    Ok(match kind {
        api::field_value::Kind::NullValue(value)
            if api::NullValue::try_from(value).ok() == Some(api::NullValue::Null) =>
        {
            QueryValue::Null
        }
        api::field_value::Kind::StringValue(value) => QueryValue::String(value),
        api::field_value::Kind::Int64Value(value) => QueryValue::Int64(value),
        api::field_value::Kind::Float64Value(value) => QueryValue::Float64(value),
        api::field_value::Kind::DecimalValue(value) => QueryValue::Decimal(value),
        api::field_value::Kind::DateValue(value) => QueryValue::Date(value),
        api::field_value::Kind::TimestampValue(value) => QueryValue::Timestamp(value),
        api::field_value::Kind::BooleanValue(value) => QueryValue::Boolean(value),
        api::field_value::Kind::BytesValue(value) => QueryValue::Bytes(value),
        _ => return Err("query equality requires one scalar or null value"),
    })
}

fn collection_definition(
    input: Option<api::CollectionDefinition>,
) -> Result<catalog::CollectionDefinition, &'static str> {
    let input = input.ok_or("collection definition is required")?;
    let fields = input
        .fields
        .into_iter()
        .map(field_definition)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(catalog::CollectionDefinition {
        name: input.name,
        schema_version: if input.schema_version == 0 {
            1
        } else {
            input.schema_version
        },
        expiration: expiration_policy(input.expiration)?,
        fields,
    })
}

fn document_input_json(input: Option<api::DocumentInput>) -> Result<Vec<u8>, &'static str> {
    let representation = input
        .and_then(|input| input.representation)
        .ok_or("document representation is required")?;
    match representation {
        api::document_input::Representation::Json(bytes) => {
            if bytes.is_empty() {
                Err("JSON document is empty")
            } else {
                Ok(bytes)
            }
        }
        api::document_input::Representation::Typed(document) => {
            let mut object = Map::new();
            for field in document.fields {
                if field.name.is_empty() || object.contains_key(&field.name) {
                    return Err("typed field name is empty or duplicated");
                }
                object.insert(field.name, typed_value(field.value)?);
            }
            serde_json::to_vec(&Value::Object(object))
                .map_err(|_| "typed document could not be serialized")
        }
    }
}

fn typed_value(input: Option<api::FieldValue>) -> Result<Value, &'static str> {
    let kind = input
        .and_then(|input| input.kind)
        .ok_or("typed field value is required")?;
    Ok(match kind {
        api::field_value::Kind::NullValue(value) => {
            if api::NullValue::try_from(value).ok() != Some(api::NullValue::Null) {
                return Err("null field value is invalid");
            }
            Value::Null
        }
        api::field_value::Kind::StringValue(value)
        | api::field_value::Kind::DecimalValue(value)
        | api::field_value::Kind::DateValue(value)
        | api::field_value::Kind::TimestampValue(value) => Value::String(value),
        api::field_value::Kind::Int64Value(value) => Value::Number(Number::from(value)),
        api::field_value::Kind::Float64Value(value) => float_value(value),
        api::field_value::Kind::BooleanValue(value) => Value::Bool(value),
        api::field_value::Kind::BytesValue(value) => Value::String(BASE64.encode(value)),
        api::field_value::Kind::StringArray(values) => {
            Value::Array(values.values.into_iter().map(Value::String).collect())
        }
        api::field_value::Kind::Int64Array(values) => Value::Array(
            values
                .values
                .into_iter()
                .map(|value| Value::Number(Number::from(value)))
                .collect(),
        ),
        api::field_value::Kind::Float64Array(values) => {
            Value::Array(values.values.into_iter().map(float_value).collect())
        }
        api::field_value::Kind::DecimalArray(values) => {
            Value::Array(values.values.into_iter().map(Value::String).collect())
        }
        api::field_value::Kind::DateArray(values) => {
            Value::Array(values.values.into_iter().map(Value::String).collect())
        }
        api::field_value::Kind::TimestampArray(values) => {
            Value::Array(values.values.into_iter().map(Value::String).collect())
        }
        api::field_value::Kind::BooleanArray(values) => {
            Value::Array(values.values.into_iter().map(Value::Bool).collect())
        }
        api::field_value::Kind::BytesArray(values) => Value::Array(
            values
                .values
                .into_iter()
                .map(|value| Value::String(BASE64.encode(value)))
                .collect(),
        ),
    })
}

fn float_value(value: f64) -> Value {
    Number::from_f64(value).map_or_else(
        || {
            Value::String(if value.is_nan() {
                "NaN".to_owned()
            } else if value.is_sign_positive() {
                "Infinity".to_owned()
            } else {
                "-Infinity".to_owned()
            })
        },
        Value::Number,
    )
}

fn expiration_input(
    input: Option<api::DocumentExpiration>,
) -> Result<ExpirationInput, &'static str> {
    match input.and_then(|input| input.expiration) {
        None => Ok(ExpirationInput::Default),
        Some(api::document_expiration::Expiration::TtlSeconds(value)) if value > 0 => {
            Ok(ExpirationInput::TtlSeconds(value))
        }
        Some(api::document_expiration::Expiration::ExpireAtUtcMicros(value)) => {
            Ok(ExpirationInput::ExpireAtUtcMicros(value))
        }
        Some(api::document_expiration::Expiration::TtlSeconds(_)) => {
            Err("document TTL must be positive")
        }
    }
}

fn primary_key(input: Option<api::PrimaryKey>) -> Result<PrimaryKey, &'static str> {
    match input.and_then(|input| input.value) {
        Some(api::primary_key::Value::StringValue(value)) if !value.is_empty() => {
            Ok(PrimaryKey::String(value))
        }
        Some(api::primary_key::Value::Int64Value(value)) => Ok(PrimaryKey::Int64(value)),
        Some(api::primary_key::Value::BytesValue(value)) if !value.is_empty() => {
            Ok(PrimaryKey::Bytes(value))
        }
        _ => Err("primary key is required and must be non-empty"),
    }
}

fn api_document(document: Document, request_id: String) -> api::DocumentResponse {
    api::DocumentResponse {
        collection: document.collection,
        document_json: document.json,
        metadata: Some(api_document_metadata(document.metadata)),
        request_id,
    }
}

fn api_document_metadata(metadata: DocumentMetadata) -> api::DocumentMetadata {
    api::DocumentMetadata {
        document_id: metadata.document_id,
        document_version: metadata.document_version,
        commit_sequence: metadata.commit_sequence,
        effective_expiration_utc_micros: metadata
            .effective_expiration_utc_micros
            .unwrap_or(i64::MAX),
        visible_sequence: metadata.visible_sequence,
        durable_sequence: metadata.durable_sequence,
        replaced: metadata.replaced,
    }
}

fn engine_status(error: EngineError, request_id: &str) -> Status {
    let (grpc_code, error_code, reason, retryable) = engine_error_classification(&error);
    typed_status(
        grpc_code,
        error_code,
        reason,
        request_id.to_owned(),
        retryable,
    )
}

fn engine_error_detail(error: EngineError, request_id: &str) -> api::ErrorDetail {
    let (_, code, reason, retryable) = engine_error_classification(&error);
    api_error_detail(code, reason, request_id, retryable)
}

fn engine_error_classification(error: &EngineError) -> (Code, api::ErrorCode, &'static str, bool) {
    match error {
        EngineError::CollectionNotFound => (
            Code::NotFound,
            api::ErrorCode::CollectionNotFound,
            "collection not found",
            false,
        ),
        EngineError::DocumentNotFound => (
            Code::NotFound,
            api::ErrorCode::DocumentNotFound,
            "document not found",
            false,
        ),
        EngineError::Schema(_) | EngineError::Query(_) => (
            Code::InvalidArgument,
            api::ErrorCode::SchemaViolation,
            "document schema validation failed",
            false,
        ),
        EngineError::CursorInvalid => (
            Code::InvalidArgument,
            api::ErrorCode::CursorInvalid,
            "query cursor is invalid",
            false,
        ),
        EngineError::TypeMismatch(_) => (
            Code::InvalidArgument,
            api::ErrorCode::TypeMismatch,
            "document field type mismatch",
            false,
        ),
        EngineError::InvalidExpiration => (
            Code::InvalidArgument,
            api::ErrorCode::InvalidExpiration,
            "document expiration is invalid",
            false,
        ),
        EngineError::ResourceExhausted => (
            Code::ResourceExhausted,
            api::ErrorCode::ResourceExhausted,
            "document mutable storage is at capacity",
            true,
        ),
        EngineError::FlushFailed => (
            Code::Unavailable,
            api::ErrorCode::FlushFailed,
            "document background flush failed",
            true,
        ),
        EngineError::DiskFull => (
            Code::ResourceExhausted,
            api::ErrorCode::DiskFull,
            "configured disk headroom is exhausted",
            true,
        ),
        EngineError::Primary(_)
        | EngineError::Equality(_)
        | EngineError::Range(_)
        | EngineError::Recovery(_)
        | EngineError::Record(_)
        | EngineError::RecordSegment(_)
        | EngineError::Storage(_) => (
            Code::DataLoss,
            api::ErrorCode::StorageCorruption,
            "document storage validation failed",
            false,
        ),
        EngineError::Catalog(error) => match error {
            CatalogError::NotFound => (
                Code::NotFound,
                api::ErrorCode::CollectionNotFound,
                "collection not found",
                false,
            ),
            _ => (
                Code::Internal,
                api::ErrorCode::Internal,
                "catalog operation failed",
                true,
            ),
        },
        EngineError::Io(_) | EngineError::Poisoned => (
            Code::Internal,
            api::ErrorCode::Internal,
            "document storage operation failed",
            true,
        ),
    }
}

fn api_error_detail(
    code: api::ErrorCode,
    reason: &str,
    request_id: &str,
    retryable: bool,
) -> api::ErrorDetail {
    api::ErrorDetail {
        code: code as i32,
        reason: reason.to_owned(),
        request_id: request_id.to_owned(),
        retryable,
    }
}

fn field_definition(input: api::FieldDefinition) -> Result<catalog::FieldDefinition, &'static str> {
    let value_type =
        match api::ValueType::try_from(input.value_type).map_err(|_| "value type is invalid")? {
            api::ValueType::String => catalog::ValueType::String,
            api::ValueType::Int64 => catalog::ValueType::Int64,
            api::ValueType::Float64 => catalog::ValueType::Float64,
            api::ValueType::Decimal => catalog::ValueType::Decimal,
            api::ValueType::Date => catalog::ValueType::Date,
            api::ValueType::Timestamp => catalog::ValueType::Timestamp,
            api::ValueType::Boolean => catalog::ValueType::Boolean,
            api::ValueType::Bytes => catalog::ValueType::Bytes,
            api::ValueType::Unspecified => return Err("value type is required"),
        };
    let cardinality = match api::Cardinality::try_from(input.cardinality)
        .map_err(|_| "cardinality is invalid")?
    {
        api::Cardinality::Unspecified | api::Cardinality::Scalar => catalog::Cardinality::Scalar,
        api::Cardinality::Array => catalog::Cardinality::Array,
    };
    let index = input
        .index
        .map(|definition| {
            let index_type = match api::IndexType::try_from(definition.r#type)
                .map_err(|_| "index type is invalid")?
            {
                api::IndexType::String => catalog::IndexType::String,
                api::IndexType::Numeric => catalog::IndexType::Numeric,
                api::IndexType::Date => catalog::IndexType::Date,
                api::IndexType::Timestamp => catalog::IndexType::Timestamp,
                api::IndexType::Unspecified => return Err("index type is required"),
            };
            Ok(catalog::IndexDefinition { index_type })
        })
        .transpose()?;
    Ok(catalog::FieldDefinition {
        name: input.name,
        value_type,
        cardinality,
        key: input.key,
        index,
        nullable: input.nullable,
        precision: input
            .precision
            .map(|value| u16::try_from(value).map_err(|_| "decimal precision is too large"))
            .transpose()?,
        scale: input
            .scale
            .map(|value| u16::try_from(value).map_err(|_| "decimal scale is too large"))
            .transpose()?,
    })
}

fn expiration_policy(
    input: Option<api::ExpirationPolicy>,
) -> Result<catalog::ExpirationPolicy, &'static str> {
    let Some(input) = input else {
        return Ok(catalog::ExpirationPolicy::default());
    };
    let document_override = match api::DocumentOverride::try_from(input.document_override)
        .map_err(|_| "document override policy is invalid")?
    {
        api::DocumentOverride::Unspecified | api::DocumentOverride::Deny => {
            catalog::DocumentOverride::Deny
        }
        api::DocumentOverride::ShortenOnly => catalog::DocumentOverride::ShortenOnly,
        api::DocumentOverride::Any => catalog::DocumentOverride::Any,
    };
    Ok(catalog::ExpirationPolicy {
        default_ttl_seconds: input.default_ttl_seconds,
        max_ttl_seconds: input.max_ttl_seconds,
        document_override,
    })
}

fn collection_descriptor(input: catalog::CollectionDescriptor) -> api::CollectionDescriptor {
    api::CollectionDescriptor {
        collection_id: input.collection_id.to_string(),
        name: input.name,
        schema_version: input.schema.version,
        schema_fingerprint: input.schema.fingerprint.to_vec(),
        fields: input
            .schema
            .fields
            .into_iter()
            .map(|field| api::NormalizedField {
                field_id: u32::from(field.field_id),
                name: field.name,
                value_type: api_value_type(field.value_type) as i32,
                cardinality: api_cardinality(field.cardinality) as i32,
                key: field.key,
                index_type: field
                    .index
                    .map_or(api::IndexType::Unspecified, api_index_type)
                    as i32,
                indexed: field.index.is_some(),
                nullable: field.nullable,
                precision: field.precision.map(u32::from),
                scale: field.scale.map(u32::from),
            })
            .collect(),
        config_version: input.config_version,
        expiration: Some(api_expiration(input.expiration)),
        manifest_generation: input.manifest_generation,
    }
}

fn api_value_type(value: catalog::ValueType) -> api::ValueType {
    match value {
        catalog::ValueType::String => api::ValueType::String,
        catalog::ValueType::Int64 => api::ValueType::Int64,
        catalog::ValueType::Float64 => api::ValueType::Float64,
        catalog::ValueType::Decimal => api::ValueType::Decimal,
        catalog::ValueType::Date => api::ValueType::Date,
        catalog::ValueType::Timestamp => api::ValueType::Timestamp,
        catalog::ValueType::Boolean => api::ValueType::Boolean,
        catalog::ValueType::Bytes => api::ValueType::Bytes,
    }
}

fn api_cardinality(value: catalog::Cardinality) -> api::Cardinality {
    match value {
        catalog::Cardinality::Scalar => api::Cardinality::Scalar,
        catalog::Cardinality::Array => api::Cardinality::Array,
    }
}

fn api_index_type(value: catalog::IndexType) -> api::IndexType {
    match value {
        catalog::IndexType::String => api::IndexType::String,
        catalog::IndexType::Numeric => api::IndexType::Numeric,
        catalog::IndexType::Date => api::IndexType::Date,
        catalog::IndexType::Timestamp => api::IndexType::Timestamp,
    }
}

fn api_expiration(value: catalog::ExpirationPolicy) -> api::ExpirationPolicy {
    let document_override = match value.document_override {
        catalog::DocumentOverride::Deny => api::DocumentOverride::Deny,
        catalog::DocumentOverride::ShortenOnly => api::DocumentOverride::ShortenOnly,
        catalog::DocumentOverride::Any => api::DocumentOverride::Any,
    };
    api::ExpirationPolicy {
        default_ttl_seconds: value.default_ttl_seconds,
        max_ttl_seconds: value.max_ttl_seconds,
        document_override: document_override as i32,
    }
}

fn collection_operation(
    value: catalog::CollectionOperation,
    request_id: String,
) -> api::CollectionOperation {
    let state = match value.state {
        catalog::OperationState::Pending => api::OperationState::Pending,
        catalog::OperationState::Completed => api::OperationState::Completed,
        catalog::OperationState::PendingReclamation => api::OperationState::PendingReclamation,
        catalog::OperationState::Failed => api::OperationState::Failed,
    };
    api::CollectionOperation {
        operation_id: value.operation_id,
        state: state as i32,
        collection_name: value.collection_name,
        message: value.message,
        request_id,
    }
}

fn catalog_status(error: CatalogError, request_id: &str) -> Status {
    let (grpc_code, error_code, reason, retryable) = match error {
        CatalogError::Schema(SchemaError::InvalidPrimaryKey) => (
            Code::InvalidArgument,
            api::ErrorCode::InvalidPrimaryKeyType,
            "invalid primary key definition",
            false,
        ),
        CatalogError::Schema(_) => (
            Code::InvalidArgument,
            api::ErrorCode::SchemaViolation,
            "collection schema validation failed",
            false,
        ),
        CatalogError::AlreadyExists => (
            Code::AlreadyExists,
            api::ErrorCode::CollectionAlreadyExists,
            "collection already exists",
            false,
        ),
        CatalogError::NotFound => (
            Code::NotFound,
            api::ErrorCode::CollectionNotFound,
            "collection or operation not found",
            false,
        ),
        CatalogError::ConfigVersionConflict => (
            Code::Aborted,
            api::ErrorCode::ConfigVersionConflict,
            "collection configuration version conflict",
            true,
        ),
        CatalogError::IdempotencyConflict => (
            Code::AlreadyExists,
            api::ErrorCode::IdempotencyConflict,
            "idempotency key was already used for another mutation",
            false,
        ),
        CatalogError::InvalidPageToken => (
            Code::InvalidArgument,
            api::ErrorCode::PageTokenInvalid,
            "invalid or stale page token",
            false,
        ),
        CatalogError::InvalidPageSize | CatalogError::InvalidIdempotencyKey => (
            Code::InvalidArgument,
            api::ErrorCode::InvalidArgument,
            "collection request is invalid",
            false,
        ),
        CatalogError::Format(_) => (
            Code::DataLoss,
            api::ErrorCode::StorageCorruption,
            "catalog storage validation failed",
            false,
        ),
        CatalogError::Io(_) | CatalogError::Poisoned => (
            Code::Internal,
            api::ErrorCode::Internal,
            "catalog operation failed",
            true,
        ),
    };
    typed_status(
        grpc_code,
        error_code,
        reason,
        request_id.to_owned(),
        retryable,
    )
}

fn typed_status(
    grpc_code: Code,
    error_code: api::ErrorCode,
    reason: &'static str,
    request_id: String,
    retryable: bool,
) -> Status {
    let detail = api::ErrorDetail {
        code: error_code.into(),
        reason: reason.to_owned(),
        request_id,
        retryable,
    };
    Status::with_details(grpc_code, reason, Bytes::from(detail.encode_to_vec()))
}

fn valid_correlation_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-'))
}
